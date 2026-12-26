package WebhookFlightRecorder;

import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.boot.test.context.TestComponent;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        classes = DeliveryWorkerRetryTest.TestConfig.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.datasource.url=jdbc:postgresql://localhost:5432/webhook_recorder_test",
                "spring.datasource.username=postgres",
                "spring.datasource.password=${TEST_DB_PASSWORD}"
        }
)
@Transactional
class DeliveryWorkerRetryTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestConfig {
    }

    @Autowired
    private JdbcTemplate jdbc;

    private HttpServer receiver;
    private DeliveryWorker worker;

    private UUID eventId;
    private UUID jobId;

    private final ConcurrentLinkedQueue<Integer> responses =
            new ConcurrentLinkedQueue<>();

    private final List<byte[]> receivedBodies =
            new CopyOnWriteArrayList<>();

    private final List<String> receivedEventIds =
            new CopyOnWriteArrayList<>();

    private final byte[] payload = """
            {"event":"delivery.retry.test","orderId":"retry-001"}
            """.getBytes(StandardCharsets.UTF_8);

    @BeforeEach
    void setUp() throws Exception {
        // The worker polls the queue, so detect leftover active test jobs.
        Long activeJobs = jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM delivery_jobs
                WHERE status IN ('PENDING', 'PROCESSING')
                """,
                Long.class
        );

        assertEquals(
                Long.valueOf(0),
                activeJobs,
                "The test database contains leftover active jobs"
        );

        receiver = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0),
                0
        );

        receiver.createContext("/receiver", exchange -> {
            try {
                receivedBodies.add(
                        exchange.getRequestBody().readAllBytes());

                receivedEventIds.add(
                        String.valueOf(exchange.getRequestHeaders()
                                .getFirst("X-Webhook-Event-Id")));

                Integer nextStatus = responses.poll();

                // Unexpected extra requests should make the test fail.
                int status = nextStatus == null ? 500 : nextStatus;

                exchange.sendResponseHeaders(status, -1);
            } finally {
                exchange.close();
            }
        });

        receiver.start();

        String destination = "http://127.0.0.1:"
                + receiver.getAddress().getPort()
                + "/receiver";

        // Created directly: no scheduled background polling in this test.
        worker = new DeliveryWorker(jdbc, destination);

        UUID endpointId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        jobId = UUID.randomUUID();

        jdbc.update("""
                INSERT INTO webhook_endpoints (id, name)
                VALUES (?, ?)
                """,
                endpointId,
                "Delivery retry test"
        );

        jdbc.update("""
                INSERT INTO webhook_events (
                    id, endpoint_id, content_type, payload
                )
                VALUES (?, ?, ?, ?)
                """,
                eventId,
                endpointId,
                "application/json",
                payload
        );

        jdbc.update("""
                INSERT INTO delivery_jobs (
                    id, event_id, destination_url, max_attempts
                )
                VALUES (?, ?, ?, ?)
                """,
                jobId,
                eventId,
                destination,
                5
        );
    }

    @AfterEach
    void stopReceiver() {
        try {
            if (worker != null) {
                worker.shutdown();
            }
        } finally {
            if (receiver != null) {
                receiver.stop(0);
            }
        }
    }

    @Test
    void transientFailuresEventuallySucceed() {
        runScenario(
                List.of(503, 503, 200),
                "SUCCEEDED",
                List.of("FAILED", "FAILED", "SUCCEEDED")
        );
    }

    @Test
    void repeatedFailuresExhaustRetryLimit() {
        runScenario(
                List.of(503, 503, 503, 503, 503),
                "FAILED",
                List.of("FAILED", "FAILED", "FAILED", "FAILED", "FAILED")
        );
    }

    @Test
    void badRequestFailsWithoutRetry() {
        runScenario(
                List.of(400),
                "FAILED",
                List.of("FAILED")
        );
    }

    private void runScenario(
            List<Integer> statusCodes,
            String finalStatus,
            List<String> expectedOutcomes) {

        responses.addAll(statusCodes);

        for (int index = 0; index < statusCodes.size(); index++) {
            // Advance this job's eligibility instead of sleeping.
            jdbc.update("""
                    UPDATE delivery_jobs
                    SET next_attempt_at =
                        CURRENT_TIMESTAMP - INTERVAL '1 second'
                    WHERE id = ? AND status = 'PENDING'
                    """,
                    jobId
            );

            worker.poll();

            var job = jdbc.queryForMap("""
                    SELECT status, attempt_count, last_error,
                           claim_token, locked_until
                    FROM delivery_jobs
                    WHERE id = ?
                    """,
                    jobId
            );

            boolean lastAttempt = index == statusCodes.size() - 1;

            assertEquals(
                    lastAttempt ? finalStatus : "PENDING",
                    job.get("status")
            );

            assertEquals(index + 1, job.get("attempt_count"));
            assertNull(job.get("claim_token"));
            assertNull(job.get("locked_until"));

            int responseCode = statusCodes.get(index);

            if (responseCode >= 200 && responseCode < 300) {
                assertNull(job.get("last_error"));
            } else {
                assertEquals(
                        "HTTP " + responseCode,
                        job.get("last_error")
                );
            }
        }

        // A terminal job must not be delivered again.
        worker.poll();

        var attempts = jdbc.queryForList("""
                SELECT attempt_number, http_status, outcome, finished_at
                FROM delivery_attempts
                WHERE job_id = ?
                ORDER BY attempt_number
                """,
                jobId
        );

        assertEquals(statusCodes.size(), attempts.size());
        assertEquals(statusCodes.size(), receivedBodies.size());
        assertTrue(responses.isEmpty());

        for (int index = 0; index < attempts.size(); index++) {
            var attempt = attempts.get(index);

            assertEquals(index + 1, attempt.get("attempt_number"));
            assertEquals(statusCodes.get(index), attempt.get("http_status"));
            assertEquals(expectedOutcomes.get(index), attempt.get("outcome"));
            assertNotNull(attempt.get("finished_at"));

            assertArrayEquals(payload, receivedBodies.get(index));
            assertEquals(eventId.toString(), receivedEventIds.get(index));
        }
    }
}