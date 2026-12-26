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
import org.springframework.boot.test.context.TestComponent;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(
        classes = DeliveryWorkerRecoveryTest.TestConfig.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.datasource.url=jdbc:postgresql://localhost:5432/webhook_recorder_test",
                "spring.datasource.username=postgres",
                "spring.datasource.password=${TEST_DB_PASSWORD}",
                "spring.datasource.hikari.maximum-pool-size=4",
                "spring.datasource.hikari.connection-timeout=10000",
                "spring.datasource.hikari.connection-init-sql=SET statement_timeout = '10s'"
        }
)
class DeliveryWorkerRecoveryTest {

    @TestComponent
    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    static class TestConfig {
    }

    @Autowired
    private JdbcTemplate jdbc;

    private HttpServer receiver;
    private DeliveryWorker firstWorker;
    private DeliveryWorker secondWorker;

    private ExecutorService httpThreads;
    private ExecutorService workerThreads;

    private UUID endpointId;
    private UUID eventId;
    private UUID jobId;

    private volatile boolean holdResponses;

    private final AtomicInteger requestCount = new AtomicInteger();

    private final CountDownLatch firstArrived = new CountDownLatch(1);
    private final CountDownLatch secondArrived = new CountDownLatch(1);
    private final CountDownLatch releaseFirst = new CountDownLatch(1);
    private final CountDownLatch releaseSecond = new CountDownLatch(1);

    @BeforeEach
    void setUp() throws Exception {
        Long activeJobs = jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM delivery_jobs
                WHERE status IN ('PENDING', 'PROCESSING')
                """, Long.class);

        assertEquals(
                Long.valueOf(0),
                activeJobs,
                "The test database contains leftover active jobs"
        );

        receiver = HttpServer.create(
                new InetSocketAddress("127.0.0.1", 0), 0);

        httpThreads = Executors.newFixedThreadPool(2);
        workerThreads = Executors.newFixedThreadPool(2);

        receiver.setExecutor(httpThreads);

        receiver.createContext("/receiver", exchange -> {
            try {
                exchange.getRequestBody().readAllBytes();

                int request = requestCount.incrementAndGet();
                int responseStatus = 200;

                if (holdResponses && request == 1) {
                    firstArrived.countDown();
                    awaitRelease(releaseFirst);
                    responseStatus = 503;
                } else if (holdResponses && request == 2) {
                    secondArrived.countDown();
                    awaitRelease(releaseSecond);
                }

                exchange.sendResponseHeaders(responseStatus, -1);
            } finally {
                exchange.close();
            }
        });

        receiver.start();

        String destination = "http://127.0.0.1:"
                + receiver.getAddress().getPort()
                + "/receiver";

        firstWorker = new DeliveryWorker(jdbc, destination);
        secondWorker = new DeliveryWorker(jdbc, destination);

        endpointId = UUID.randomUUID();
        eventId = UUID.randomUUID();
        jobId = UUID.randomUUID();

        jdbc.update("""
                INSERT INTO webhook_endpoints (id, name)
                VALUES (?, ?)
                """, endpointId, "Worker recovery test");

        jdbc.update("""
                INSERT INTO webhook_events (
                    id, endpoint_id, content_type, payload
                )
                VALUES (?, ?, ?, ?)
                """,
                eventId,
                endpointId,
                "application/json",
                """
                {"event":"worker.recovery.test"}
                """.getBytes(StandardCharsets.UTF_8)
        );

        jdbc.update("""
                INSERT INTO delivery_jobs (
                    id, event_id, destination_url, max_attempts
                )
                VALUES (?, ?, ?, 5)
                """, jobId, eventId, destination);
    }

    @AfterEach
    void cleanUp() throws Exception {
        releaseFirst.countDown();
        releaseSecond.countDown();

        if (firstWorker != null) {
            firstWorker.shutdown();
        }
        if (secondWorker != null) {
            secondWorker.shutdown();
        }

        boolean workersStopped = true;

        if (workerThreads != null) {
            workerThreads.shutdownNow();
            workersStopped = workerThreads.awaitTermination(
                    15, TimeUnit.SECONDS);
        }

        if (receiver != null) {
            receiver.stop(0);
        }

        boolean handlersStopped = true;

        if (httpThreads != null) {
            httpThreads.shutdownNow();
            handlersStopped = httpThreads.awaitTermination(
                    15, TimeUnit.SECONDS);
        }

        assertTrue(
                workersStopped && handlersStopped,
                "Threads did not stop; test data retained to avoid a cleanup race"
        );

        if (jobId != null) {
            jdbc.update(
                    "DELETE FROM delivery_attempts WHERE job_id = ?",
                    jobId);

            jdbc.update(
                    "DELETE FROM delivery_jobs WHERE id = ?",
                    jobId);
        }

        if (eventId != null) {
            jdbc.update(
                    "DELETE FROM webhook_events WHERE id = ?",
                    eventId);
        }

        if (endpointId != null) {
            jdbc.update(
                    "DELETE FROM webhook_endpoints WHERE id = ?",
                    endpointId);
        }
    }

    @Test
    void expiredClaimIsReclaimedWhenAttemptsRemain() {
        seedExpiredClaim(1);

        secondWorker.poll();

        assertTerminalJob("SUCCEEDED", 2);

        var attempts = attempts();

        assertEquals(2, attempts.size());
        assertEquals("UNKNOWN", attempts.get(0).get("outcome"));
        assertNull(attempts.get(0).get("http_status"));
        assertNotNull(attempts.get(0).get("finished_at"));

        assertEquals("SUCCEEDED", attempts.get(1).get("outcome"));
        assertEquals(200, attempts.get(1).get("http_status"));
        assertNotNull(attempts.get(1).get("finished_at"));

        assertNotEquals(
                attempts.get(0).get("claim_token"),
                attempts.get(1).get("claim_token")
        );

        assertEquals(1, requestCount.get());
    }

    @Test
    void expiredFinalClaimFailsWithoutAnotherDelivery() {
        seedExpiredClaim(5);

        secondWorker.poll();

        assertTerminalJob("FAILED", 5);

        assertEquals(
                "Final claim expired; delivery outcome unknown",
                job().get("last_error")
        );

        var attempts = attempts();

        assertEquals(5, attempts.size());
        assertEquals("UNKNOWN", attempts.get(4).get("outcome"));
        assertNull(attempts.get(4).get("http_status"));
        assertNotNull(attempts.get(4).get("finished_at"));

        assertEquals(0, requestCount.get());
    }

    @Test
    void staleWorkerCannotOverwriteReplacementClaim() throws Exception {
        holdResponses = true;

        var oldPoll = workerThreads.submit(() -> firstWorker.poll());

        assertTrue(
                firstArrived.await(5, TimeUnit.SECONDS),
                "The first delivery should reach the receiver"
        );

        Object oldToken = job().get("claim_token");
        assertNotNull(oldToken);

        // Simulate expiry while the first HTTP request is still in flight.
        jdbc.update("""
                UPDATE delivery_jobs
                SET locked_until = CURRENT_TIMESTAMP - INTERVAL '1 second'
                WHERE id = ?
                """, jobId);

        jdbc.update("""
                UPDATE delivery_attempts
                SET lease_expires_at =
                    CURRENT_TIMESTAMP - INTERVAL '1 second'
                WHERE job_id = ? AND outcome = 'RUNNING'
                """, jobId);

        var replacementPoll =
                workerThreads.submit(() -> secondWorker.poll());

        assertTrue(
                secondArrived.await(5, TimeUnit.SECONDS),
                "The replacement delivery should reach the receiver"
        );

        Object replacementToken = job().get("claim_token");
        assertNotNull(replacementToken);
        assertNotEquals(oldToken, replacementToken);

        // Let the stale worker return 503 first.
        releaseFirst.countDown();
        oldPoll.get(15, TimeUnit.SECONDS);

        var processingJob = job();

        assertEquals("PROCESSING", processingJob.get("status"));
        assertEquals(2, processingJob.get("attempt_count"));
        assertEquals(replacementToken, processingJob.get("claim_token"));

        var intermediateAttempts = attempts();

        assertEquals(2, intermediateAttempts.size());
        assertEquals("UNKNOWN", intermediateAttempts.get(0).get("outcome"));
        assertNull(intermediateAttempts.get(0).get("http_status"));
        assertEquals("RUNNING", intermediateAttempts.get(1).get("outcome"));

        // Now let the replacement worker return 200.
        releaseSecond.countDown();
        replacementPoll.get(15, TimeUnit.SECONDS);

        assertTerminalJob("SUCCEEDED", 2);
        assertNull(job().get("last_error"));

        var finalAttempts = attempts();

        assertEquals("UNKNOWN", finalAttempts.get(0).get("outcome"));
        assertEquals("SUCCEEDED", finalAttempts.get(1).get("outcome"));
        assertEquals(200, finalAttempts.get(1).get("http_status"));
        assertEquals(2, requestCount.get());
    }

    private void seedExpiredClaim(int attemptNumber) {
        UUID claimToken = UUID.randomUUID();

        jdbc.update("""
                UPDATE delivery_jobs
                SET status = 'PROCESSING',
                    attempt_count = ?,
                    claim_token = ?,
                    locked_until =
                        CURRENT_TIMESTAMP - INTERVAL '1 second'
                WHERE id = ?
                """, attemptNumber, claimToken, jobId);

        for (int number = 1; number <= attemptNumber; number++) {
            boolean unfinished = number == attemptNumber;

            jdbc.update("""
                    INSERT INTO delivery_attempts (
                        job_id, attempt_number, claim_token,
                        outcome, http_status, finished_at,
                        lease_expires_at
                    )
                    VALUES (
                        ?, ?, ?, ?, ?,
                        CASE WHEN ? THEN NULL ELSE CURRENT_TIMESTAMP END,
                        CURRENT_TIMESTAMP - INTERVAL '1 second'
                    )
                    """,
                    jobId,
                    number,
                    unfinished ? claimToken : UUID.randomUUID(),
                    unfinished ? "RUNNING" : "FAILED",
                    unfinished ? null : Integer.valueOf(503),
                    unfinished
            );
        }
    }

    private Map<String, Object> job() {
        return jdbc.queryForMap("""
                SELECT status, attempt_count, claim_token,
                       locked_until, last_error
                FROM delivery_jobs
                WHERE id = ?
                """, jobId);
    }

    private List<Map<String, Object>> attempts() {
        return jdbc.queryForList("""
                SELECT attempt_number, outcome, http_status,
                       claim_token, finished_at
                FROM delivery_attempts
                WHERE job_id = ?
                ORDER BY attempt_number
                """, jobId);
    }

    private void assertTerminalJob(String status, int attemptCount) {
        var job = job();

        assertEquals(status, job.get("status"));
        assertEquals(attemptCount, job.get("attempt_count"));
        assertNull(job.get("claim_token"));
        assertNull(job.get("locked_until"));
    }

    private static void awaitRelease(CountDownLatch latch)
            throws IOException {

        try {
            if (!latch.await(8, TimeUnit.SECONDS)) {
                throw new IOException("Timed out waiting to release response");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IOException("Receiver interrupted", ex);
        }
    }
}