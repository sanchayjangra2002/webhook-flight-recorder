package WebhookFlightRecorder;

import WebhookFlightRecorder.event.WebhookCaptureService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import org.springframework.boot.test.context.TestComponent;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.doAnswer;

@SpringBootTest(
        classes = WebhookCaptureAtomicityTest.TestConfig.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.datasource.url=jdbc:postgresql://localhost:5432/webhook_recorder_test",
                "spring.datasource.username=postgres",
                "spring.datasource.password=${TEST_DB_PASSWORD}"
        }
)
class WebhookCaptureAtomicityTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import(WebhookCaptureService.class)
    static class TestConfig {
    }

    @Autowired
    private WebhookCaptureService captureService;

    @MockitoSpyBean
    private JdbcTemplate jdbc;

    private UUID endpointId;

    @BeforeEach
    void createEndpoint() {
        endpointId = UUID.randomUUID();

        jdbc.update("""
                INSERT INTO webhook_endpoints (id, name)
                VALUES (?, ?)
                """,
                endpointId,
                "Capture atomicity test"
        );
    }

    @AfterEach
    void cleanUp() {
        jdbc.update("""
                DELETE FROM delivery_attempts
                WHERE job_id IN (
                    SELECT j.id
                    FROM delivery_jobs j
                    JOIN webhook_events e ON e.id = j.event_id
                    WHERE e.endpoint_id = ?
                )
                """,
                endpointId
        );

        jdbc.update("""
                DELETE FROM delivery_jobs
                WHERE event_id IN (
                    SELECT id
                    FROM webhook_events
                    WHERE endpoint_id = ?
                )
                """,
                endpointId
        );

        jdbc.update(
                "DELETE FROM webhook_events WHERE endpoint_id = ?",
                endpointId
        );

        jdbc.update(
                "DELETE FROM webhook_endpoints WHERE id = ?",
                endpointId
        );
    }

    @Test
    void successfulCaptureCommitsEventAndPendingJob() {
        byte[] payload = """
                {"event":"payment.succeeded","orderId":"atomic-001"}
                """.getBytes(StandardCharsets.UTF_8);

        var headers = Map.of(
                "content-type", List.of("application/json")
        );

        var event = captureService.capture(
                endpointId,
                "application/json",
                headers,
                payload
        );

        assertNotNull(event.getId());

        assertEquals(
                Long.valueOf(1),
                countEventsForEndpoint()
        );

        // Read the committed body directly from PostgreSQL.
        byte[] storedPayload = jdbc.queryForObject("""
                SELECT payload
                FROM webhook_events
                WHERE id = ?
                """,
                (rs, rowNumber) -> rs.getBytes("payload"),
                event.getId()
        );

        assertArrayEquals(payload, storedPayload);

        var jobs = jdbc.queryForList("""
                SELECT event_id, status, attempt_count, destination_url
                FROM delivery_jobs
                WHERE event_id = ?
                """,
                event.getId()
        );

        assertEquals(1, jobs.size());

        var job = jobs.getFirst();

        assertEquals(event.getId(), job.get("event_id"));
        assertEquals("PENDING", job.get("status"));
        assertEquals(0, job.get("attempt_count"));
        assertEquals(
                "http://localhost:8080/demo/receiver",
                job.get("destination_url")
        );
    }

    @Test
    void queueInsertFailureRollsBackEvent() {
        var attemptedEventId = new AtomicReference<UUID>();

        var simulatedFailure = new DataIntegrityViolationException(
                "Simulated delivery job insert failure");

        doAnswer(invocation -> {
            UUID eventId = invocation.getArgument(1);
            attemptedEventId.set(eventId);

            // Prove that the event insert happened before queueing failed.
            Long visibleEvents = jdbc.queryForObject("""
                    SELECT COUNT(*)
                    FROM webhook_events
                    WHERE id = ?
                    """,
                    Long.class,
                    eventId
            );

            assertEquals(Long.valueOf(1), visibleEvents);

            throw simulatedFailure;

        }).when(jdbc).update(
                contains("INSERT INTO delivery_jobs"),
                any(UUID.class),
                anyString()
        );

        byte[] payload = """
                {"event":"capture.rollback.test"}
                """.getBytes(StandardCharsets.UTF_8);

        var actualFailure = assertThrows(
                DataIntegrityViolationException.class,
                () -> captureService.capture(
                        endpointId,
                        "application/json",
                        Map.of("content-type", List.of("application/json")),
                        payload
                )
        );

        assertSame(simulatedFailure, actualFailure);
        assertNotNull(attemptedEventId.get());

        // The service transaction has ended and must have rolled back.
        assertEquals(
                Long.valueOf(0),
                countEventsForEndpoint()
        );

        Long jobCount = jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM delivery_jobs
                WHERE event_id = ?
                """,
                Long.class,
                attemptedEventId.get()
        );

        assertEquals(Long.valueOf(0), jobCount);
    }

    private Long countEventsForEndpoint() {
        return jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM webhook_events
                WHERE endpoint_id = ?
                """,
                Long.class,
                endpointId
        );
    }
}