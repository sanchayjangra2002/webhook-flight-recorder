package WebhookFlightRecorder;

import WebhookFlightRecorder.event.WebhookReplayService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.boot.test.context.TestComponent;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

@SpringBootTest(
        classes = WebhookReplayServiceTest.TestConfig.class,
        webEnvironment = SpringBootTest.WebEnvironment.NONE,
        properties = {
                "spring.datasource.url=jdbc:postgresql://localhost:5432/webhook_recorder_test",
                "spring.datasource.username=postgres",
                "spring.datasource.password=${TEST_DB_PASSWORD}"
        }
)
@Transactional
class WebhookReplayServiceTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import(WebhookReplayService.class)
    static class TestConfig {
    }

    @Autowired
    private WebhookReplayService replayService;

    @Autowired
    private JdbcTemplate jdbc;

    private UUID eventId;

    @BeforeEach
    void createTestEvent() {
        UUID endpointId = UUID.randomUUID();
        eventId = UUID.randomUUID();

        jdbc.update("""
                INSERT INTO webhook_endpoints (id, name)
                VALUES (?, ?)
                """,
                endpointId,
                "Replay integration test"
        );

        byte[] payload = """
                {"event":"replay.test","orderId":"test-001"}
                """.getBytes(StandardCharsets.UTF_8);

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
    }

    @Test
    void sameTokenReturnsSameJob() {
        UUID token = UUID.randomUUID();

        UUID firstJobId = replayService.replay(eventId, token);
        UUID secondJobId = replayService.replay(eventId, token);

        assertEquals(firstJobId, secondJobId);

        Long count = jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM delivery_jobs
                WHERE replay_token = ?
                """,
                Long.class,
                token
        );

        assertEquals(Long.valueOf(1), count);
        assertEquals(Long.valueOf(1), countJobsForEvent());
    }

    @Test
    void differentTokensCreateDifferentJobs() {
        UUID firstJobId = replayService.replay(
                eventId, UUID.randomUUID());

        UUID secondJobId = replayService.replay(
                eventId, UUID.randomUUID());

        assertNotEquals(firstJobId, secondJobId);
        assertEquals(Long.valueOf(2), countJobsForEvent());
    }

    @Test
    void repeatedTokenDoesNotResetCompletedJob() {
        UUID token = UUID.randomUUID();
        UUID originalJobId = replayService.replay(eventId, token);

        jdbc.update("""
                UPDATE delivery_jobs
                SET status = 'SUCCEEDED',
                    attempt_count = 3
                WHERE id = ?
                """,
                originalJobId
        );

        UUID repeatedJobId = replayService.replay(eventId, token);

        String status = jdbc.queryForObject("""
                SELECT status
                FROM delivery_jobs
                WHERE id = ?
                """,
                String.class,
                originalJobId
        );

        Integer attempts = jdbc.queryForObject("""
                SELECT attempt_count
                FROM delivery_jobs
                WHERE id = ?
                """,
                Integer.class,
                originalJobId
        );

        assertEquals(originalJobId, repeatedJobId);
        assertEquals("SUCCEEDED", status);
        assertEquals(Integer.valueOf(3), attempts);
        assertEquals(Long.valueOf(1), countJobsForEvent());
    }

    private Long countJobsForEvent() {
        return jdbc.queryForObject("""
                SELECT COUNT(*)
                FROM delivery_jobs
                WHERE event_id = ?
                """,
                Long.class,
                eventId
        );
    }
}