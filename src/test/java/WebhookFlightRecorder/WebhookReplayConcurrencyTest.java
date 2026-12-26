package WebhookFlightRecorder;

import WebhookFlightRecorder.event.WebhookReplayService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.boot.test.context.TestComponent;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(
        classes = WebhookReplayConcurrencyTest.TestConfig.class,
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
class WebhookReplayConcurrencyTest {

    @Configuration(proxyBeanMethods = false)
    @EnableAutoConfiguration
    @Import(WebhookReplayService.class)
    static class TestConfig {
    }

    @Autowired
    private WebhookReplayService replayService;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Test
    void concurrentRequestsWithSameTokenCreateOneJob() throws Exception {
        UUID endpointId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID token = UUID.randomUUID();

        var transactions = new TransactionTemplate(transactionManager);
        transactions.setIsolationLevel(
                TransactionDefinition.ISOLATION_READ_COMMITTED);

        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        var executor = Executors.newFixedThreadPool(2);

        try {
            // This transaction commits before either replay starts.
            transactions.executeWithoutResult(status -> {
                jdbc.update("""
                        INSERT INTO webhook_endpoints (id, name)
                        VALUES (?, ?)
                        """,
                        endpointId,
                        "Concurrent replay test"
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
                        """
                        {"event":"concurrent.replay.test"}
                        """.getBytes(StandardCharsets.UTF_8)
                );
            });

            Callable<UUID> replayTask = () ->
                    transactions.execute(status -> {
                        // Acquire a database connection in this transaction.
                        jdbc.queryForObject("SELECT 1", Integer.class);

                        ready.countDown();
                        awaitStart(start);

                        return replayService.replay(eventId, token);
                    });

            var first = executor.submit(replayTask);
            var second = executor.submit(replayTask);

            assertTrue(
                    ready.await(15, TimeUnit.SECONDS),
                    "Both replay transactions should become ready"
            );

            // Both transactions may now call the replay service.
            start.countDown();

            UUID firstJobId = first.get(20, TimeUnit.SECONDS);
            UUID secondJobId = second.get(20, TimeUnit.SECONDS);

            assertNotNull(firstJobId);
            assertEquals(
                    firstJobId,
                    secondJobId,
                    "Both requests should return the same job ID"
            );

            Long tokenCount = jdbc.queryForObject("""
                    SELECT COUNT(*)
                    FROM delivery_jobs
                    WHERE replay_token = ?
                    """,
                    Long.class,
                    token
            );

            Long eventCount = jdbc.queryForObject("""
                    SELECT COUNT(*)
                    FROM delivery_jobs
                    WHERE event_id = ?
                    """,
                    Long.class,
                    eventId
            );

            assertEquals(
                    Long.valueOf(1),
                    tokenCount,
                    "Only one job should use this token"
            );

            assertEquals(
                    Long.valueOf(1),
                    eventCount,
                    "Only one job should exist for the test event"
            );

        } finally {
            // Stop the threads before removing their test data.
            start.countDown();
            executor.shutdownNow();

            boolean stopped = executor.awaitTermination(
                    30, TimeUnit.SECONDS);

            if (!stopped) {
                throw new IllegalStateException(
                        "Replay threads did not stop; "
                                + "test data was retained to avoid a cleanup race");
            }

            transactions.executeWithoutResult(status -> {
                jdbc.update("""
                        DELETE FROM delivery_attempts
                        WHERE job_id IN (
                            SELECT id
                            FROM delivery_jobs
                            WHERE event_id = ?
                        )
                        """,
                        eventId
                );

                jdbc.update(
                        "DELETE FROM delivery_jobs WHERE event_id = ?",
                        eventId
                );

                jdbc.update(
                        "DELETE FROM webhook_events WHERE id = ?",
                        eventId
                );

                jdbc.update(
                        "DELETE FROM webhook_endpoints WHERE id = ?",
                        endpointId
                );
            });
        }
    }

    private static void awaitStart(CountDownLatch start) {
        try {
            if (!start.await(15, TimeUnit.SECONDS)) {
                throw new IllegalStateException(
                        "Timed out waiting for the start signal");
            }
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "Interrupted while waiting for the start signal", ex);
        }
    }
}