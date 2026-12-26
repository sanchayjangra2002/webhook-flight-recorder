package WebhookFlightRecorder;

import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;

@Component
public class DeliveryWorker {

    private static final Logger log =
            LoggerFactory.getLogger(DeliveryWorker.class);

    private final String allowedDestination;

    private final JdbcTemplate jdbc;

    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .followRedirects(HttpClient.Redirect.NEVER)
            .build();

   public DeliveryWorker(
        JdbcTemplate jdbc,
        @Value("${delivery.allowed-destination:http://localhost:8080/demo/receiver}")
        String allowedDestination) {

    this.jdbc = jdbc;
    this.allowedDestination = allowedDestination;
}

    @Scheduled(fixedDelay = 2000, initialDelay = 5000)
    public void poll() {

        // An expired attempt has no confirmed delivery result.
        jdbc.update("""
                UPDATE delivery_attempts
                SET outcome = 'UNKNOWN',
                    finished_at = CURRENT_TIMESTAMP,
                    error_message = 'Claim expired; delivery outcome unknown'
                WHERE outcome = 'RUNNING'
                  AND lease_expires_at <= CURRENT_TIMESTAMP
                """);

        jdbc.update("""
                UPDATE delivery_jobs
                SET status = 'FAILED',
                    last_error = 'Final claim expired; delivery outcome unknown',
                    locked_until = NULL,
                    claim_token = NULL
                WHERE status = 'PROCESSING'
                  AND locked_until <= CURRENT_TIMESTAMP
                  AND attempt_count >= max_attempts
                """);

        // Claim the job and record the attempt in one SQL statement.
        var jobs = jdbc.query("""
                WITH candidate AS (
                    SELECT id
                    FROM delivery_jobs
                    WHERE attempt_count < max_attempts
                      AND (
                          (status = 'PENDING'
                           AND next_attempt_at <= CURRENT_TIMESTAMP)
                          OR
                          (status = 'PROCESSING'
                           AND locked_until <= CURRENT_TIMESTAMP)
                      )
                    ORDER BY next_attempt_at, created_at, id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                ),
                claimed AS (
                    UPDATE delivery_jobs j
                    SET status = 'PROCESSING',
                        attempt_count = j.attempt_count + 1,
                        locked_until = CURRENT_TIMESTAMP + INTERVAL '30 seconds',
                        claim_token = gen_random_uuid()
                    FROM candidate c
                    WHERE j.id = c.id
                    RETURNING j.*
                ),
                recorded AS (
                    INSERT INTO delivery_attempts (
                        job_id, attempt_number, claim_token, lease_expires_at
                    )
                    SELECT id, attempt_count, claim_token, locked_until
                    FROM claimed
                    RETURNING job_id
                )
                SELECT c.id, c.event_id, c.destination_url,
                       c.attempt_count, c.max_attempts, c.claim_token,
                       e.content_type, e.payload
                FROM claimed c
                JOIN recorded r ON r.job_id = c.id
                JOIN webhook_events e ON e.id = c.event_id
                """, (rs, rowNumber) -> new Job(
                rs.getObject("id", UUID.class),
                rs.getObject("event_id", UUID.class),
                rs.getString("destination_url"),
                rs.getInt("attempt_count"),
                rs.getInt("max_attempts"),
                rs.getObject("claim_token", UUID.class),
                rs.getString("content_type"),
                rs.getBytes("payload")
        ));

        if (!jobs.isEmpty()) {
            deliver(jobs.getFirst());
        }
    }

    private void deliver(Job job) {

       if (!allowedDestination.equals(job.destination())) {
            finish(job, false, false, null,
                    "This demo worker only supports the local demo receiver");
            return;
        }

        try {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(URI.create(job.destination()))
                    .timeout(Duration.ofSeconds(10))
                    .header("Content-Type", job.contentType())
                    .header("X-Webhook-Event-Id", job.eventId().toString())
                    .POST(HttpRequest.BodyPublishers.ofByteArray(job.payload()))
                    .build();

            HttpResponse<Void> response = http.send(
                    request, HttpResponse.BodyHandlers.discarding());

            int statusCode = response.statusCode();
            boolean success = statusCode >= 200 && statusCode < 300;
            boolean retryable = statusCode == 408
                    || statusCode == 429
                    || statusCode >= 500;

            finish(job, success, retryable, statusCode,
                    success ? null : "HTTP " + statusCode);

        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            // The attempt becomes UNKNOWN after its claim expires.
        } catch (IOException ex) {
            finish(job, false, true, null,
                    ex.getClass().getSimpleName());
        } catch (IllegalArgumentException ex) {
            finish(job, false, false, null,
                    "Invalid outbound request configuration");
        }
    }

    private void finish(
            Job job,
            boolean success,
            boolean retryable,
            Integer httpStatus,
            String error) {

        boolean retry = !success
                && retryable
                && job.attemptCount() < job.maxAttempts();

        String jobStatus = success
                ? "SUCCEEDED"
                : retry ? "PENDING" : "FAILED";

        String attemptOutcome = success ? "SUCCEEDED" : "FAILED";

        int delaySeconds = retry
                ? Math.min(60, 1 << Math.min(job.attemptCount(), 6))
                : 0;

        // Save the job state and attempt result together.
        // An expired worker cannot overwrite a newer claim.
        int updated = jdbc.update("""
                WITH completed AS (
                    UPDATE delivery_jobs
                    SET status = ?,
                        next_attempt_at = CURRENT_TIMESTAMP
                            + (? * INTERVAL '1 second'),
                        last_error = ?,
                        locked_until = NULL,
                        claim_token = NULL
                    WHERE id = ?
                      AND claim_token = ?
                      AND status = 'PROCESSING'
                      AND locked_until > CURRENT_TIMESTAMP
                    RETURNING id
                )
                UPDATE delivery_attempts a
                SET outcome = ?,
                    http_status = ?,
                    error_message = ?,
                    finished_at = CURRENT_TIMESTAMP
                FROM completed c
                WHERE a.job_id = c.id
                  AND a.claim_token = ?
                  AND a.outcome = 'RUNNING'
                """,
                jobStatus,
                delaySeconds,
                error,
                job.id(),
                job.claimToken(),
                attemptOutcome,
                httpStatus,
                error,
                job.claimToken()
        );

        if (updated == 1) {
            log.info("Delivery {} attempt {} -> {} ({})",
                    job.id(), job.attemptCount(), jobStatus,
                    error == null ? "accepted" : error);
        } else {
            log.warn("Ignored completion for expired claim on job {}",
                    job.id());
        }
    }

    @PreDestroy
    public void shutdown() {
        http.shutdownNow();
    }

    private record Job(
            UUID id,
            UUID eventId,
            String destination,
            int attemptCount,
            int maxAttempts,
            UUID claimToken,
            String contentType,
            byte[] payload) {
    }
}