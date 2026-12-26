package WebhookFlightRecorder.event;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

@Service
public class WebhookReplayService {

    private static final String DEMO_DESTINATION =
            "http://localhost:8080/demo/receiver";

    private final JdbcTemplate jdbc;

    public WebhookReplayService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public UUID replay(UUID eventId, UUID replayToken) {

        jdbc.update("""
                INSERT INTO delivery_jobs (
                    id, event_id, destination_url, replay_token
                )
                SELECT ?, id, ?, ?
                FROM webhook_events
                WHERE id = ?
                ON CONFLICT (replay_token) DO NOTHING
                """,
                UUID.randomUUID(),
                DEMO_DESTINATION,
                replayToken,
                eventId
        );

        // Read either the new job or the previously created job.
        var jobs = jdbc.query("""
                SELECT id, event_id
                FROM delivery_jobs
                WHERE replay_token = ?
                """,
                (rs, rowNumber) -> new ReplayJob(
                        rs.getObject("id", UUID.class),
                        rs.getObject("event_id", UUID.class)
                ),
                replayToken
        );

        if (jobs.isEmpty()) {
            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND, "Event not found");
        }

        ReplayJob job = jobs.getFirst();

        if (!job.eventId().equals(eventId)) {
            throw new ResponseStatusException(
                    HttpStatus.CONFLICT,
                    "This replay token belongs to a different event");
        }

        return job.id();
    }

    private record ReplayJob(UUID id, UUID eventId) {
    }
}