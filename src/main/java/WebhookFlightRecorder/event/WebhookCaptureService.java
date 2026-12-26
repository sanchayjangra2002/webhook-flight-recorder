package WebhookFlightRecorder.event;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
public class WebhookCaptureService {

    private static final String DEMO_DESTINATION =
            "http://localhost:8080/demo/receiver";

    private final WebhookEventRepository events;
    private final JdbcTemplate jdbc;

    public WebhookCaptureService(
            WebhookEventRepository events,
            JdbcTemplate jdbc) {
        this.events = events;
        this.jdbc = jdbc;
    }

    @Transactional
    public WebhookEvent capture(
            UUID endpointId,
            String contentType,
            Map<String, List<String>> headers,
            byte[] payload) {

        WebhookEvent event = events.saveAndFlush(
                new WebhookEvent(
                        endpointId, contentType, headers, payload));

        jdbc.update(
                """
                INSERT INTO delivery_jobs (event_id, destination_url)
                VALUES (?, ?)
                """,
                event.getId(),
                DEMO_DESTINATION
        );

        return event;
    }
}
