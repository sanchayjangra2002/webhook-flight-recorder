package WebhookFlightRecorder;

import WebhookFlightRecorder.endpoint.WebhookEndpointRepository;
import WebhookFlightRecorder.event.WebhookEventRepository;
import WebhookFlightRecorder.event.WebhookReplayService;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.web.servlet.mvc.support.RedirectAttributes;
import org.springframework.web.bind.annotation.RequestParam;


import java.nio.charset.StandardCharsets;
import java.util.UUID;

@Controller
public class DashboardController {

    private final WebhookEndpointRepository endpoints;
    private final WebhookEventRepository events;
    private final JdbcTemplate jdbc;
    private final WebhookReplayService replayService;

    public DashboardController(
            WebhookEndpointRepository endpoints,
            WebhookEventRepository events,
            JdbcTemplate jdbc,
            WebhookReplayService replayService) {
        this.endpoints = endpoints;
        this.events = events;
        this.jdbc = jdbc;
        this.replayService = replayService;
    }

    @GetMapping("/dashboard")
    public String dashboard(Model model) {
        model.addAttribute("endpoints", endpoints.findAll());
        return "dashboard";
    }

    @GetMapping("/dashboard/endpoints/{endpointId}/events")
    public String eventList(
            @PathVariable("endpointId") UUID endpointId,
            Model model) {

        var endpoint = endpoints.findById(endpointId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Endpoint not found"));

        model.addAttribute("endpoint", endpoint);
        model.addAttribute("events",
                events.findTop50ByEndpointIdOrderByReceivedAtDescIdDesc(
                        endpointId));

        return "events";
    }

    @GetMapping("/dashboard/events/{eventId}")
    public String eventDetails(
            @PathVariable("eventId") UUID eventId,
            Model model) {

        var event = events.findById(eventId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Event not found"));

        model.addAttribute("event", event);
        model.addAttribute("bodyPreview",
                new String(event.getPayload(), StandardCharsets.UTF_8));

        var attempts = jdbc.queryForList("""
                SELECT a.job_id,
                       a.attempt_number,
                       a.outcome,
                       a.http_status,
                       a.error_message,
                       a.started_at,
                       a.finished_at,
                       j.status AS job_status
                FROM delivery_attempts a
                JOIN delivery_jobs j ON j.id = a.job_id
                WHERE j.event_id = ?
                ORDER BY a.started_at DESC, a.attempt_number DESC
                LIMIT 100
                """, eventId);

        model.addAttribute("attempts", attempts);
        model.addAttribute("replayToken", UUID.randomUUID());

        return "event-detail";
    }

   @PostMapping("/dashboard/events/{eventId}/replay")
public String replay(
        @PathVariable("eventId") UUID eventId,
        @RequestParam("replayToken") UUID replayToken,
        RedirectAttributes redirectAttributes) {

    UUID jobId = replayService.replay(eventId, replayToken);

    redirectAttributes.addFlashAttribute(
            "replayMessage",
            "Replay job: " + jobId
                    + ". Repeated submissions of this token use the same job."
                    + " Refresh shortly to see its delivery attempts.");

    return "redirect:/dashboard/events/" + eventId;
}
@GetMapping("/dashboard/deliveries/failed")
public String failedDeliveries(Model model) {

    var failedJobs = jdbc.queryForList("""
            SELECT j.id,
                   j.event_id,
                   j.destination_url,
                   j.attempt_count,
                   j.max_attempts,
                   j.last_error,
                   j.created_at,
                   ep.name AS endpoint_name
            FROM delivery_jobs j
            JOIN webhook_events e ON e.id = j.event_id
            JOIN webhook_endpoints ep ON ep.id = e.endpoint_id
            WHERE j.status = 'FAILED'
            ORDER BY j.created_at DESC, j.id DESC
            LIMIT 100
            """);

    model.addAttribute("failedJobs", failedJobs);

    return "failed-deliveries";
}
}