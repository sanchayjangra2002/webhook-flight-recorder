package WebhookFlightRecorder.event;

import WebhookFlightRecorder.endpoint.WebhookEndpointRepository;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api")
public class WebhookEventController {

    private final WebhookEventRepository events;
    private final WebhookEndpointRepository endpoints;

    public WebhookEventController(
            WebhookEventRepository events,
            WebhookEndpointRepository endpoints) {
        this.events = events;
        this.endpoints = endpoints;
    }

    @GetMapping("/endpoints/{endpointId}/events")
    public List<EventSummary> listEvents(
            @PathVariable("endpointId") UUID endpointId) {

        if (!endpoints.existsById(endpointId)) {
            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND, "Endpoint not found");
        }

        return events
                .findTop50ByEndpointIdOrderByReceivedAtDescIdDesc(endpointId)
                .stream()
                .map(event -> new EventSummary(
                        event.getId(),
                        event.getReceivedAt(),
                        event.getContentType(),
                        event.getPayload().length))
                .toList();
    }

    @GetMapping("/events/{eventId}")
    public EventDetails getEvent(
            @PathVariable("eventId") UUID eventId) {

        WebhookEvent event = events.findById(eventId)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Event not found"));

        return new EventDetails(
                event.getId(),
                event.getEndpointId(),
                event.getReceivedAt(),
                event.getContentType(),
                event.getHeaders(),
                new String(event.getPayload(), StandardCharsets.UTF_8));
    }

    public record EventSummary(
            UUID id,
            Instant receivedAt,
            String contentType,
            int sizeBytes) {
    }

    public record EventDetails(
            UUID id,
            UUID endpointId,
            Instant receivedAt,
            String contentType,
            Map<String, List<String>> headers,
            String bodyPreview) {
    }
}