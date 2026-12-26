package WebhookFlightRecorder.event;

import WebhookFlightRecorder.endpoint.WebhookEndpointRepository;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.io.IOException;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/ingest")
public class WebhookIngestController {

    private static final int MAX_BODY_BYTES = 256 * 1024;

    private final WebhookEndpointRepository endpoints;
private final WebhookCaptureService captureService;

public WebhookIngestController(
        WebhookEndpointRepository endpoints,
        WebhookCaptureService captureService) {
    this.endpoints = endpoints;
    this.captureService = captureService;
}
    

    @PostMapping(
        value = "/{endpointId}",
        consumes = MediaType.APPLICATION_JSON_VALUE
    )
    @ResponseStatus(HttpStatus.CREATED)
    public Receipt receive(
            @PathVariable("endpointId") UUID endpointId,
            @RequestHeader HttpHeaders headers,
            HttpServletRequest request) throws IOException {

        if (!endpoints.existsById(endpointId)) {
            throw new ResponseStatusException(
                    HttpStatus.NOT_FOUND, "Endpoint not found");
        }

        String contentType = headers.getFirst(HttpHeaders.CONTENT_TYPE);
        if (contentType == null) {
            contentType = MediaType.APPLICATION_JSON_VALUE;
        }

        if (contentType.length() > 255) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "Content-Type is too long");
        }

        byte[] payload = request.getInputStream()
                .readNBytes(MAX_BODY_BYTES + 1);

        if (payload.length > MAX_BODY_BYTES) {
            throw new ResponseStatusException(
                    HttpStatus.valueOf(413), "Payload exceeds 256 KiB");
        }

        if (payload.length == 0) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "Request body is empty");
        }

        Map<String, List<String>> savedHeaders = new LinkedHashMap<>();

        for (String name : List.of(
                "content-type", "user-agent", "x-event-id", "x-event-type")) {
            List<String> values = headers.get(name);
            if (values != null) {
                savedHeaders.put(name, List.copyOf(values));
            }
        }

       WebhookEvent saved = captureService.capture(
        endpointId, contentType, savedHeaders, payload);

        return new Receipt(
                saved.getId(),
                endpointId,
                saved.getReceivedAt(),
                payload.length);
    }

    public record Receipt(
            UUID id,
            UUID endpointId,
            Instant receivedAt,
            int sizeBytes) {
    }
}