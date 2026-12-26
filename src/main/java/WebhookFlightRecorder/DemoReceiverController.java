package WebhookFlightRecorder;

import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

@RestController
public class DemoReceiverController {

    // Local demo switch: restore to false after testing failed deliveries.
    private static final boolean FORCE_FAILURE = false;

    private final AtomicInteger attempts = new AtomicInteger();

    @PostMapping(
            value = "/demo/receiver",
            consumes = MediaType.APPLICATION_JSON_VALUE
    )
    public ResponseEntity<Map<String, Object>> receive(
            @RequestBody byte[] payload) {

        int attempt = attempts.incrementAndGet();

        if (FORCE_FAILURE || attempt <= 2) {
            return ResponseEntity.status(503).body(Map.of(
                    "status", "temporary_failure",
                    "attempt", attempt
            ));
        }

        return ResponseEntity.ok(Map.of(
                "status", "accepted",
                "attempt", attempt,
                "sizeBytes", payload.length
        ));
    }
}