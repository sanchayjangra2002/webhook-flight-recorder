package WebhookFlightRecorder.endpoint;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;

public record CreateEndpointRequest(
        @NotBlank
        @Size(max = 120)
        String name
) {
}