package WebhookFlightRecorder.endpoint;

import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/endpoints")
public class WebhookEndpointController {

    private final WebhookEndpointRepository repository;

    public WebhookEndpointController(
            WebhookEndpointRepository repository) {
        this.repository = repository;
    }

    @GetMapping
    public List<WebhookEndpoint> listEndpoints() {
        return repository.findAll();
    }

    @PostMapping
    @ResponseStatus(HttpStatus.CREATED)
    public WebhookEndpoint createEndpoint(
            @Valid @RequestBody CreateEndpointRequest request) {

        WebhookEndpoint endpoint =
                new WebhookEndpoint(request.name().strip());

        return repository.save(endpoint);
    }
}