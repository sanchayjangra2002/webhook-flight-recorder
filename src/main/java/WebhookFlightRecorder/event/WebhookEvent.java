package WebhookFlightRecorder.event;

import jakarta.persistence.*;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Entity
@Table(name = "webhook_events")
public class WebhookEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    private UUID id;

    @Column(name = "endpoint_id", nullable = false)
    private UUID endpointId;

    @Column(name = "received_at", nullable = false, updatable = false)
    private Instant receivedAt;

    @Column(name = "content_type", nullable = false, length = 255)
    private String contentType;

    @JdbcTypeCode(SqlTypes.JSON)
    @Column(nullable = false, columnDefinition = "jsonb")
    private Map<String, List<String>> headers;

    @JdbcTypeCode(SqlTypes.VARBINARY)
    @Column(nullable = false, columnDefinition = "bytea")
    private byte[] payload;

    protected WebhookEvent() {
    }

    public WebhookEvent(
            UUID endpointId,
            String contentType,
            Map<String, List<String>> headers,
            byte[] payload) {
        this.endpointId = endpointId;
        this.contentType = contentType;
        this.headers = headers;
        this.payload = payload;
    }

    @PrePersist
    void beforeInsert() {
        this.receivedAt = Instant.now();
    }

    public UUID getId() {
        return id;
    }

    public Instant getReceivedAt() {
        return receivedAt;
    }
    public UUID getEndpointId() {
        return endpointId;
    }

    public String getContentType() {
        return contentType;
    }

    public Map<String, List<String>> getHeaders() {
        return headers;
    }

    public byte[] getPayload() {
        return payload;
    }
}
