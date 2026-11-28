package io.github.sid44tech.outbox.example.order;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * The event other services hear about. Serialized to JSON with the application's own
 * ObjectMapper, so the Instant comes out as an ISO-8601 string.
 */
public record OrderPlaced(UUID orderId, String customerId, BigDecimal amount, Instant placedAt) {
}
