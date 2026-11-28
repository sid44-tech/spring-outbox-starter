package io.github.sid44tech.outbox;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * A row in the outbox table, as seen by the relay and the broker senders.
 *
 * @param id          unique event id; sent to the broker so consumers can deduplicate
 * @param payload     the serialized event body
 * @param attempts    how many times publishing has failed so far
 * @param createdAt   when the application wrote the event
 */
public record OutboxRecord(
        UUID id,
        String aggregateType,
        String aggregateId,
        String eventType,
        String destination,
        String payload,
        Map<String, String> headers,
        int attempts,
        Instant createdAt) {

    public OutboxRecord {
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }

    /**
     * Creates a brand-new record for a message that has not been attempted yet.
     */
    public static OutboxRecord newRecord(UUID id, OutboxMessage message, String payload, Instant createdAt) {
        return new OutboxRecord(id, message.aggregateType(), message.aggregateId(), message.eventType(),
                message.destination(), payload, message.headers(), 0, createdAt);
    }
}
