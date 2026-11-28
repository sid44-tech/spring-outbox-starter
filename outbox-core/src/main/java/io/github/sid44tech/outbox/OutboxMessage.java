package io.github.sid44tech.outbox;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * An event that the application wants to publish to a message broker.
 * <p>
 * The message is not sent anywhere directly. {@link OutboxPublisher} stores it in the
 * outbox table as part of the caller's transaction and the relay publishes it later.
 *
 * @param destination   where the relay sends the event: a Kafka topic, a RabbitMQ
 *                      {@code exchange/routingKey} or queue, or an SQS queue name/URL
 * @param aggregateType the kind of entity the event is about, e.g. {@code Order}
 * @param aggregateId   the id of that entity; events for the same aggregate are
 *                      published in the order they were written
 * @param eventType     a name for the event, e.g. {@code OrderPlaced}
 * @param payload       the event body; strings are stored as-is, anything else is
 *                      serialized (JSON by default)
 * @param headers       extra headers to send along with the event
 */
public record OutboxMessage(
        String destination,
        String aggregateType,
        String aggregateId,
        String eventType,
        Object payload,
        Map<String, String> headers) {

    public OutboxMessage {
        requireText(destination, "destination");
        requireText(aggregateType, "aggregateType");
        requireText(aggregateId, "aggregateId");
        requireText(eventType, "eventType");
        Objects.requireNonNull(payload, "payload must not be null");
        headers = headers == null ? Map.of() : Map.copyOf(headers);
    }

    public static Builder builder() {
        return new Builder();
    }

    private static void requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
    }

    public static final class Builder {

        private String destination;
        private String aggregateType;
        private String aggregateId;
        private String eventType;
        private Object payload;
        private final Map<String, String> headers = new LinkedHashMap<>();

        private Builder() {
        }

        public Builder destination(String destination) {
            this.destination = destination;
            return this;
        }

        public Builder aggregate(String aggregateType, Object aggregateId) {
            this.aggregateType = aggregateType;
            this.aggregateId = aggregateId == null ? null : String.valueOf(aggregateId);
            return this;
        }

        public Builder eventType(String eventType) {
            this.eventType = eventType;
            return this;
        }

        /**
         * Sets the payload. If no event type has been given, the simple class name of
         * the payload is used, so {@code new OrderPlaced(..)} becomes {@code OrderPlaced}.
         */
        public Builder payload(Object payload) {
            this.payload = payload;
            return this;
        }

        public Builder header(String name, String value) {
            this.headers.put(name, value);
            return this;
        }

        public OutboxMessage build() {
            String type = eventType;
            if (type == null && payload != null && !(payload instanceof CharSequence)) {
                type = payload.getClass().getSimpleName();
            }
            return new OutboxMessage(destination, aggregateType, aggregateId, type, payload, headers);
        }
    }
}
