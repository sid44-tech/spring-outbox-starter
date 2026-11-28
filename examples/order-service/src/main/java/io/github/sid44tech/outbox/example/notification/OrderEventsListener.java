package io.github.sid44tech.outbox.example.notification;

import io.github.sid44tech.outbox.sender.OutboxHeaders;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Stands in for a downstream service (say, notifications) consuming OrderPlaced.
 * It lives in the same app only to keep the example small.
 */
@Component
public class OrderEventsListener {

    private static final Logger log = LoggerFactory.getLogger(OrderEventsListener.class);

    private final ProcessedEvents processedEvents;

    OrderEventsListener(ProcessedEvents processedEvents) {
        this.processedEvents = processedEvents;
    }

    @KafkaListener(topics = "orders", groupId = "order-notifications")
    public void onOrderEvent(ConsumerRecord<String, String> record) {
        handle(UUID.fromString(header(record, OutboxHeaders.EVENT_ID)), header(record, OutboxHeaders.EVENT_TYPE),
                record.value());
    }

    /**
     * Handles an event exactly once per event id. The dedup insert and the "real work"
     * share a transaction, so if the work fails the event is not marked as processed.
     *
     * @return {@code true} if the event was handled, {@code false} if it was a duplicate
     */
    @Transactional
    public boolean handle(UUID eventId, String eventType, String payload) {
        if (!processedEvents.markProcessed(eventId)) {
            log.info("Ignoring duplicate {} {}", eventType, eventId);
            return false;
        }
        log.info("Sending confirmation for {} {}: {}", eventType, eventId, payload);
        return true;
    }

    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null) {
            throw new IllegalArgumentException("Missing header " + name);
        }
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
