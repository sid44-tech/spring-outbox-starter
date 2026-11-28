package io.github.sid44tech.outbox.sender;

import io.github.sid44tech.outbox.OutboxRecord;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Header names every sender attaches to outgoing messages.
 * <p>
 * Delivery is at-least-once, so consumers will occasionally see the same event twice
 * (for example when the relay crashes after sending but before marking the row as
 * published). {@link #EVENT_ID} is stable across those redeliveries and is what
 * consumers should deduplicate on.
 */
public final class OutboxHeaders {

    public static final String EVENT_ID = "outbox-event-id";
    public static final String EVENT_TYPE = "outbox-event-type";
    public static final String AGGREGATE_TYPE = "outbox-aggregate-type";
    public static final String AGGREGATE_ID = "outbox-aggregate-id";

    private OutboxHeaders() {
    }

    /**
     * The headers to send for a record: the standard outbox headers followed by any
     * custom headers the application added.
     */
    public static Map<String, String> of(OutboxRecord record) {
        Map<String, String> headers = new LinkedHashMap<>();
        headers.put(EVENT_ID, record.id().toString());
        headers.put(EVENT_TYPE, record.eventType());
        headers.put(AGGREGATE_TYPE, record.aggregateType());
        headers.put(AGGREGATE_ID, record.aggregateId());
        record.headers().forEach(headers::putIfAbsent);
        return headers;
    }
}
