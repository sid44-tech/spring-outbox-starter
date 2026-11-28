package io.github.sid44tech.outbox.example.notification;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.UUID;

/**
 * Remembers which events this consumer has already handled.
 * <p>
 * The outbox delivers at-least-once, so the same event can arrive more than once. The
 * primary key on event_id turns "have I seen this?" into a single atomic insert.
 */
@Repository
public class ProcessedEvents {

    private final JdbcTemplate jdbcTemplate;

    ProcessedEvents(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /**
     * @return {@code true} if this is the first time we see the event
     */
    public boolean markProcessed(UUID eventId) {
        int inserted = jdbcTemplate.update(
                "INSERT INTO processed_event (event_id, processed_at) VALUES (?, now()) ON CONFLICT DO NOTHING",
                eventId);
        return inserted == 1;
    }
}
