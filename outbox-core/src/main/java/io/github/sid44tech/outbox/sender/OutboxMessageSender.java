package io.github.sid44tech.outbox.sender;

import io.github.sid44tech.outbox.OutboxRecord;

/**
 * Sends an outbox record to a message broker.
 * <p>
 * Implementations must be <b>synchronous</b>: return only once the broker has accepted
 * the message, and throw if it did not. The relay marks a record as published as soon
 * as this method returns, so a fire-and-forget send would lose events.
 */
@FunctionalInterface
public interface OutboxMessageSender {

    void send(OutboxRecord record) throws Exception;
}
