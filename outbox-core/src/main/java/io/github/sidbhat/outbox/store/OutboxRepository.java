package io.github.sidbhat.outbox.store;

import io.github.sidbhat.outbox.OutboxRecord;

/**
 * Storage for outbox records.
 * <p>
 * Implementations must use the caller's transaction rather than opening their own;
 * that is the whole point of the outbox.
 */
public interface OutboxRepository {

    /**
     * Inserts a new pending record.
     */
    void insert(OutboxRecord record);
}
