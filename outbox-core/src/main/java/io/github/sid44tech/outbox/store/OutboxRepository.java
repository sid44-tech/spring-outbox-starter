package io.github.sid44tech.outbox.store;

import io.github.sid44tech.outbox.OutboxRecord;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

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

    /**
     * Locks and returns up to {@code limit} pending records that are due at {@code now},
     * oldest first. Rows that another transaction has already locked are skipped, so
     * several relay instances can poll the same table without publishing a row twice.
     * <p>
     * Must be called inside a transaction; the locks are held until it ends.
     */
    List<OutboxRecord> claimBatch(int limit, Instant now);

    /**
     * Marks a record as successfully published.
     */
    void markPublished(UUID id, Instant publishedAt);

    /**
     * Records a failed attempt and schedules the next one.
     */
    void markForRetry(UUID id, int attempts, Instant nextAttemptAt, String error);

    /**
     * Records the final failed attempt. The relay will not pick the record up again.
     */
    void markDead(UUID id, int attempts, String error);

    /**
     * Deletes up to {@code limit} published records that were published before
     * {@code cutoff}. Pending and dead records are never deleted.
     *
     * @return the number of deleted records
     */
    int deletePublishedBefore(Instant cutoff, int limit);
}
