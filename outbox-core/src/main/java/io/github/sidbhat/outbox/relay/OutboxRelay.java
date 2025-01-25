package io.github.sidbhat.outbox.relay;

import io.github.sidbhat.outbox.OutboxRecord;
import io.github.sidbhat.outbox.sender.OutboxMessageSender;
import io.github.sidbhat.outbox.store.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.util.List;

/**
 * Moves events from the outbox table to the broker.
 * <p>
 * Each call to {@link #relayBatch()} runs in its own transaction: it locks a batch of
 * pending rows, sends each one and records the outcome. If the process dies part way
 * through, the transaction rolls back and the rows are picked up again later. That is
 * what makes delivery at-least-once.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    private final OutboxRepository repository;
    private final OutboxMessageSender sender;
    private final TransactionTemplate transactionTemplate;
    private final int batchSize;
    private final Clock clock;

    public OutboxRelay(OutboxRepository repository, OutboxMessageSender sender,
                       PlatformTransactionManager transactionManager, int batchSize, Clock clock) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1");
        }
        this.repository = repository;
        this.sender = sender;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.batchSize = batchSize;
        this.clock = clock;
    }

    /**
     * Relays one batch of due events.
     *
     * @return the number of events that were attempted
     */
    public int relayBatch() {
        Integer processed = transactionTemplate.execute(status -> {
            List<OutboxRecord> batch = repository.claimBatch(batchSize, clock.instant());
            batch.forEach(this::relay);
            return batch.size();
        });
        return processed == null ? 0 : processed;
    }

    private void relay(OutboxRecord record) {
        try {
            sender.send(record);
            repository.markPublished(record.id(), clock.instant());
            log.debug("Published outbox event {} ({}) to {}", record.id(), record.eventType(), record.destination());
        }
        catch (Exception e) {
            // Leave the row pending; it will be picked up again on the next poll.
            log.warn("Failed to publish outbox event {} to {}: {}", record.id(), record.destination(), e.toString());
        }
    }
}
