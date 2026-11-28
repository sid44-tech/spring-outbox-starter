package io.github.sid44tech.outbox.relay;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import io.github.sid44tech.outbox.store.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Clock;
import java.time.Instant;
import java.util.List;

/**
 * Moves events from the outbox table to the broker.
 * <p>
 * Each call to {@link #relayBatch()} runs in its own transaction: it locks a batch of
 * pending rows, sends each one and records the outcome. If the process dies part way
 * through, the transaction rolls back and the rows are picked up again later. That is
 * what makes delivery at-least-once.
 * <p>
 * A failed send is retried with backoff. After {@code maxAttempts} failures the event
 * is marked {@code DEAD} and left for someone to investigate, so one poison message
 * cannot block the relay forever.
 */
public class OutboxRelay {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelay.class);

    /** Keeps a huge exception message (some brokers echo the whole payload) out of the table. */
    static final int MAX_ERROR_LENGTH = 2000;

    private final OutboxRepository repository;
    private final OutboxMessageSender sender;
    private final TransactionTemplate transactionTemplate;
    private final int batchSize;
    private final int maxAttempts;
    private final BackoffPolicy backoff;
    private final Clock clock;

    public OutboxRelay(OutboxRepository repository, OutboxMessageSender sender,
                       PlatformTransactionManager transactionManager, int batchSize, int maxAttempts,
                       BackoffPolicy backoff, Clock clock) {
        if (batchSize < 1) {
            throw new IllegalArgumentException("batchSize must be at least 1");
        }
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be at least 1");
        }
        this.repository = repository;
        this.sender = sender;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
        this.batchSize = batchSize;
        this.maxAttempts = maxAttempts;
        this.backoff = backoff;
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
        }
        catch (Exception e) {
            recordFailure(record, e);
            return;
        }
        repository.markPublished(record.id(), clock.instant());
        log.debug("Published outbox event {} ({}) to {}", record.id(), record.eventType(), record.destination());
    }

    private void recordFailure(OutboxRecord record, Exception e) {
        int attempts = record.attempts() + 1;
        String error = describe(e);
        if (attempts >= maxAttempts) {
            repository.markDead(record.id(), attempts, error);
            log.error("Giving up on outbox event {} to {} after {} attempts", record.id(), record.destination(),
                    attempts, e);
            return;
        }
        Instant nextAttempt = clock.instant().plus(backoff.delayFor(attempts));
        repository.markForRetry(record.id(), attempts, nextAttempt, error);
        log.warn("Failed to publish outbox event {} to {} (attempt {}/{}), retrying at {}: {}", record.id(),
                record.destination(), attempts, maxAttempts, nextAttempt, error);
    }

    /**
     * The exception and its causes on one line, e.g.
     * {@code KafkaException: Send failed <- TimeoutException: Topic orders not present}.
     */
    static String describe(Throwable e) {
        StringBuilder text = new StringBuilder();
        for (Throwable t = e; t != null && text.length() < MAX_ERROR_LENGTH; t = t.getCause()) {
            if (!text.isEmpty()) {
                text.append(" <- ");
            }
            text.append(t.getClass().getSimpleName());
            if (t.getMessage() != null) {
                text.append(": ").append(t.getMessage());
            }
            if (t.getCause() == t) {
                break;
            }
        }
        return text.length() <= MAX_ERROR_LENGTH ? text.toString() : text.substring(0, MAX_ERROR_LENGTH);
    }
}
