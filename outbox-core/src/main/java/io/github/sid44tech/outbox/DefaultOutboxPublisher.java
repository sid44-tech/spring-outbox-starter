package io.github.sid44tech.outbox;

import io.github.sid44tech.outbox.store.OutboxRepository;
import org.springframework.transaction.IllegalTransactionStateException;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.time.Clock;
import java.util.UUID;

/**
 * Default {@link OutboxPublisher}: serializes the payload and inserts a row through the
 * {@link OutboxRepository}.
 * <p>
 * Publishing outside a transaction is rejected. Without a transaction the insert would
 * auto-commit on its own, and we would be back to the dual-write problem the outbox is
 * meant to solve: the event could be stored even though the business change was not.
 */
public class DefaultOutboxPublisher implements OutboxPublisher {

    private final OutboxRepository repository;
    private final PayloadSerializer serializer;
    private final Clock clock;

    public DefaultOutboxPublisher(OutboxRepository repository, PayloadSerializer serializer, Clock clock) {
        this.repository = repository;
        this.serializer = serializer;
        this.clock = clock;
    }

    @Override
    public UUID publish(OutboxMessage message) {
        if (!TransactionSynchronizationManager.isActualTransactionActive()) {
            throw new IllegalTransactionStateException(
                    "OutboxPublisher.publish() must be called inside a transaction, "
                            + "e.g. from a @Transactional method");
        }
        UUID id = UUID.randomUUID();
        String payload = serializer.serialize(message.payload());
        repository.insert(OutboxRecord.newRecord(id, message, payload, clock.instant()));
        return id;
    }
}
