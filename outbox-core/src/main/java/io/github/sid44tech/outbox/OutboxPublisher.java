package io.github.sid44tech.outbox;

import java.util.UUID;

/**
 * Entry point for application code.
 * <p>
 * Call {@link #publish(OutboxMessage)} from inside a transactional method instead of
 * sending to the broker directly:
 *
 * <pre>{@code
 * @Transactional
 * public void placeOrder(Order order) {
 *     orderRepository.save(order);
 *     outboxPublisher.publish(OutboxMessage.builder()
 *             .destination("orders")
 *             .aggregate("Order", order.getId())
 *             .payload(new OrderPlaced(order.getId()))
 *             .build());
 * }
 * }</pre>
 *
 * The event is written to the outbox table in the same transaction as the order. If the
 * transaction rolls back, the event disappears with it.
 */
public interface OutboxPublisher {

    /**
     * Stores the message in the outbox as part of the current transaction.
     *
     * @return the id assigned to the event; the same id is sent to the broker
     * @throws org.springframework.transaction.IllegalTransactionStateException if there
     *         is no active transaction
     */
    UUID publish(OutboxMessage message);
}
