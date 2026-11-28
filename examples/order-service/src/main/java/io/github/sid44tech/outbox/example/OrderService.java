package io.github.sid44tech.outbox.example;

import io.github.sid44tech.outbox.OutboxMessage;
import io.github.sid44tech.outbox.OutboxPublisher;
import io.github.sid44tech.outbox.example.order.Order;
import io.github.sid44tech.outbox.example.order.OrderPlaced;
import io.github.sid44tech.outbox.example.order.OrderRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Service
public class OrderService {

    public static final String ORDERS_TOPIC = "orders";

    private final OrderRepository orderRepository;
    private final OutboxPublisher outboxPublisher;

    public OrderService(OrderRepository orderRepository, OutboxPublisher outboxPublisher) {
        this.orderRepository = orderRepository;
        this.outboxPublisher = outboxPublisher;
    }

    /**
     * Saves the order and records an OrderPlaced event in one transaction.
     * <p>
     * Compare with the tempting version that calls {@code kafkaTemplate.send(..)} here:
     * that send is not part of the database transaction, so a failed commit would still
     * announce an order that doesn't exist, and a crash after the commit would lose the
     * event. With the outbox both rows commit or neither does, and the relay takes care
     * of getting the event to Kafka.
     */
    @Transactional
    public Order placeOrder(String customerId, BigDecimal amount) {
        Order order = orderRepository.save(new Order(UUID.randomUUID(), customerId, amount, Instant.now()));

        outboxPublisher.publish(OutboxMessage.builder()
                .destination(ORDERS_TOPIC)
                .aggregate("Order", order.getId())
                .payload(new OrderPlaced(order.getId(), customerId, amount, order.getCreatedAt()))
                .build());

        return order;
    }
}
