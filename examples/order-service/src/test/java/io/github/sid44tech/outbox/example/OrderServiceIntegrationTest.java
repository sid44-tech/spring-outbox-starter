package io.github.sid44tech.outbox.example;

import io.github.sid44tech.outbox.example.notification.OrderEventsListener;
import io.github.sid44tech.outbox.example.order.Order;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * The whole round trip: order service -> outbox table -> relay -> Kafka -> listener.
 * Postgres runs in a container (we rely on SKIP LOCKED, so H2 won't do); Kafka is the
 * embedded broker from spring-kafka-test.
 */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka(partitions = 1)
@Testcontainers
class OrderServiceIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired
    OrderService orderService;

    @Autowired
    OrderEventsListener listener;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    TransactionTemplate transactionTemplate;

    @Test
    void placedOrderReachesTheConsumer() {
        Order order = orderService.placeOrder("customer-1", new BigDecimal("19.99"));

        UUID eventId = jdbcTemplate.queryForObject(
                "SELECT id FROM outbox_event WHERE aggregate_id = ?", UUID.class, order.getId().toString());

        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(outboxStatus(eventId)).isEqualTo("PUBLISHED");
            assertThat(processed(eventId)).isTrue();
        });
    }

    @Test
    void rolledBackOrderIsNeverPublished() {
        AtomicReference<UUID> orderId = new AtomicReference<>();

        transactionTemplate.executeWithoutResult(status -> {
            orderId.set(orderService.placeOrder("customer-2", new BigDecimal("5.00")).getId());
            // Something later in the same transaction fails.
            status.setRollbackOnly();
        });

        assertThat(count("SELECT count(*) FROM orders WHERE id = ?", orderId.get())).isZero();
        assertThat(count("SELECT count(*) FROM outbox_event WHERE aggregate_id = ?", orderId.get().toString()))
                .isZero();
    }

    @Test
    void duplicateDeliveryIsHandledOnce() {
        UUID eventId = UUID.randomUUID();

        assertThat(listener.handle(eventId, "OrderPlaced", "{}")).isTrue();
        assertThat(listener.handle(eventId, "OrderPlaced", "{}")).isFalse();
    }

    private String outboxStatus(UUID eventId) {
        return jdbcTemplate.queryForObject("SELECT status FROM outbox_event WHERE id = ?", String.class, eventId);
    }

    private boolean processed(UUID eventId) {
        return count("SELECT count(*) FROM processed_event WHERE event_id = ?", eventId) == 1;
    }

    private int count(String sql, Object arg) {
        Integer count = jdbcTemplate.queryForObject(sql, Integer.class, arg);
        return count == null ? 0 : count;
    }
}
