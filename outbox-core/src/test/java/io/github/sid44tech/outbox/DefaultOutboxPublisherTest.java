package io.github.sid44tech.outbox;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sid44tech.outbox.store.JdbcOutboxRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.IllegalTransactionStateException;

import java.time.Clock;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DefaultOutboxPublisherTest extends PostgresTestSupport {

    record OrderPlaced(long orderId) {
    }

    private DefaultOutboxPublisher publisher;

    @BeforeEach
    void setUp() {
        jdbcTemplate.execute("CREATE TABLE IF NOT EXISTS test_orders (id BIGINT PRIMARY KEY)");
        jdbcTemplate.update("DELETE FROM test_orders");
        ObjectMapper objectMapper = new ObjectMapper();
        publisher = new DefaultOutboxPublisher(new JdbcOutboxRepository(jdbcTemplate, objectMapper, TABLE),
                new JacksonPayloadSerializer(objectMapper), Clock.systemUTC());
    }

    @Test
    void eventIsStoredWhenTransactionCommits() {
        UUID id = transactionTemplate.execute(status -> {
            jdbcTemplate.update("INSERT INTO test_orders (id) VALUES (42)");
            return publisher.publish(orderPlaced(42));
        });

        Map<String, Object> row = jdbcTemplate.queryForMap("SELECT * FROM " + TABLE + " WHERE id = ?", id);
        assertThat(row)
                .containsEntry("aggregate_type", "Order")
                .containsEntry("aggregate_id", "42")
                .containsEntry("event_type", "OrderPlaced")
                .containsEntry("destination", "orders")
                .containsEntry("payload", "{\"orderId\":42}")
                .containsEntry("status", "PENDING")
                .containsEntry("attempts", 0);
    }

    @Test
    void eventDisappearsWhenTransactionRollsBack() {
        assertThatThrownBy(() -> transactionTemplate.executeWithoutResult(status -> {
            jdbcTemplate.update("INSERT INTO test_orders (id) VALUES (42)");
            publisher.publish(orderPlaced(42));
            throw new IllegalStateException("payment declined");
        })).hasMessage("payment declined");

        assertThat(countRows()).isZero();
        assertThat(jdbcTemplate.queryForObject("SELECT count(*) FROM test_orders", Integer.class)).isZero();
    }

    @Test
    void refusesToPublishWithoutTransaction() {
        assertThatThrownBy(() -> publisher.publish(orderPlaced(42)))
                .isInstanceOf(IllegalTransactionStateException.class);

        assertThat(countRows()).isZero();
    }

    private static OutboxMessage orderPlaced(long orderId) {
        return OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", orderId)
                .payload(new OrderPlaced(orderId))
                .build();
    }
}
