package io.github.sid44tech.outbox;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class OutboxMessageTest {

    record OrderPlaced(long orderId) {
    }

    @Test
    void buildsMessage() {
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", 42L)
                .eventType("OrderPlaced")
                .payload("{\"orderId\":42}")
                .header("source", "test")
                .build();

        assertThat(message.destination()).isEqualTo("orders");
        assertThat(message.aggregateType()).isEqualTo("Order");
        assertThat(message.aggregateId()).isEqualTo("42");
        assertThat(message.eventType()).isEqualTo("OrderPlaced");
        assertThat(message.headers()).containsEntry("source", "test");
    }

    @Test
    void defaultsEventTypeToPayloadClassName() {
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", 42L)
                .payload(new OrderPlaced(42L))
                .build();

        assertThat(message.eventType()).isEqualTo("OrderPlaced");
    }

    @Test
    void requiresEventTypeForStringPayloads() {
        assertThatIllegalArgumentException().isThrownBy(() -> OutboxMessage.builder()
                        .destination("orders")
                        .aggregate("Order", 42L)
                        .payload("{}")
                        .build())
                .withMessageContaining("eventType");
    }

    @Test
    void rejectsMissingAggregate() {
        assertThatIllegalArgumentException().isThrownBy(() -> OutboxMessage.builder()
                        .destination("orders")
                        .payload(new OrderPlaced(1L))
                        .build())
                .withMessageContaining("aggregateType");
    }

    @Test
    void headersAreImmutable() {
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", 1L)
                .payload(new OrderPlaced(1L))
                .build();

        assertThat(message.headers()).isUnmodifiable();
    }
}
