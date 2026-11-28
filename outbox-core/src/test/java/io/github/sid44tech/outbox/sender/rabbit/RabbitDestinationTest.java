package io.github.sid44tech.outbox.sender.rabbit;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class RabbitDestinationTest {

    @Test
    void exchangeAndRoutingKey() {
        assertThat(RabbitDestination.parse("orders.exchange/order.placed"))
                .isEqualTo(new RabbitDestination("orders.exchange", "order.placed"));
    }

    @Test
    void queueNameUsesDefaultExchange() {
        assertThat(RabbitDestination.parse("orders")).isEqualTo(new RabbitDestination("", "orders"));
    }

    @Test
    void emptyRoutingKey() {
        assertThat(RabbitDestination.parse("fanout/")).isEqualTo(new RabbitDestination("fanout", ""));
    }
}
