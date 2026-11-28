package io.github.sid44tech.outbox.sender.rabbit;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.sender.OutboxHeaders;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitOperations;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class RabbitOutboxMessageSenderTest {

    private final OutboxRecord record = new OutboxRecord(UUID.randomUUID(), "Order", "42", "OrderPlaced",
            "orders.exchange/order.placed", "{\"orderId\":42}", Map.of("tenant", "acme"), 0, Instant.now());

    @Mock
    private RabbitTemplate rabbitTemplate;

    @Mock
    private ConnectionFactory connectionFactory;

    @Mock
    private RabbitOperations operations;

    private RabbitOutboxMessageSender sender;

    @BeforeEach
    void setUp() {
        when(rabbitTemplate.getConnectionFactory()).thenReturn(connectionFactory);
        sender = new RabbitOutboxMessageSender(rabbitTemplate, Duration.ofSeconds(5));
    }

    @Test
    void publishesToExchangeWithRoutingKey() {
        sender.send(record);

        ArgumentCaptor<Message> captor = ArgumentCaptor.forClass(Message.class);
        verify(rabbitTemplate).send(eq("orders.exchange"), eq("order.placed"), captor.capture());
        Message message = captor.getValue();
        assertThat(new String(message.getBody(), StandardCharsets.UTF_8)).isEqualTo("{\"orderId\":42}");
        assertThat(message.getMessageProperties().getMessageId()).isEqualTo(record.id().toString());
        assertThat(message.getMessageProperties().getType()).isEqualTo("OrderPlaced");
        assertThat(message.getMessageProperties().<String>getHeader(OutboxHeaders.AGGREGATE_ID)).isEqualTo("42");
        assertThat(message.getMessageProperties().<String>getHeader("tenant")).isEqualTo("acme");
    }

    @Test
    void waitsForPublisherConfirmWhenEnabled() {
        when(connectionFactory.isSimplePublisherConfirms()).thenReturn(true);
        when(rabbitTemplate.invoke(any())).thenAnswer(invocation ->
                invocation.<RabbitOperations.OperationsCallback<?>>getArgument(0).doInRabbit(operations));

        sender.send(record);

        verify(operations).send(eq("orders.exchange"), eq("order.placed"), any(Message.class));
        verify(operations).waitForConfirmsOrDie(5000);
    }
}
