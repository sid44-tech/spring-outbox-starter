package io.github.sid44tech.outbox.sender.rabbit;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.sender.OutboxHeaders;
import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;

/**
 * Sends outbox records to RabbitMQ. See {@link RabbitDestination} for how the
 * destination is interpreted.
 * <p>
 * A plain AMQP publish returns as soon as the bytes are written to the socket, which
 * says nothing about whether the broker kept the message. For real at-least-once
 * delivery enable publisher confirms
 * ({@code spring.rabbitmq.publisher-confirm-type=simple}); this sender then waits for
 * the broker's confirm before returning.
 */
public class RabbitOutboxMessageSender implements OutboxMessageSender {

    private final RabbitTemplate rabbitTemplate;
    private final Duration confirmTimeout;

    public RabbitOutboxMessageSender(RabbitTemplate rabbitTemplate, Duration confirmTimeout) {
        this.rabbitTemplate = rabbitTemplate;
        this.confirmTimeout = confirmTimeout;
    }

    @Override
    public void send(OutboxRecord record) {
        RabbitDestination destination = RabbitDestination.parse(record.destination());
        Message message = toMessage(record);
        if (rabbitTemplate.getConnectionFactory().isSimplePublisherConfirms()) {
            rabbitTemplate.invoke(operations -> {
                operations.send(destination.exchange(), destination.routingKey(), message);
                operations.waitForConfirmsOrDie(confirmTimeout.toMillis());
                return null;
            });
        }
        else {
            rabbitTemplate.send(destination.exchange(), destination.routingKey(), message);
        }
    }

    private static Message toMessage(OutboxRecord record) {
        MessageProperties properties = new MessageProperties();
        properties.setMessageId(record.id().toString());
        properties.setType(record.eventType());
        properties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        properties.setContentEncoding(StandardCharsets.UTF_8.name());
        properties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        OutboxHeaders.of(record).forEach(properties::setHeader);
        return new Message(record.payload().getBytes(StandardCharsets.UTF_8), properties);
    }
}
