package io.github.sidbhat.outbox.autoconfigure;

import io.github.sidbhat.outbox.sender.OutboxMessageSender;
import io.github.sidbhat.outbox.sender.rabbit.RabbitOutboxMessageSender;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

/**
 * Publishes outbox events to RabbitMQ when spring-rabbit is on the classpath and a
 * {@link RabbitTemplate} is available.
 */
@AutoConfiguration(after = {RabbitAutoConfiguration.class, OutboxKafkaAutoConfiguration.class},
        before = OutboxRelayAutoConfiguration.class)
@ConditionalOnClass(RabbitTemplate.class)
@ConditionalOnSingleCandidate(RabbitTemplate.class)
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxRabbitAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(OutboxMessageSender.class)
    public RabbitOutboxMessageSender rabbitOutboxMessageSender(RabbitTemplate rabbitTemplate,
                                                               OutboxProperties properties) {
        return new RabbitOutboxMessageSender(rabbitTemplate, properties.getRelay().getSendTimeout());
    }
}
