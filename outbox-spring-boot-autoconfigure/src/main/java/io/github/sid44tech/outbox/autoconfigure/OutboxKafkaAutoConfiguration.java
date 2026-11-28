package io.github.sid44tech.outbox.autoconfigure;

import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import io.github.sid44tech.outbox.sender.kafka.KafkaOutboxMessageSender;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

/**
 * Publishes outbox events to Kafka when spring-kafka is on the classpath and Spring
 * Boot has configured a producer factory.
 * <p>
 * If several broker clients are on the classpath, the first one wins in the order
 * Kafka, RabbitMQ, SQS. Set {@code outbox.broker} to pick one explicitly.
 */
@AutoConfiguration(after = KafkaAutoConfiguration.class, before = OutboxRelayAutoConfiguration.class)
@ConditionalOnClass(KafkaTemplate.class)
@ConditionalOnBean(ProducerFactory.class)
@EnableConfigurationProperties(OutboxProperties.class)
@ConditionalOnProperty(prefix = "outbox", name = "broker", havingValue = "kafka", matchIfMissing = true)
public class OutboxKafkaAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(OutboxMessageSender.class)
    public KafkaOutboxMessageSender kafkaOutboxMessageSender(ProducerFactory<?, ?> producerFactory,
                                                             OutboxProperties properties) {
        return KafkaOutboxMessageSender.create(producerFactory, properties.getRelay().getSendTimeout());
    }
}
