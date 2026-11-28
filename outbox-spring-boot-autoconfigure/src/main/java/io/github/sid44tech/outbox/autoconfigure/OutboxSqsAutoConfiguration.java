package io.github.sid44tech.outbox.autoconfigure;

import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import io.github.sid44tech.outbox.sender.sqs.SqsOutboxMessageSender;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.context.annotation.Bean;
import software.amazon.awssdk.services.sqs.SqsClient;

/**
 * Publishes outbox events to SQS when the AWS SDK is on the classpath.
 * <p>
 * Spring Boot does not configure AWS clients itself, so the application has to define
 * an {@link SqsClient} bean (with its region and credentials). We deliberately do not
 * create a default client: guessing at AWS configuration tends to fail in confusing
 * ways at startup.
 */
@AutoConfiguration(after = {OutboxKafkaAutoConfiguration.class, OutboxRabbitAutoConfiguration.class},
        before = OutboxRelayAutoConfiguration.class)
@ConditionalOnClass(SqsClient.class)
@ConditionalOnSingleCandidate(SqsClient.class)
@ConditionalOnProperty(prefix = "outbox", name = "broker", havingValue = "sqs", matchIfMissing = true)
public class OutboxSqsAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(OutboxMessageSender.class)
    public SqsOutboxMessageSender sqsOutboxMessageSender(SqsClient sqsClient) {
        return new SqsOutboxMessageSender(sqsClient);
    }
}
