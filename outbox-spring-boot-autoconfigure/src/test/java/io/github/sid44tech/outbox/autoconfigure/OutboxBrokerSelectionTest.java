package io.github.sid44tech.outbox.autoconfigure;

import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import io.github.sid44tech.outbox.sender.kafka.KafkaOutboxMessageSender;
import io.github.sid44tech.outbox.sender.rabbit.RabbitOutboxMessageSender;
import io.github.sid44tech.outbox.sender.sqs.SqsOutboxMessageSender;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * All three broker clients are on the test classpath here, which is exactly the case
 * {@code outbox.broker} exists for.
 */
class OutboxBrokerSelectionTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class, KafkaAutoConfiguration.class,
                    RabbitAutoConfiguration.class, OutboxAutoConfiguration.class, OutboxKafkaAutoConfiguration.class,
                    OutboxRabbitAutoConfiguration.class, OutboxSqsAutoConfiguration.class,
                    OutboxRelayAutoConfiguration.class))
            .withUserConfiguration(TestDatabaseConfiguration.class, SqsConfiguration.class)
            .withPropertyValues("outbox.schema.initialize=false", "outbox.relay.poll-interval=1h");

    @Test
    void prefersKafkaByDefault() {
        contextRunner.run(context -> assertThat(context.getBean(OutboxMessageSender.class))
                .isInstanceOf(KafkaOutboxMessageSender.class));
    }

    @Test
    void selectsRabbitMq() {
        contextRunner.withPropertyValues("outbox.broker=rabbitmq").run(context -> {
            assertThat(context).hasSingleBean(OutboxMessageSender.class);
            assertThat(context.getBean(OutboxMessageSender.class)).isInstanceOf(RabbitOutboxMessageSender.class);
        });
    }

    @Test
    void selectsSqs() {
        contextRunner.withPropertyValues("outbox.broker=sqs").run(context -> {
            assertThat(context).hasSingleBean(OutboxMessageSender.class);
            assertThat(context.getBean(OutboxMessageSender.class)).isInstanceOf(SqsOutboxMessageSender.class);
        });
    }

    @Test
    void rejectsUnknownBroker() {
        contextRunner.withPropertyValues("outbox.broker=pigeon").run(context -> assertThat(context).hasFailed());
    }

    @Configuration(proxyBeanMethods = false)
    static class SqsConfiguration {

        @Bean
        SqsClient sqsClient() {
            return SqsClient.builder()
                    .region(Region.US_EAST_1)
                    .credentialsProvider(AnonymousCredentialsProvider.create())
                    .build();
        }
    }
}
