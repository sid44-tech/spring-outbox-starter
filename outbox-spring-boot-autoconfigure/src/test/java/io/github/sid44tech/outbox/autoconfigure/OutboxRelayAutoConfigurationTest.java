package io.github.sid44tech.outbox.autoconfigure;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.relay.OutboxRelay;
import io.github.sid44tech.outbox.relay.OutboxRelayScheduler;
import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import io.github.sid44tech.outbox.sender.kafka.KafkaOutboxMessageSender;
import org.junit.jupiter.api.Test;
import io.github.sid44tech.outbox.sender.rabbit.RabbitOutboxMessageSender;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.amqp.RabbitAutoConfiguration;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaAutoConfiguration;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRelayAutoConfigurationTest {

    // Long poll interval: the relay must never actually run against the fake DataSource.
    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class, KafkaAutoConfiguration.class,
                    RabbitAutoConfiguration.class, OutboxAutoConfiguration.class, OutboxKafkaAutoConfiguration.class,
                    OutboxRabbitAutoConfiguration.class, OutboxRelayAutoConfiguration.class))
            .withUserConfiguration(TestDatabaseConfiguration.class)
            .withPropertyValues("outbox.schema.initialize=false", "outbox.relay.poll-interval=1h");

    @Test
    void usesKafkaWhenItIsOnTheClasspath() {
        contextRunner.run(context -> {
            assertThat(context).hasSingleBean(KafkaOutboxMessageSender.class);
            assertThat(context).hasSingleBean(OutboxRelay.class);
            assertThat(context).hasSingleBean(OutboxRelayScheduler.class);
            assertThat(context.getBean(OutboxRelayScheduler.class).isRunning()).isTrue();
            // The application's own KafkaTemplate is untouched and still unique.
            assertThat(context).hasSingleBean(KafkaTemplate.class);
        });
    }

    @Test
    void usesRabbitWhenKafkaIsAbsent() {
        contextRunner.withClassLoader(new FilteredClassLoader(KafkaTemplate.class)).run(context -> {
            assertThat(context).hasSingleBean(RabbitOutboxMessageSender.class);
            assertThat(context).hasSingleBean(OutboxRelay.class);
        });
    }

    @Test
    void noRelayWithoutASender() {
        contextRunner.withClassLoader(new FilteredClassLoader(KafkaTemplate.class, RabbitTemplate.class)).run(context -> {
            assertThat(context).doesNotHaveBean(OutboxMessageSender.class);
            assertThat(context).doesNotHaveBean(OutboxRelay.class);
        });
    }

    @Test
    void applicationSenderTakesPrecedence() {
        contextRunner.withUserConfiguration(CustomSenderConfiguration.class).run(context -> {
            assertThat(context).doesNotHaveBean(KafkaOutboxMessageSender.class);
            assertThat(context).hasSingleBean(OutboxRelay.class);
        });
    }

    @Test
    void relayCanBeDisabled() {
        contextRunner.withPropertyValues("outbox.relay.enabled=false").run(context -> {
            assertThat(context).hasSingleBean(KafkaOutboxMessageSender.class);
            assertThat(context).doesNotHaveBean(OutboxRelay.class);
            assertThat(context).doesNotHaveBean(OutboxRelayScheduler.class);
        });
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomSenderConfiguration {

        @Bean
        OutboxMessageSender customSender() {
            return (OutboxRecord record) -> {
            };
        }
    }
}
