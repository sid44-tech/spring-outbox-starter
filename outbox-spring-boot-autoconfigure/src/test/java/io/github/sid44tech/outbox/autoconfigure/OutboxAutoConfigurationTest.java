package io.github.sid44tech.outbox.autoconfigure;

import io.github.sid44tech.outbox.OutboxPublisher;
import io.github.sid44tech.outbox.PayloadSerializer;
import io.github.sid44tech.outbox.retention.OutboxCleaner;
import io.github.sid44tech.outbox.store.OutboxRepository;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(JacksonAutoConfiguration.class, OutboxAutoConfiguration.class))
            .withPropertyValues("outbox.schema.initialize=false");

    @Test
    void createsPublisherWhenDataSourceAndTransactionManagerExist() {
        contextRunner.withUserConfiguration(TestDatabaseConfiguration.class).run(context -> {
            assertThat(context).hasSingleBean(OutboxPublisher.class);
            assertThat(context).hasSingleBean(OutboxRepository.class);
            assertThat(context).hasSingleBean(PayloadSerializer.class);
            assertThat(context).hasSingleBean(OutboxCleaner.class);
        });
    }

    @Test
    void retentionCanBeDisabled() {
        contextRunner.withUserConfiguration(TestDatabaseConfiguration.class)
                .withPropertyValues("outbox.retention.enabled=false")
                .run(context -> {
                    assertThat(context).hasSingleBean(OutboxPublisher.class);
                    assertThat(context).doesNotHaveBean(OutboxCleaner.class);
                });
    }

    @Test
    void backsOffWithoutDataSource() {
        contextRunner.run(context -> assertThat(context).doesNotHaveBean(OutboxPublisher.class));
    }

    @Test
    void canBeDisabled() {
        contextRunner.withUserConfiguration(TestDatabaseConfiguration.class)
                .withPropertyValues("outbox.enabled=false")
                .run(context -> assertThat(context).doesNotHaveBean(OutboxPublisher.class));
    }

    @Test
    void failsFastOnInvalidTableName() {
        contextRunner.withUserConfiguration(TestDatabaseConfiguration.class)
                .withPropertyValues("outbox.table-name=outbox; DROP TABLE orders")
                .run(context -> assertThat(context).hasFailed()
                        .getFailure().rootCause().hasMessageContaining("Invalid outbox table name"));
    }

    @Test
    void backsOffWhenUserDefinesTheirOwnSerializer() {
        contextRunner.withUserConfiguration(TestDatabaseConfiguration.class, CustomSerializerConfiguration.class)
                .run(context -> assertThat(context.getBean(PayloadSerializer.class))
                        .isSameAs(context.getBean("customSerializer")));
    }

    @Configuration(proxyBeanMethods = false)
    static class CustomSerializerConfiguration {

        @Bean
        PayloadSerializer customSerializer() {
            return String::valueOf;
        }
    }
}
