package io.github.sid44tech.outbox.autoconfigure;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sid44tech.outbox.DefaultOutboxPublisher;
import io.github.sid44tech.outbox.JacksonPayloadSerializer;
import io.github.sid44tech.outbox.OutboxPublisher;
import io.github.sid44tech.outbox.PayloadSerializer;
import io.github.sid44tech.outbox.retention.OutboxCleaner;
import io.github.sid44tech.outbox.store.JdbcOutboxRepository;
import io.github.sid44tech.outbox.store.OutboxRepository;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.condition.ConditionalOnSingleCandidate;
import org.springframework.boot.autoconfigure.jackson.JacksonAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.autoconfigure.transaction.TransactionAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;
import java.time.Clock;

/**
 * Sets up the write side of the outbox: the {@link OutboxPublisher} bean that
 * application code calls and the JDBC repository behind it.
 * <p>
 * Runs after the DataSource and transaction manager have been configured (by JDBC or
 * JPA auto-configuration) because it only makes sense when both exist. If Flyway is on
 * the classpath the outbox table is created on startup as well.
 */
@AutoConfiguration(after = {DataSourceAutoConfiguration.class, DataSourceTransactionManagerAutoConfiguration.class,
        TransactionAutoConfiguration.class, JacksonAutoConfiguration.class},
        afterName = "org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration")
@ConditionalOnClass(JdbcTemplate.class)
@ConditionalOnSingleCandidate(DataSource.class)
@ConditionalOnBean(PlatformTransactionManager.class)
@ConditionalOnProperty(prefix = "outbox", name = "enabled", havingValue = "true", matchIfMissing = true)
@EnableConfigurationProperties(OutboxProperties.class)
public class OutboxAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public OutboxRepository outboxRepository(DataSource dataSource, OutboxProperties properties) {
        // A private ObjectMapper: headers are a plain Map<String, String> and should not
        // be affected by however the application has customised its own mapper.
        return new JdbcOutboxRepository(new JdbcTemplate(dataSource), new ObjectMapper(),
                properties.getTableName());
    }

    @Bean
    @ConditionalOnMissingBean
    public PayloadSerializer outboxPayloadSerializer(ObjectProvider<ObjectMapper> objectMapper) {
        // Payloads, on the other hand, should be serialized the way the application
        // serializes everything else (date formats, modules, naming strategy...).
        return new JacksonPayloadSerializer(objectMapper.getIfAvailable(ObjectMapper::new));
    }

    @Bean
    @ConditionalOnMissingBean
    public OutboxPublisher outboxPublisher(OutboxRepository outboxRepository, PayloadSerializer outboxPayloadSerializer) {
        return new DefaultOutboxPublisher(outboxRepository, outboxPayloadSerializer, Clock.systemUTC());
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "outbox.retention", name = "enabled", havingValue = "true", matchIfMissing = true)
    public OutboxCleaner outboxCleaner(OutboxRepository outboxRepository, OutboxProperties properties) {
        OutboxProperties.Retention retention = properties.getRetention();
        return new OutboxCleaner(outboxRepository, retention.getPublishedTtl(), retention.getInterval(),
                Clock.systemUTC());
    }

    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(name = "org.flywaydb.core.Flyway")
    @ConditionalOnProperty(prefix = "outbox.schema", name = "initialize", havingValue = "true", matchIfMissing = true)
    static class SchemaConfiguration {

        @Bean
        @ConditionalOnMissingBean
        OutboxSchemaInitializer outboxSchemaInitializer(DataSource dataSource, OutboxProperties properties) {
            return new OutboxSchemaInitializer(dataSource, properties.getTableName());
        }
    }
}
