package io.github.sid44tech.outbox.autoconfigure;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;

import javax.sql.DataSource;

/**
 * A DataSource that is never actually connected to. Enough to exercise the conditions
 * of the auto-configuration without needing a database.
 */
@Configuration(proxyBeanMethods = false)
class TestDatabaseConfiguration {

    @Bean
    DataSource dataSource() {
        return new DriverManagerDataSource("jdbc:postgresql://localhost:1/unused");
    }

    @Bean
    PlatformTransactionManager transactionManager(DataSource dataSource) {
        return new DataSourceTransactionManager(dataSource);
    }
}
