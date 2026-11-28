package io.github.sid44tech.outbox.autoconfigure;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration;
import org.springframework.boot.autoconfigure.jdbc.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class OutboxSchemaInitializerTest {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    private ApplicationContextRunner contextRunner() {
        return new ApplicationContextRunner()
                .withConfiguration(AutoConfigurations.of(DataSourceAutoConfiguration.class,
                        DataSourceTransactionManagerAutoConfiguration.class, OutboxAutoConfiguration.class))
                .withPropertyValues(
                        "spring.datasource.url=" + postgres.getJdbcUrl(),
                        "spring.datasource.username=" + postgres.getUsername(),
                        "spring.datasource.password=" + postgres.getPassword());
    }

    @Test
    void createsOutboxTableNextToExistingApplicationTables() {
        JdbcTemplate jdbc = new JdbcTemplate(new DriverManagerDataSource(
                postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword()));
        jdbc.execute("CREATE TABLE IF NOT EXISTS orders (id BIGINT PRIMARY KEY)");

        contextRunner()
                .withPropertyValues("outbox.table-name=order_outbox")
                .run(context -> {
                    assertThat(context).hasNotFailed().hasSingleBean(OutboxSchemaInitializer.class);
                    assertThat(tableExists(jdbc, "order_outbox")).isTrue();
                    assertThat(tableExists(jdbc, "order_outbox_schema_history")).isTrue();
                });

        // Running again is a no-op.
        contextRunner()
                .withPropertyValues("outbox.table-name=order_outbox")
                .run(context -> assertThat(context).hasNotFailed());
    }

    @Test
    void canBeTurnedOff() {
        contextRunner()
                .withPropertyValues("outbox.table-name=unmanaged_outbox", "outbox.schema.initialize=false")
                .run(context -> assertThat(context).doesNotHaveBean(OutboxSchemaInitializer.class));
    }

    private static boolean tableExists(JdbcTemplate jdbc, String table) {
        Integer count = jdbc.queryForObject(
                "SELECT count(*) FROM information_schema.tables WHERE table_name = ?", Integer.class, table);
        return count != null && count == 1;
    }
}
