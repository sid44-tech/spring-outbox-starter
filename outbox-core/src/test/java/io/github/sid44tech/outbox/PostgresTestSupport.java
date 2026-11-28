package io.github.sid44tech.outbox;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;

import javax.sql.DataSource;
import java.util.Map;

/**
 * Base class for tests that need a real PostgreSQL. The container is started once and
 * shared by every test class (singleton container pattern).
 */
public abstract class PostgresTestSupport {

    protected static final String TABLE = "outbox_event";

    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    protected static final DataSource DATA_SOURCE;

    static {
        POSTGRES.start();
        DATA_SOURCE = new DriverManagerDataSource(POSTGRES.getJdbcUrl(), POSTGRES.getUsername(),
                POSTGRES.getPassword());
        Flyway.configure()
                .dataSource(DATA_SOURCE)
                .locations("classpath:db/outbox/postgresql")
                .placeholders(Map.of("table", TABLE))
                .load()
                .migrate();
    }

    protected JdbcTemplate jdbcTemplate;
    protected DataSourceTransactionManager transactionManager;
    protected TransactionTemplate transactionTemplate;

    @BeforeEach
    void setUpDatabase() {
        jdbcTemplate = new JdbcTemplate(DATA_SOURCE);
        transactionManager = new DataSourceTransactionManager(DATA_SOURCE);
        transactionTemplate = new TransactionTemplate(transactionManager);
        jdbcTemplate.update("DELETE FROM " + TABLE);
    }

    protected int countRows() {
        Integer count = jdbcTemplate.queryForObject("SELECT count(*) FROM " + TABLE, Integer.class);
        return count == null ? 0 : count;
    }
}
