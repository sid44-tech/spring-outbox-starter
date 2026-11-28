package io.github.sid44tech.outbox.autoconfigure;

import io.github.sid44tech.outbox.store.JdbcOutboxRepository;
import org.flywaydb.core.Flyway;
import org.springframework.beans.factory.InitializingBean;

import javax.sql.DataSource;
import java.util.Map;

/**
 * Creates the outbox table on startup with Flyway.
 * <p>
 * Uses its own Flyway instance with its own history table, completely separate from
 * the application's migrations. That way our version numbers can never clash with the
 * application's {@code V1__...}, and the application keeps full control over its own
 * Flyway setup.
 */
public class OutboxSchemaInitializer implements InitializingBean {

    static final String LOCATION = "classpath:db/outbox/postgresql";

    private final DataSource dataSource;
    private final String tableName;

    public OutboxSchemaInitializer(DataSource dataSource, String tableName) {
        this.dataSource = dataSource;
        this.tableName = JdbcOutboxRepository.requireValidTableName(tableName);
    }

    @Override
    public void afterPropertiesSet() {
        Flyway.configure()
                .dataSource(dataSource)
                .locations(LOCATION)
                .table(tableName + "_schema_history")
                .placeholders(Map.of("table", tableName))
                // The schema usually already contains the application's tables. Baseline
                // at 0 so that our V1 still runs against a non-empty schema.
                .baselineOnMigrate(true)
                .baselineVersion("0")
                .load()
                .migrate();
    }
}
