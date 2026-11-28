package io.github.sid44tech.outbox.retention;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sid44tech.outbox.OutboxMessage;
import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.PostgresTestSupport;
import io.github.sid44tech.outbox.store.JdbcOutboxRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxCleanerTest extends PostgresTestSupport {

    private final Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);

    private JdbcOutboxRepository repository;
    private OutboxCleaner cleaner;

    @BeforeEach
    void setUp() {
        repository = new JdbcOutboxRepository(jdbcTemplate, new ObjectMapper(), TABLE);
        cleaner = new OutboxCleaner(repository, Duration.ofDays(7), Duration.ofHours(1),
                Clock.fixed(now, ZoneOffset.UTC));
    }

    @Test
    void deletesOnlyOldPublishedEvents() {
        UUID oldPublished = insert();
        UUID recentPublished = insert();
        UUID pending = insert();
        UUID dead = insert();
        transactionTemplate.executeWithoutResult(status -> {
            repository.markPublished(oldPublished, now.minus(Duration.ofDays(8)));
            repository.markPublished(recentPublished, now.minus(Duration.ofDays(1)));
            repository.markDead(dead, 10, "poison");
        });

        assertThat(cleaner.purge()).isEqualTo(1);

        assertThat(remainingIds()).containsExactlyInAnyOrder(recentPublished, pending, dead);
    }

    @Test
    void deletesInChunks() {
        int count = OutboxCleaner.CHUNK_SIZE + 5;
        jdbcTemplate.update("""
                INSERT INTO %s (id, aggregate_type, aggregate_id, event_type, destination, payload, status,
                                created_at, next_attempt_at, published_at)
                SELECT gen_random_uuid(), 'Order', n::text, 'OrderPlaced', 'orders', '{}', 'PUBLISHED',
                       now(), now(), now() - interval '30 days'
                FROM generate_series(1, ?) AS n
                """.formatted(TABLE), count);

        assertThat(cleaner.purge()).isEqualTo(count);
        assertThat(countRows()).isZero();
    }

    private List<UUID> remainingIds() {
        return jdbcTemplate.queryForList("SELECT id FROM " + TABLE, UUID.class);
    }

    private UUID insert() {
        UUID id = UUID.randomUUID();
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", id)
                .eventType("OrderPlaced")
                .payload("{}")
                .build();
        repository.insert(OutboxRecord.newRecord(id, message, "{}", now));
        return id;
    }
}
