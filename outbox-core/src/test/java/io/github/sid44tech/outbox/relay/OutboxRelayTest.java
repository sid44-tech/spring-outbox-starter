package io.github.sid44tech.outbox.relay;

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
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRelayTest extends PostgresTestSupport {

    private static final Duration BACKOFF = Duration.ofSeconds(30);
    private static final int MAX_ATTEMPTS = 3;

    private final RecordingSender sender = new RecordingSender();
    private final MutableClock clock = new MutableClock(Instant.now().truncatedTo(ChronoUnit.MILLIS));

    private JdbcOutboxRepository repository;
    private OutboxRelay relay;

    @BeforeEach
    void setUp() {
        repository = new JdbcOutboxRepository(jdbcTemplate, new ObjectMapper(), TABLE);
        relay = new OutboxRelay(repository, sender, transactionManager, 10, MAX_ATTEMPTS,
                new ExponentialBackoff(BACKOFF, 2.0, Duration.ofMinutes(10)), clock);
    }

    @Test
    void publishesPendingEventsAndMarksThemPublished() {
        UUID first = insert("1");
        UUID second = insert("2");

        int processed = relay.relayBatch();

        assertThat(processed).isEqualTo(2);
        assertThat(sender.sentIds()).containsExactly(first, second);
        assertThat(row(first)).containsEntry("status", "PUBLISHED");
        assertThat(row(second)).containsEntry("status", "PUBLISHED");
        assertThat(relay.relayBatch()).isZero();
    }

    @Test
    void schedulesRetryWithBackoffWhenSendFails() {
        UUID id = insert("1");
        sender.failing = true;

        relay.relayBatch();

        Map<String, Object> row = row(id);
        assertThat(row).containsEntry("status", "PENDING").containsEntry("attempts", 1);
        assertThat(row.get("last_error").toString()).contains("broker unavailable");
        assertThat(nextAttemptAt(row)).isEqualTo(clock.instant().plus(BACKOFF));

        // Not due yet, so the next poll leaves it alone.
        assertThat(relay.relayBatch()).isZero();

        // Once the backoff has passed and the broker is back, it goes through.
        clock.advance(BACKOFF);
        sender.failing = false;
        assertThat(relay.relayBatch()).isEqualTo(1);
        assertThat(row(id)).containsEntry("status", "PUBLISHED");
        assertThat(row(id).get("last_error")).isNull();
    }

    @Test
    void marksEventDeadAfterMaxAttempts() {
        UUID id = insert("1");
        sender.failing = true;

        for (int i = 0; i < MAX_ATTEMPTS; i++) {
            relay.relayBatch();
            clock.advance(Duration.ofHours(1));
        }

        assertThat(row(id)).containsEntry("status", "DEAD").containsEntry("attempts", MAX_ATTEMPTS);
        assertThat(relay.relayBatch()).isZero();
    }

    @Test
    void oneFailingEventDoesNotStopTheRestOfTheBatch() {
        UUID poison = insert("1");
        UUID healthy = insert("2");
        RecordingSender selective = new RecordingSender() {
            @Override
            public void send(OutboxRecord record) {
                if (record.id().equals(poison)) {
                    throw new IllegalArgumentException("message too large");
                }
                super.send(record);
            }
        };
        relay = new OutboxRelay(repository, selective, transactionManager, 10, MAX_ATTEMPTS,
                new ExponentialBackoff(BACKOFF, 2.0, Duration.ofMinutes(10)), clock);

        relay.relayBatch();

        assertThat(selective.sentIds()).containsExactly(healthy);
        assertThat(row(poison)).containsEntry("status", "PENDING");
        assertThat(row(healthy)).containsEntry("status", "PUBLISHED");
    }

    @Test
    void storesShortErrorWithCauseChain() {
        UUID id = insert("1");
        relay = new OutboxRelay(repository, record -> {
            throw new IllegalStateException("Send failed", new RuntimeException("x".repeat(10_000)));
        }, transactionManager, 10, MAX_ATTEMPTS, new ExponentialBackoff(BACKOFF, 2.0, Duration.ofMinutes(10)), clock);

        relay.relayBatch();

        String error = (String) row(id).get("last_error");
        assertThat(error).startsWith("IllegalStateException: Send failed <- RuntimeException: xxx");
        assertThat(error).hasSize(OutboxRelay.MAX_ERROR_LENGTH);
    }

    private UUID insert(String aggregateId) {
        UUID id = UUID.randomUUID();
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", aggregateId)
                .eventType("OrderPlaced")
                .payload("{}")
                .build();
        transactionTemplate.executeWithoutResult(status ->
                repository.insert(OutboxRecord.newRecord(id, message, "{}", clock.instant())));
        return id;
    }

    private Map<String, Object> row(UUID id) {
        return jdbcTemplate.queryForMap("SELECT * FROM " + TABLE + " WHERE id = ?", id);
    }

    private static Instant nextAttemptAt(Map<String, Object> row) {
        return ((java.sql.Timestamp) row.get("next_attempt_at")).toInstant();
    }

    static final class MutableClock extends Clock {

        private Instant now;

        MutableClock(Instant now) {
            this.now = now;
        }

        void advance(Duration duration) {
            now = now.plus(duration);
        }

        @Override
        public Instant instant() {
            return now;
        }

        @Override
        public ZoneOffset getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(java.time.ZoneId zone) {
            return this;
        }
    }
}
