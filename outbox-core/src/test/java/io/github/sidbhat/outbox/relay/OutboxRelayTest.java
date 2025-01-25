package io.github.sidbhat.outbox.relay;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sidbhat.outbox.OutboxMessage;
import io.github.sidbhat.outbox.OutboxRecord;
import io.github.sidbhat.outbox.PostgresTestSupport;
import io.github.sidbhat.outbox.store.JdbcOutboxRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRelayTest extends PostgresTestSupport {

    private final RecordingSender sender = new RecordingSender();

    private JdbcOutboxRepository repository;
    private OutboxRelay relay;

    @BeforeEach
    void setUp() {
        repository = new JdbcOutboxRepository(jdbcTemplate, new ObjectMapper(), TABLE);
        relay = new OutboxRelay(repository, sender, transactionManager, 10, Clock.systemUTC());
    }

    @Test
    void publishesPendingEventsAndMarksThemPublished() {
        UUID first = insert("1");
        UUID second = insert("2");

        int processed = relay.relayBatch();

        assertThat(processed).isEqualTo(2);
        assertThat(sender.sentIds()).containsExactly(first, second);
        assertThat(statusOf(first)).isEqualTo("PUBLISHED");
        assertThat(statusOf(second)).isEqualTo("PUBLISHED");
        assertThat(relay.relayBatch()).isZero();
    }

    @Test
    void leavesEventPendingWhenSendFails() {
        UUID id = insert("1");
        sender.failing = true;

        relay.relayBatch();

        assertThat(statusOf(id)).isEqualTo("PENDING");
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
                repository.insert(OutboxRecord.newRecord(id, message, "{}", Instant.now())));
        return id;
    }

    private String statusOf(UUID id) {
        return jdbcTemplate.queryForObject("SELECT status FROM " + TABLE + " WHERE id = ?", String.class, id);
    }
}
