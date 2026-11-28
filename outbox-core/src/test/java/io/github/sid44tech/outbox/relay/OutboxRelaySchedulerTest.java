package io.github.sid44tech.outbox.relay;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sid44tech.outbox.OutboxMessage;
import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.PostgresTestSupport;
import io.github.sid44tech.outbox.store.JdbcOutboxRepository;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class OutboxRelaySchedulerTest extends PostgresTestSupport {

    private final RecordingSender sender = new RecordingSender();

    private JdbcOutboxRepository repository;
    private OutboxRelayScheduler scheduler;

    @BeforeEach
    void setUp() {
        repository = new JdbcOutboxRepository(jdbcTemplate, new ObjectMapper(), TABLE);
        OutboxRelay relay = new OutboxRelay(repository, sender, transactionManager, 10, 5,
                new ExponentialBackoff(Duration.ofMillis(100), 2.0, Duration.ofSeconds(1)), Clock.systemUTC());
        scheduler = new OutboxRelayScheduler(relay, Duration.ofMillis(50));
    }

    @AfterEach
    void tearDown() {
        scheduler.stop();
    }

    @Test
    void publishesEventsInTheBackground() {
        scheduler.start();
        assertThat(scheduler.isRunning()).isTrue();

        UUID id = insert();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() ->
                assertThat(sender.sentIds()).containsExactly(id));
    }

    @Test
    void keepsPollingAfterAFailedPoll() {
        OutboxRelay flakyRelay = mock(OutboxRelay.class);
        when(flakyRelay.relayBatch())
                .thenThrow(new IllegalStateException("database is restarting"))
                .thenReturn(0);
        scheduler = new OutboxRelayScheduler(flakyRelay, Duration.ofMillis(20));

        scheduler.start();

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> verify(flakyRelay, atLeast(3)).relayBatch());
    }

    @Test
    void drainsBacklogWithinOnePoll() {
        OutboxRelay busyRelay = mock(OutboxRelay.class);
        when(busyRelay.relayBatch()).thenReturn(10, 10, 3, 0);
        scheduler = new OutboxRelayScheduler(busyRelay, Duration.ofHours(1));
        scheduler.start();

        scheduler.poll();

        verify(busyRelay, times(4)).relayBatch();
    }

    @Test
    void stopsCleanly() {
        scheduler.start();
        scheduler.stop();

        assertThat(scheduler.isRunning()).isFalse();
    }

    private UUID insert() {
        UUID id = UUID.randomUUID();
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", "1")
                .eventType("OrderPlaced")
                .payload("{}")
                .build();
        transactionTemplate.executeWithoutResult(status ->
                repository.insert(OutboxRecord.newRecord(id, message, "{}", Instant.now())));
        return id;
    }
}
