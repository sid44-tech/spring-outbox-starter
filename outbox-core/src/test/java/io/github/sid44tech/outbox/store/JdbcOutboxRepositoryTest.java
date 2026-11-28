package io.github.sid44tech.outbox.store;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.sid44tech.outbox.OutboxMessage;
import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.PostgresTestSupport;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcOutboxRepositoryTest extends PostgresTestSupport {

    private final Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);

    private JdbcOutboxRepository repository;

    @BeforeEach
    void setUp() {
        repository = new JdbcOutboxRepository(jdbcTemplate, new ObjectMapper(), TABLE);
    }

    @Test
    void roundTripsRecord() {
        OutboxRecord record = OutboxRecord.newRecord(UUID.randomUUID(), OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", 7)
                .eventType("OrderPlaced")
                .payload("{}")
                .header("tenant", "acme")
                .build(), "{}", now);

        transactionTemplate.executeWithoutResult(status -> repository.insert(record));

        List<OutboxRecord> claimed = claim(10);
        assertThat(claimed).containsExactly(record);
    }

    @Test
    void claimsOldestFirst() {
        UUID first = insert("Order", "1");
        UUID second = insert("Order", "2");
        UUID third = insert("Order", "3");

        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(first, second, third);
    }

    @Test
    void doesNotClaimPublishedEvents() {
        UUID published = insert("Order", "1");
        UUID pending = insert("Order", "2");
        transactionTemplate.executeWithoutResult(status -> repository.markPublished(published, now));

        assertThat(claim(10)).extracting(OutboxRecord::id).containsExactly(pending);
    }

    @Test
    void skipsRowsLockedByAnotherRelay() throws Exception {
        UUID first = insert("Order", "1");
        UUID second = insert("Order", "2");

        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        // "Instance A" claims one row and keeps its transaction open.
        CompletableFuture<List<OutboxRecord>> instanceA = CompletableFuture.supplyAsync(() ->
                transactionTemplate.execute(status -> {
                    List<OutboxRecord> batch = repository.claimBatch(1, now);
                    locked.countDown();
                    await(release);
                    return batch;
                }));
        assertThat(locked.await(10, TimeUnit.SECONDS)).isTrue();

        // "Instance B" polls at the same time and must not see A's row.
        List<OutboxRecord> instanceB = claim(10);

        release.countDown();
        assertThat(instanceA.get(10, TimeUnit.SECONDS)).extracting(OutboxRecord::id).containsExactly(first);
        assertThat(instanceB).extracting(OutboxRecord::id).containsExactly(second);
    }

    private List<OutboxRecord> claim(int limit) {
        return transactionTemplate.execute(status -> repository.claimBatch(limit, now));
    }

    private UUID insert(String aggregateType, String aggregateId) {
        UUID id = UUID.randomUUID();
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate(aggregateType, aggregateId)
                .eventType("OrderPlaced")
                .payload("{}")
                .build();
        transactionTemplate.executeWithoutResult(status ->
                repository.insert(OutboxRecord.newRecord(id, message, "{}", now)));
        return id;
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await(10, TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
