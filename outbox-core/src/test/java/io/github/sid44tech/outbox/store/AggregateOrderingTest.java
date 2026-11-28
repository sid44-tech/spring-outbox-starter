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

/**
 * Events for the same aggregate must reach the broker in the order they were written,
 * even with retries and several relay instances.
 */
class AggregateOrderingTest extends PostgresTestSupport {

    private final Instant now = Instant.now().truncatedTo(ChronoUnit.MILLIS);

    private JdbcOutboxRepository repository;

    @BeforeEach
    void setUp() {
        repository = new JdbcOutboxRepository(jdbcTemplate, new ObjectMapper(), TABLE);
    }

    @Test
    void onlyOldestPendingEventPerAggregateIsClaimed() {
        UUID order1Created = insert("1");
        UUID order1Paid = insert("1");
        UUID order2Created = insert("2");

        assertThat(claim()).extracting(OutboxRecord::id).containsExactly(order1Created, order2Created);

        transactionTemplate.executeWithoutResult(status -> repository.markPublished(order1Created, now));

        assertThat(claim()).extracting(OutboxRecord::id).containsExactly(order1Paid, order2Created);
    }

    @Test
    void laterEventWaitsWhileEarlierOneIsBackingOff() {
        UUID first = insert("1");
        insert("1");
        transactionTemplate.executeWithoutResult(status ->
                repository.markForRetry(first, 1, now.plusSeconds(60), "broker unavailable"));

        assertThat(claim()).isEmpty();

        // When the retry is due, the first event comes back - and still only the first.
        List<OutboxRecord> later = transactionTemplate.execute(status -> repository.claimBatch(10, now.plusSeconds(61)));
        assertThat(later).extracting(OutboxRecord::id).containsExactly(first);
    }

    @Test
    void deadEventNoLongerBlocksItsAggregate() {
        UUID first = insert("1");
        UUID second = insert("1");
        transactionTemplate.executeWithoutResult(status -> repository.markDead(first, 10, "poison"));

        assertThat(claim()).extracting(OutboxRecord::id).containsExactly(second);
    }

    @Test
    void anotherInstanceCannotSkipAheadOfALockedEvent() throws Exception {
        UUID first = insert("1");
        insert("1");

        CountDownLatch locked = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CompletableFuture<List<OutboxRecord>> instanceA = CompletableFuture.supplyAsync(() ->
                transactionTemplate.execute(status -> {
                    List<OutboxRecord> batch = repository.claimBatch(10, now);
                    locked.countDown();
                    await(release);
                    return batch;
                }));
        assertThat(locked.await(10, TimeUnit.SECONDS)).isTrue();

        assertThat(claim()).isEmpty();

        release.countDown();
        assertThat(instanceA.get(10, TimeUnit.SECONDS)).extracting(OutboxRecord::id).containsExactly(first);
    }

    private List<OutboxRecord> claim() {
        return transactionTemplate.execute(status -> repository.claimBatch(10, now));
    }

    private UUID insert(String orderId) {
        UUID id = UUID.randomUUID();
        OutboxMessage message = OutboxMessage.builder()
                .destination("orders")
                .aggregate("Order", orderId)
                .eventType("OrderEvent")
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
