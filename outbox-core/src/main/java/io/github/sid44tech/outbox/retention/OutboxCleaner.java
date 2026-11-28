package io.github.sid44tech.outbox.retention;

import io.github.sid44tech.outbox.store.OutboxRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Periodically deletes events that were published more than {@code retention} ago.
 * <p>
 * Without this the outbox table only ever grows. Published rows are kept for a while
 * rather than deleted immediately because they are handy when debugging ("did we ever
 * send that event?"). Dead rows are never deleted automatically.
 * <p>
 * Safe to run on every instance: deletes are idempotent, so the worst case is two
 * instances deleting the same chunk.
 */
public class OutboxCleaner implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxCleaner.class);

    static final int CHUNK_SIZE = 1000;

    private final OutboxRepository repository;
    private final Duration retention;
    private final Duration interval;
    private final Clock clock;

    private ScheduledExecutorService executor;
    private volatile boolean running;

    public OutboxCleaner(OutboxRepository repository, Duration retention, Duration interval, Clock clock) {
        this.repository = repository;
        this.retention = retention;
        this.interval = interval;
        this.clock = clock;
    }

    /**
     * Deletes all published events older than the retention period.
     *
     * @return the number of deleted events
     */
    public int purge() {
        Instant cutoff = clock.instant().minus(retention);
        int total = 0;
        int deleted;
        do {
            deleted = repository.deletePublishedBefore(cutoff, CHUNK_SIZE);
            total += deleted;
        }
        while (deleted == CHUNK_SIZE);
        if (total > 0) {
            log.info("Deleted {} outbox events published before {}", total, cutoff);
        }
        return total;
    }

    private void runPurge() {
        try {
            purge();
        }
        catch (Throwable ex) {
            log.error("Outbox cleanup failed, will retry in {}", interval, ex);
        }
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "outbox-cleaner");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::runPurge, interval.toMillis(), interval.toMillis(),
                TimeUnit.MILLISECONDS);
        running = true;
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        executor.shutdownNow();
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
