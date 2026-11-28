package io.github.sid44tech.outbox.relay;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

import java.time.Duration;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Runs the {@link OutboxRelay} on a fixed delay in a background thread.
 * <p>
 * Implemented as a {@link SmartLifecycle} rather than with {@code @Scheduled} so the
 * application does not need {@code @EnableScheduling}, and so the relay starts only
 * after the context is fully up and stops before the DataSource is closed.
 */
public class OutboxRelayScheduler implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayScheduler.class);

    private final OutboxRelay relay;
    private final Duration pollInterval;

    private ScheduledExecutorService executor;
    private volatile boolean running;

    public OutboxRelayScheduler(OutboxRelay relay, Duration pollInterval) {
        this.relay = relay;
        this.pollInterval = pollInterval;
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "outbox-relay");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::poll, pollInterval.toMillis(), pollInterval.toMillis(),
                TimeUnit.MILLISECONDS);
        running = true;
        log.info("Outbox relay started, polling every {}", pollInterval);
    }

    /**
     * Relays batches until the outbox has nothing due, then goes back to sleep. Under
     * load this means a backlog drains as fast as the broker accepts it instead of one
     * batch per poll interval.
     */
    void poll() {
        try {
            int processed;
            do {
                processed = relay.relayBatch();
            }
            while (processed > 0 && running && !Thread.currentThread().isInterrupted());
        }
        catch (Throwable ex) {
            // Must not let anything escape: a ScheduledExecutorService silently cancels a
            // task whose run throws, and the relay would stop for good after, say, one
            // database failover.
            log.error("Outbox relay poll failed, will retry in {}", pollInterval, ex);
        }
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        executor.shutdown();
        try {
            if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                executor.shutdownNow();
            }
        }
        catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("Outbox relay stopped");
    }

    @Override
    public boolean isRunning() {
        return running;
    }
}
