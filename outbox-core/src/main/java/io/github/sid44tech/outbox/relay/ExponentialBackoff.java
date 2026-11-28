package io.github.sid44tech.outbox.relay;

import java.time.Duration;

/**
 * Doubles (or multiplies by {@code multiplier}) the delay after every failure, up to a
 * maximum. With the defaults of 1s and x2 the delays are 1s, 2s, 4s, 8s, ...
 * <p>
 * Backing off matters when the broker is down: without it, every instance would hammer
 * the broker (and the database) with the same failing batch on every poll.
 */
public class ExponentialBackoff implements BackoffPolicy {

    private final Duration initialDelay;
    private final double multiplier;
    private final Duration maxDelay;

    public ExponentialBackoff(Duration initialDelay, double multiplier, Duration maxDelay) {
        if (initialDelay.isNegative() || initialDelay.isZero()) {
            throw new IllegalArgumentException("initialDelay must be positive");
        }
        if (multiplier < 1.0) {
            throw new IllegalArgumentException("multiplier must be >= 1.0");
        }
        if (maxDelay.compareTo(initialDelay) < 0) {
            throw new IllegalArgumentException("maxDelay must be >= initialDelay");
        }
        this.initialDelay = initialDelay;
        this.multiplier = multiplier;
        this.maxDelay = maxDelay;
    }

    @Override
    public Duration delayFor(int attempt) {
        if (attempt < 1) {
            throw new IllegalArgumentException("attempt must be >= 1");
        }
        // Work in doubles so large attempt counts saturate at maxDelay instead of overflowing.
        double millis = initialDelay.toMillis() * Math.pow(multiplier, attempt - 1);
        if (millis >= maxDelay.toMillis()) {
            return maxDelay;
        }
        return Duration.ofMillis((long) millis);
    }
}
