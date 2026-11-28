package io.github.sid44tech.outbox.relay;

import java.time.Duration;

/**
 * Decides how long to wait before retrying an event that failed to publish.
 */
@FunctionalInterface
public interface BackoffPolicy {

    /**
     * @param attempt the number of failed attempts so far, starting at 1
     * @return how long to wait before the next attempt
     */
    Duration delayFor(int attempt);
}
