package io.github.sid44tech.outbox;

/**
 * Lifecycle of a row in the outbox table.
 */
public enum OutboxStatus {

    /** Written by the application, waiting for the relay. */
    PENDING,

    /** Successfully handed to the broker. */
    PUBLISHED,

    /** Gave up after too many failed attempts. Needs a human to look at it. */
    DEAD
}
