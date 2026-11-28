package io.github.sid44tech.outbox;

/**
 * Turns an event payload into the string that is stored in the outbox and sent to the
 * broker.
 */
@FunctionalInterface
public interface PayloadSerializer {

    String serialize(Object payload);
}
