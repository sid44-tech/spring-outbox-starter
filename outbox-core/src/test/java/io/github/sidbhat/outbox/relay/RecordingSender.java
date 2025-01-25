package io.github.sidbhat.outbox.relay;

import io.github.sidbhat.outbox.OutboxRecord;
import io.github.sidbhat.outbox.sender.OutboxMessageSender;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Test sender that records what it was asked to send and can be told to fail.
 */
class RecordingSender implements OutboxMessageSender {

    final List<OutboxRecord> sent = new CopyOnWriteArrayList<>();
    volatile boolean failing;

    @Override
    public void send(OutboxRecord record) {
        if (failing) {
            throw new IllegalStateException("broker unavailable");
        }
        sent.add(record);
    }

    List<UUID> sentIds() {
        return sent.stream().map(OutboxRecord::id).toList();
    }
}
