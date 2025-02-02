package io.github.sidbhat.outbox.sender.kafka;

import io.github.sidbhat.outbox.OutboxRecord;
import io.github.sidbhat.outbox.sender.OutboxHeaders;
import io.github.sidbhat.outbox.sender.OutboxMessageSender;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

/**
 * Sends outbox records to Kafka.
 * <ul>
 *     <li>topic = the record's destination</li>
 *     <li>key = the aggregate id, so all events for one aggregate land on the same
 *     partition and keep their order</li>
 *     <li>value = the payload</li>
 * </ul>
 * The send blocks until the broker acknowledges it (or the timeout expires).
 */
public class KafkaOutboxMessageSender implements OutboxMessageSender {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Duration sendTimeout;

    public KafkaOutboxMessageSender(KafkaTemplate<String, String> kafkaTemplate, Duration sendTimeout) {
        this.kafkaTemplate = kafkaTemplate;
        this.sendTimeout = sendTimeout;
    }

    @Override
    public void send(OutboxRecord record) throws Exception {
        List<Header> headers = OutboxHeaders.of(record).entrySet().stream()
                .<Header>map(header -> new RecordHeader(header.getKey(),
                        header.getValue().getBytes(StandardCharsets.UTF_8)))
                .toList();
        ProducerRecord<String, String> producerRecord = new ProducerRecord<>(record.destination(), null,
                record.aggregateId(), record.payload(), headers);
        try {
            kafkaTemplate.send(producerRecord).get(sendTimeout.toMillis(), TimeUnit.MILLISECONDS);
        }
        catch (ExecutionException e) {
            if (e.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw e;
        }
    }
}
