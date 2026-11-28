package io.github.sid44tech.outbox.sender.kafka;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.sender.OutboxHeaders;
import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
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
public class KafkaOutboxMessageSender implements OutboxMessageSender, DisposableBean {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Duration sendTimeout;
    private final boolean ownsTemplate;

    public KafkaOutboxMessageSender(KafkaTemplate<String, String> kafkaTemplate, Duration sendTimeout) {
        this(kafkaTemplate, sendTimeout, false);
    }

    private KafkaOutboxMessageSender(KafkaTemplate<String, String> kafkaTemplate, Duration sendTimeout,
                                     boolean ownsTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.sendTimeout = sendTimeout;
        this.ownsTemplate = ownsTemplate;
    }

    /**
     * Creates a sender on top of the application's producer factory, reusing its
     * connection settings but forcing String serializers. The payload is already
     * serialized, so sending it through, say, a JsonSerializer would wrap it in quotes.
     */
    @SuppressWarnings("unchecked")
    public static KafkaOutboxMessageSender create(ProducerFactory<?, ?> producerFactory, Duration sendTimeout) {
        Map<String, Object> overrides = Map.of(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        KafkaTemplate<String, String> template =
                new KafkaTemplate<>((ProducerFactory<String, String>) producerFactory, overrides);
        return new KafkaOutboxMessageSender(template, sendTimeout, true);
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

    @Override
    public void destroy() {
        // Only close what we created; a template passed in belongs to the application.
        if (ownsTemplate) {
            kafkaTemplate.destroy();
        }
    }
}
