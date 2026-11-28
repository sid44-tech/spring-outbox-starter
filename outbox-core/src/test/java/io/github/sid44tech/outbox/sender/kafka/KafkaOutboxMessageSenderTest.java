package io.github.sid44tech.outbox.sender.kafka;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.sender.OutboxHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class KafkaOutboxMessageSenderTest {

    private final OutboxRecord record = new OutboxRecord(UUID.randomUUID(), "Order", "42", "OrderPlaced",
            "orders", "{\"orderId\":42}", Map.of("tenant", "acme"), 0, Instant.now());

    @Mock
    private KafkaTemplate<String, String> kafkaTemplate;

    @Test
    @SuppressWarnings("unchecked")
    void sendsToTopicKeyedByAggregateId() throws Exception {
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));

        new KafkaOutboxMessageSender(kafkaTemplate, Duration.ofSeconds(1)).send(record);

        ArgumentCaptor<ProducerRecord<String, String>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
        verify(kafkaTemplate).send(captor.capture());
        ProducerRecord<String, String> sent = captor.getValue();
        assertThat(sent.topic()).isEqualTo("orders");
        assertThat(sent.key()).isEqualTo("42");
        assertThat(sent.value()).isEqualTo("{\"orderId\":42}");
        assertThat(header(sent, OutboxHeaders.EVENT_ID)).isEqualTo(record.id().toString());
        assertThat(header(sent, OutboxHeaders.EVENT_TYPE)).isEqualTo("OrderPlaced");
        assertThat(header(sent, "tenant")).isEqualTo("acme");
    }

    @Test
    @SuppressWarnings("unchecked")
    void propagatesBrokerFailure() {
        when(kafkaTemplate.send(any(ProducerRecord.class)))
                .thenReturn(CompletableFuture.failedFuture(new TimeoutException("no leader")));

        assertThatThrownBy(() -> new KafkaOutboxMessageSender(kafkaTemplate, Duration.ofSeconds(1)).send(record))
                .isInstanceOf(TimeoutException.class)
                .hasMessage("no leader");
    }

    @Test
    @SuppressWarnings("unchecked")
    void failsWhenBrokerDoesNotAnswerInTime() {
        when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(new CompletableFuture<>());

        assertThatThrownBy(() -> new KafkaOutboxMessageSender(kafkaTemplate, Duration.ofMillis(50)).send(record))
                .isInstanceOf(java.util.concurrent.TimeoutException.class);
    }

    private static String header(ProducerRecord<String, String> record, String name) {
        return new String(record.headers().lastHeader(name).value(), StandardCharsets.UTF_8);
    }
}
