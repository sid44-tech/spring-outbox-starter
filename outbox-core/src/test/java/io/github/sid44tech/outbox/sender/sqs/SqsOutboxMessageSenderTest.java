package io.github.sid44tech.outbox.sender.sqs;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.sender.OutboxHeaders;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SqsOutboxMessageSenderTest {

    private static final String QUEUE_URL = "https://sqs.us-east-1.amazonaws.com/123456789012/orders";

    @Mock
    private SqsClient sqsClient;

    @Test
    void resolvesQueueNameOnceAndSendsWithAttributes() {
        when(sqsClient.getQueueUrl(any(Consumer.class)))
                .thenReturn(GetQueueUrlResponse.builder().queueUrl(QUEUE_URL).build());
        SqsOutboxMessageSender sender = new SqsOutboxMessageSender(sqsClient);

        OutboxRecord record = record("orders");
        sender.send(record);
        sender.send(record("orders"));

        verify(sqsClient, times(1)).getQueueUrl(any(Consumer.class));
        ArgumentCaptor<SendMessageRequest> captor = ArgumentCaptor.forClass(SendMessageRequest.class);
        verify(sqsClient, times(2)).sendMessage(captor.capture());
        SendMessageRequest request = captor.getAllValues().get(0);
        assertThat(request.queueUrl()).isEqualTo(QUEUE_URL);
        assertThat(request.messageBody()).isEqualTo("{\"orderId\":42}");
        assertThat(request.messageAttributes().get(OutboxHeaders.EVENT_ID).stringValue())
                .isEqualTo(record.id().toString());
        assertThat(request.messageGroupId()).isNull();
    }

    @Test
    void setsGroupAndDeduplicationIdForFifoQueues() {
        SqsOutboxMessageSender sender = new SqsOutboxMessageSender(sqsClient);
        OutboxRecord record = record(QUEUE_URL + ".fifo");

        sender.send(record);

        verify(sqsClient, never()).getQueueUrl(any(Consumer.class));
        ArgumentCaptor<SendMessageRequest> captor = ArgumentCaptor.forClass(SendMessageRequest.class);
        verify(sqsClient).sendMessage(captor.capture());
        assertThat(captor.getValue().messageGroupId()).isEqualTo("Order:42");
        assertThat(captor.getValue().messageDeduplicationId()).isEqualTo(record.id().toString());
    }

    private static OutboxRecord record(String destination) {
        return new OutboxRecord(UUID.randomUUID(), "Order", "42", "OrderPlaced", destination,
                "{\"orderId\":42}", Map.of(), 0, Instant.now());
    }
}
