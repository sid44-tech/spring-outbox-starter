package io.github.sid44tech.outbox.sender.sqs;

import io.github.sid44tech.outbox.OutboxRecord;
import io.github.sid44tech.outbox.sender.OutboxHeaders;
import io.github.sid44tech.outbox.sender.OutboxMessageSender;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.MessageAttributeValue;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Sends outbox records to Amazon SQS.
 * <p>
 * The destination is either a queue name, which is resolved to a URL once and cached,
 * or a full queue URL. Outbox headers become string message attributes.
 * <p>
 * For FIFO queues (name ending in {@code .fifo}) the aggregate becomes the message
 * group, so SQS keeps events for one aggregate in order, and the event id becomes the
 * deduplication id, so SQS itself drops a redelivery within its 5 minute window.
 */
public class SqsOutboxMessageSender implements OutboxMessageSender {

    private final SqsClient sqsClient;
    private final Map<String, String> queueUrls = new ConcurrentHashMap<>();

    public SqsOutboxMessageSender(SqsClient sqsClient) {
        this.sqsClient = sqsClient;
    }

    @Override
    public void send(OutboxRecord record) {
        String queueUrl = queueUrl(record.destination());
        SendMessageRequest.Builder request = SendMessageRequest.builder()
                .queueUrl(queueUrl)
                .messageBody(record.payload())
                .messageAttributes(attributes(record));
        if (queueUrl.endsWith(".fifo")) {
            request.messageGroupId(record.aggregateType() + ":" + record.aggregateId())
                    .messageDeduplicationId(record.id().toString());
        }
        sqsClient.sendMessage(request.build());
    }

    private String queueUrl(String destination) {
        if (destination.startsWith("https://") || destination.startsWith("http://")) {
            return destination;
        }
        return queueUrls.computeIfAbsent(destination,
                name -> sqsClient.getQueueUrl(builder -> builder.queueName(name)).queueUrl());
    }

    private static Map<String, MessageAttributeValue> attributes(OutboxRecord record) {
        Map<String, MessageAttributeValue> attributes = new LinkedHashMap<>();
        OutboxHeaders.of(record).forEach((name, value) -> attributes.put(name,
                MessageAttributeValue.builder().dataType("String").stringValue(value).build()));
        return attributes;
    }
}
