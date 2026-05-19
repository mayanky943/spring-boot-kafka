package com.learning.kafka.producer;

import com.learning.kafka.model.OrderEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

/**
 * Demonstrates the most-common producer patterns:
 * <ul>
 *     <li>Asynchronous send + {@link CompletableFuture} callback (preferred for throughput)</li>
 *     <li>Synchronous send — {@code .get()} blocks until ack (lower throughput, simpler)</li>
 *     <li>Adding custom headers</li>
 *     <li>Sending to a non-default topic (for retry/DLT demonstrations)</li>
 * </ul>
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.orders}")        private String ordersTopic;
    @Value("${app.kafka.topics.retryable}")     private String retryableTopic;
    @Value("${app.kafka.topics.filtered}")      private String filteredTopic;
    @Value("${app.kafka.topics.batch}")         private String batchTopic;
    @Value("${app.kafka.topics.streams-input}") private String streamsInputTopic;

    /** Non-blocking send; callback fires once Kafka acks (or fails). */
    public void sendAsync(OrderEvent event) {
        ProducerRecord<String, Object> record = recordWithHeaders(ordersTopic, event);
        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(record);
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Sent orderId={} to partition={} offset={}",
                        event.getOrderId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send orderId={}", event.getOrderId(), ex);
            }
        });
    }

    /** Blocking send — useful when callers cannot proceed without an ack. */
    public void sendSync(OrderEvent event) {
        try {
            SendResult<String, Object> result =
                    kafkaTemplate.send(ordersTopic, event.getCustomerId(), event).get();
            log.info("[sync] orderId={} partition={} offset={}",
                    event.getOrderId(),
                    result.getRecordMetadata().partition(),
                    result.getRecordMetadata().offset());
        } catch (InterruptedException | ExecutionException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("Synchronous send failed", e);
        }
    }

    public void sendToRetryable(OrderEvent event) {
        kafkaTemplate.send(retryableTopic, event.getOrderId(), event);
        log.info("Sent failing order to retryable-topic: {}", event.getOrderId());
    }

    public void sendToFiltered(OrderEvent event) {
        kafkaTemplate.send(filteredTopic, event.getOrderId(), event);
    }

    public void sendToBatch(OrderEvent event) {
        kafkaTemplate.send(batchTopic, event.getOrderId(), event);
    }

    public void sendToStreamsInput(OrderEvent event) {
        kafkaTemplate.send(streamsInputTopic, event.getOrderId(), event);
    }

    private ProducerRecord<String, Object> recordWithHeaders(String topic, OrderEvent event) {
        ProducerRecord<String, Object> record =
                new ProducerRecord<>(topic, null, event.getCustomerId(), event);
        record.headers().add(new RecordHeader("source", "order-api".getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("eventType", "OrderCreated".getBytes(StandardCharsets.UTF_8)));
        return record;
    }
}
