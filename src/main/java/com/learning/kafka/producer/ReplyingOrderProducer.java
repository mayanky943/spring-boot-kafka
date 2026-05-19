package com.learning.kafka.producer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;
import org.springframework.kafka.requestreply.RequestReplyFuture;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Request-Reply pattern.
 *
 * <p>The {@link ReplyingKafkaTemplate} sends a record on the request topic, the listener replies
 * on the reply topic with the original correlation header preserved (Spring matches it back to
 * the original send). The caller gets a future that completes with the consumer-side response.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class ReplyingOrderProducer {

    private final ReplyingKafkaTemplate<String, String, String> replyingKafkaTemplate;

    @Value("${app.kafka.topics.reply-request}")
    private String requestTopic;

    public CompletableFuture<String> sendAndReceive(String message) {
        ProducerRecord<String, String> record = new ProducerRecord<>(requestTopic, message);
        RequestReplyFuture<String, String, String> future = replyingKafkaTemplate.sendAndReceive(record);
        return future.thenApply(consumerRecord -> {
            log.info("Got reply: {}", consumerRecord.value());
            return consumerRecord.value();
        });
    }
}
