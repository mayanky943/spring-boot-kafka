package com.learning.kafka.consumer;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

/**
 * Demonstrates {@link RetryableTopic} — Spring Kafka's non-blocking retry mechanism.
 *
 * <p>When the listener throws, the record is republished to an auto-created retry topic with a
 * delay, then to {@code <topic>-retry-1}, {@code -retry-2}, ... and finally to {@code <topic>-dlt}.
 * Unlike a blocking {@code DefaultErrorHandler} retry, this does not stall the partition because
 * each retry goes through its own topic.
 *
 * <p>The {@link DltHandler}-annotated method receives messages that exhausted all retries.
 */
@Component
@Slf4j
public class RetryableConsumer {

    @RetryableTopic(
            attempts = "4",                            // initial + 3 retries
            backoff = @Backoff(delay = 1000, multiplier = 2.0),
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            autoCreateTopics = "true"
    )
    @KafkaListener(
            topics = "${app.kafka.topics.retryable}",
            groupId = "retryable-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onRetryable(OrderEvent event) {
        log.info("[retryable] attempt for order={} (simulateFailure={})",
                event.getOrderId(), event.isSimulateFailure());
        if (event.isSimulateFailure()) {
            throw new IllegalStateException("Simulated failure for order " + event.getOrderId());
        }
        log.info("[retryable] processed order {}", event.getOrderId());
    }

    @DltHandler
    public void onDlt(OrderEvent event) {
        log.error("[DLT] order ended in dead-letter topic after retries: {}", event.getOrderId());
        // persist DLT record, alert, etc.
    }
}
