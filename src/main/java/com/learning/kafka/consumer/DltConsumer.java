package com.learning.kafka.consumer;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Reads the DLT that {@code DeadLetterPublishingRecoverer} produces (configured on the orders
 * listener container factory). The recoverer adds headers with the original topic, partition,
 * exception class, and message — useful for triage.
 */
@Component
@Slf4j
public class DltConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.orders-dlt}",
            groupId = "orders-dlt-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onDlt(@Payload OrderEvent event,
                      @Header(value = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) String exceptionMessage,
                      @Header(value = KafkaHeaders.DLT_ORIGINAL_TOPIC, required = false) String originalTopic) {
        log.error("[orders-DLT] originalTopic={} order={} reason={}",
                originalTopic, event == null ? "null" : event.getOrderId(), exceptionMessage);
    }
}
