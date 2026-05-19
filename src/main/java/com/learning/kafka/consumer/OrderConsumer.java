package com.learning.kafka.consumer;

import com.learning.kafka.model.OrderEvent;
import com.learning.kafka.service.OrderService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Most common consumer pattern.
 *
 * <p>Annotate any Spring bean's method with {@link KafkaListener} and Spring's listener container
 * picks up the records, deserialises, and invokes the method. We accept the full
 * {@link ConsumerRecord} below so we can inspect headers, partition, offset.
 *
 * <p>Multiple methods can share a topic via different {@code groupId}s — each Kafka consumer group
 * gets its own copy of every message. Below the {@code Order-Audit} listener is a separate group
 * so it sees the same events as the persistence consumer.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderConsumer {

    private final OrderService orderService;

    @KafkaListener(
            topics = "${app.kafka.topics.orders}",
            groupId = "order-persistence-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void persistOrder(@Payload OrderEvent event,
                             @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                             @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                             @Header(KafkaHeaders.OFFSET) long offset,
                             @Header(value = "source", required = false) String source) {
        log.info("[persist] topic={} partition={} offset={} source={} order={}",
                topic, partition, offset, source, event.getOrderId());
        orderService.upsertFromEvent(event);
    }

    /** Separate consumer group → sees every order independently. Used for audit logging. */
    @KafkaListener(
            topics = "${app.kafka.topics.orders}",
            groupId = "order-audit-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void auditOrder(ConsumerRecord<String, OrderEvent> record) {
        log.info("[audit] order={} (partition {} / offset {})",
                record.value().getOrderId(), record.partition(), record.offset());
    }
}
