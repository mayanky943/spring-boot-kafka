package com.learning.kafka.consumer;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes the orders topic with its own group, simulating an inventory service.
 *
 * <p>Demonstrates that several listeners in different groups all receive every record published
 * to the topic — a key Kafka concept (publish-subscribe via consumer groups).
 */
@Component
@Slf4j
public class InventoryConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.orders}",
            groupId = "inventory-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onOrder(OrderEvent event) {
        log.info("[inventory] reserving {} x {} for order {}",
                event.getQuantity(), event.getProduct(), event.getOrderId());
    }
}
