package com.learning.kafka.consumer;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Receives only the records the filter strategy passes through — see
 * {@code filteredKafkaListenerContainerFactory} which discards orders with quantity == 0.
 */
@Component
@Slf4j
public class FilteredConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.filtered}",
            groupId = "filtered-consumer-group",
            containerFactory = "filteredKafkaListenerContainerFactory"
    )
    public void onFiltered(OrderEvent event) {
        log.info("[filtered] kept order={} quantity={}", event.getOrderId(), event.getQuantity());
    }
}
