package com.learning.kafka.consumer;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumes the transactional topic.
 *
 * <p>Because the consumer factory sets {@code isolation.level=read_committed}, only records from
 * <em>committed</em> producer transactions are returned. Records produced inside a transaction
 * that was aborted are filtered out by the broker — that is the consumer half of exactly-once.
 */
@Component
@Slf4j
public class TransactionalOrderConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.tx-orders}",
            groupId = "tx-orders-consumer",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onTxOrder(OrderEvent event) {
        log.info("[tx] received committed order={}", event.getOrderId());
    }
}
