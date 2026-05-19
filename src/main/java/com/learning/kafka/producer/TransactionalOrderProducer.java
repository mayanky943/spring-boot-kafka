package com.learning.kafka.producer;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Sends two records inside a Kafka transaction.
 *
 * <p>If the second send (or any code in the method) throws, the transaction is aborted and
 * <strong>neither</strong> record becomes visible to consumers configured with
 * {@code isolation.level=read_committed}. This is how exactly-once is achieved.
 *
 * <p>{@code @Transactional} attaches the call to the {@code KafkaTransactionManager} bean; on
 * successful return Kafka commits the producer transaction.
 */
@Component
@Slf4j
public class TransactionalOrderProducer {

    private final KafkaTemplate<String, Object> txKafkaTemplate;

    @Value("${app.kafka.topics.tx-orders}")
    private String txTopic;

    public TransactionalOrderProducer(
            @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, Object> txKafkaTemplate) {
        this.txKafkaTemplate = txKafkaTemplate;
    }

    @Transactional("kafkaTransactionManager")
    public void sendInTransaction(OrderEvent event) {
        log.info("BEGIN TX orderId={}", event.getOrderId());
        txKafkaTemplate.send(txTopic, event.getOrderId(), event);
        // Pretend we also write an audit copy inside the same transaction.
        OrderEvent audit = OrderEvent.builder()
                .orderId(event.getOrderId() + "-audit")
                .customerId(event.getCustomerId())
                .product(event.getProduct())
                .quantity(event.getQuantity())
                .amount(event.getAmount())
                .createdAt(event.getCreatedAt())
                .status(event.getStatus())
                .build();
        txKafkaTemplate.send(txTopic, audit.getOrderId(), audit);
        log.info("COMMIT TX orderId={}", event.getOrderId());
    }
}
