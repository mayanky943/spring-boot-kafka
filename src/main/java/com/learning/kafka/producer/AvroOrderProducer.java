package com.learning.kafka.producer;

import com.learning.kafka.avro.OrderAvro;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.time.Instant;

/**
 * Sends {@link OrderAvro} records.
 *
 * <p>{@code OrderAvro} is generated from {@code src/main/avro/OrderAvro.avsc} by the Avro Maven
 * plugin during the {@code generate-sources} phase. The {@code KafkaAvroSerializer} registers
 * the schema with the Schema Registry on first send.
 */
@Component
@Slf4j
public class AvroOrderProducer {

    private final KafkaTemplate<String, Object> avroKafkaTemplate;

    @Value("${app.kafka.topics.avro-orders}")
    private String topic;

    public AvroOrderProducer(@Qualifier("avroKafkaTemplate") KafkaTemplate<String, Object> avroKafkaTemplate) {
        this.avroKafkaTemplate = avroKafkaTemplate;
    }

    public void send(String orderId, String customerId, String product, int qty, double amount) {
        OrderAvro avro = OrderAvro.newBuilder()
                .setOrderId(orderId)
                .setCustomerId(customerId)
                .setProduct(product)
                .setQuantity(qty)
                .setAmount(amount)
                .setCreatedAt(Instant.now())
                .build();
        avroKafkaTemplate.send(topic, orderId, avro);
        log.info("Sent Avro order {}", orderId);
    }
}
