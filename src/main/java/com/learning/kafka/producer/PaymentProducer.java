package com.learning.kafka.producer;

import com.learning.kafka.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.payments}")
    private String paymentsTopic;

    public void sendPayment(String orderId, BigDecimal amount) {
        PaymentEvent event = PaymentEvent.builder()
                .paymentId(UUID.randomUUID().toString())
                .orderId(orderId)
                .amount(amount)
                .method("CARD")
                .paidAt(Instant.now())
                .build();
        kafkaTemplate.send(paymentsTopic, orderId, event);
        log.info("Sent payment for order={}", orderId);
    }
}
