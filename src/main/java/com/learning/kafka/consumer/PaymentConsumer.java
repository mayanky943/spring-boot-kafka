package com.learning.kafka.consumer;

import com.learning.kafka.model.PaymentEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Manual-ack consumer.
 *
 * <p>The {@link Acknowledgment} parameter is only available when the listener container is in
 * a manual ack mode (we use {@code manualAckListenerContainerFactory}). Until {@code acknowledge()}
 * is called the offset is not committed — that means failures or restarts re-deliver the record,
 * which is what you want for "at-least-once with safety".
 */
@Component
@Slf4j
public class PaymentConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.payments}",
            groupId = "payment-consumer-group",
            containerFactory = "manualAckListenerContainerFactory",
            properties = {
                    "spring.json.value.default.type=com.learning.kafka.model.PaymentEvent"
            }
    )
    public void onPayment(PaymentEvent event, Acknowledgment ack) {
        try {
            log.info("[payment] order={} amount={} method={}",
                    event.getOrderId(), event.getAmount(), event.getMethod());
            // ... business processing ...
            ack.acknowledge();     // commit only after success
        } catch (Exception e) {
            log.error("Payment processing failed; offset not committed for redelivery", e);
            // Do not ack -> record is redelivered.
        }
    }
}
