package com.learning.kafka.consumer;

import com.learning.kafka.avro.OrderAvro;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Consumer for Avro-serialised records. The listener container factory (avro) is
 * configured with {@code SPECIFIC_AVRO_READER=true} so the deserialiser hands us
 * the generated {@link OrderAvro} class directly.
 */
@Component
@Slf4j
public class AvroOrderConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.avro-orders}",
            groupId = "avro-orders-consumer",
            containerFactory = "avroKafkaListenerContainerFactory"
    )
    public void onAvroOrder(OrderAvro event) {
        log.info("[avro] received order={} customer={} product={} qty={} amount={}",
                event.getOrderId(), event.getCustomerId(),
                event.getProduct(), event.getQuantity(), event.getAmount());
    }
}
