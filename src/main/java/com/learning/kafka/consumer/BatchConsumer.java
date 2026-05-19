package com.learning.kafka.consumer;

import com.learning.kafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Receives records in batches. Useful when downstream IO (DB insert, HTTP bulk endpoint)
 * is much cheaper per item when grouped. The listener container factory must have
 * {@code setBatchListener(true)} — see {@code batchKafkaListenerContainerFactory}.
 */
@Component
@Slf4j
public class BatchConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.batch}",
            groupId = "batch-consumer-group",
            containerFactory = "batchKafkaListenerContainerFactory"
    )
    public void onBatch(List<ConsumerRecord<String, OrderEvent>> batch) {
        log.info("[batch] received {} records", batch.size());
        for (ConsumerRecord<String, OrderEvent> rec : batch) {
            log.debug("  -> order={} partition={} offset={}",
                    rec.value().getOrderId(), rec.partition(), rec.offset());
        }
        // bulk-insert here in a real app
    }
}
