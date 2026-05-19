package com.learning.kafka.config;

import com.learning.kafka.model.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;
import org.apache.kafka.common.TopicPartition;

import java.util.HashMap;
import java.util.Map;

/**
 * Consumer configuration.
 *
 * <p>We declare:
 * <ul>
 *   <li>A default JSON {@code OrderEvent} listener container factory.</li>
 *   <li>A "batch" listener container factory (batch=true on {@code containerProperties}).</li>
 *   <li>A "manual" listener container factory using {@code MANUAL_IMMEDIATE} ack mode.</li>
 *   <li>A {@link DefaultErrorHandler} that retries 3× with 1s backoff then routes to a DLT.</li>
 * </ul>
 *
 * <p>Reactive consumers can pick a factory with {@code containerFactory="..."} on {@code @KafkaListener}.
 */
@Configuration
public class KafkaConsumerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    private Map<String, Object> baseProps(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        props.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);
        props.put(JsonDeserializer.TRUSTED_PACKAGES, "com.learning.kafka.model,java.util,java.lang");
        props.put(JsonDeserializer.VALUE_DEFAULT_TYPE, OrderEvent.class.getName());
        props.put(JsonDeserializer.USE_TYPE_INFO_HEADERS, false); // ignore __TypeId__ from producer
        // For the transactional consumer demo, only read committed records.
        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        return props;
    }

    @Bean
    @Primary
    public ConsumerFactory<String, OrderEvent> orderConsumerFactory() {
        return new DefaultKafkaConsumerFactory<>(baseProps("order-consumer"));
    }

    @Bean
    @Primary
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent>
            kafkaListenerContainerFactory(ConsumerFactory<String, OrderEvent> cf,
                                          KafkaTemplate<String, Object> kafkaTemplate,
                                          @Value("${app.kafka.topics.orders-dlt}") String dlt) {

        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setConcurrency(3);

        // ----- Error handler with retry + DLT -----
        // After 3 failed attempts (1s backoff) the record is published to <topic>.DLT via
        // DeadLetterPublishingRecoverer. The recoverer adds standard headers like
        // kafka_dlt-exception-message that DLT consumers can read.
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate, (rec, ex) -> new TopicPartition(dlt, rec.partition()));

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
        factory.setCommonErrorHandler(errorHandler);

        return factory;
    }

    /** Batch-mode listener container factory — caller sees {@code List<ConsumerRecord<..>>}. */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> batchKafkaListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> cf) {
        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setBatchListener(true);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.BATCH);
        return factory;
    }

    /** Filtered listener: drops records where quantity == 0. */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> filteredKafkaListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> cf) {
        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setRecordFilterStrategy(record -> record.value() == null || record.value().getQuantity() == 0);
        factory.setAckDiscarded(true);  // ack filtered records so the consumer advances past them
        return factory;
    }

    /** Manual-ack listener container — caller invokes {@code Acknowledgment#acknowledge()}. */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> manualAckListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> cf) {
        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        return factory;
    }
}
