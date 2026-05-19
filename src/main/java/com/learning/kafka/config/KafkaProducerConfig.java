package com.learning.kafka.config;

import com.learning.kafka.partitioner.CustomPartitioner;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;
import java.util.Map;

/**
 * Producer configuration.
 *
 * <p>Spring Boot auto-creates one {@code KafkaTemplate<Object, Object>} from {@code spring.kafka.*}
 * properties, but the moment you need a typed template, a custom partitioner, or a transactional
 * producer alongside the default one, you must declare your own factories. We illustrate both:
 *
 * <ul>
 *     <li>{@link #orderProducerFactory()} — non-transactional, uses the custom partitioner.</li>
 *     <li>{@link #transactionalProducerFactory()} — has a transactional id; combined with the
 *         {@link KafkaTransactionManager} it gives exactly-once delivery.</li>
 * </ul>
 */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    // ------------------------------------------------------------------
    //  Default JSON producer with a custom partitioner
    // ------------------------------------------------------------------
    @Bean
    @Primary
    public ProducerFactory<String, Object> orderProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        // Use our partitioner so events for the same customer go to the same partition.
        props.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, CustomPartitioner.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    @Primary
    public KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }

    // ------------------------------------------------------------------
    //  Transactional producer
    //
    //  Setting a TRANSACTIONAL_ID enables Kafka transactions on this producer; the
    //  KafkaTransactionManager bean ties producer transactions to Spring's @Transactional.
    // ------------------------------------------------------------------
    @Bean
    public ProducerFactory<String, Object> transactionalProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        DefaultKafkaProducerFactory<String, Object> factory = new DefaultKafkaProducerFactory<>(props);
        factory.setTransactionIdPrefix("tx-order-");   // mandatory for transactions
        return factory;
    }

    @Bean
    public KafkaTemplate<String, Object> transactionalKafkaTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("transactionalProducerFactory")
            ProducerFactory<String, Object> pf) {
        return new KafkaTemplate<>(pf);
    }

    @Bean
    public KafkaTransactionManager<String, Object> kafkaTransactionManager(
            @org.springframework.beans.factory.annotation.Qualifier("transactionalProducerFactory")
            ProducerFactory<String, Object> pf) {
        return new KafkaTransactionManager<>(pf);
    }
}
