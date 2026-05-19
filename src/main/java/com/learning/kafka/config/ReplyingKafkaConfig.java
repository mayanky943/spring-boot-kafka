package com.learning.kafka.config;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConcurrentMessageListenerContainer;
import org.springframework.kafka.requestreply.ReplyingKafkaTemplate;

import java.util.HashMap;
import java.util.Map;

/**
 * Configures the {@link ReplyingKafkaTemplate} for request-reply over Kafka.
 *
 * <p>The template needs three pieces:
 * <ol>
 *   <li>A producer (sends to the request topic).</li>
 *   <li>A listener container subscribed to the reply topic (collects responses).</li>
 *   <li>A correlation header — Spring Kafka adds one automatically.</li>
 * </ol>
 * The server side ({@code RequestReplyConsumer}) returns a value via {@code @SendTo}, which
 * Spring Kafka routes back to the reply topic, preserving the correlation id.
 */
@Configuration
public class ReplyingKafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${app.kafka.topics.reply-response}")
    private String replyTopic;

    @Bean
    public ProducerFactory<String, String> replyProducerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, String> replyTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("replyProducerFactory")
            ProducerFactory<String, String> pf) {
        return new KafkaTemplate<>(pf);
    }

    @Bean
    public ConsumerFactory<String, String> replyConsumerFactory() {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "reply-consumer-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        return new DefaultKafkaConsumerFactory<>(props);
    }

    /** A container factory specifically for the request-reply server-side listener. */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, String> replyListenerContainerFactory(
            @org.springframework.beans.factory.annotation.Qualifier("replyConsumerFactory")
            ConsumerFactory<String, String> cf,
            @org.springframework.beans.factory.annotation.Qualifier("replyTemplate")
            KafkaTemplate<String, String> replyTemplate) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        factory.setReplyTemplate(replyTemplate);
        return factory;
    }

    /** Reply-side listener container the ReplyingKafkaTemplate subscribes to. */
    @Bean
    public ConcurrentMessageListenerContainer<String, String> replyContainer(
            @org.springframework.beans.factory.annotation.Qualifier("replyConsumerFactory")
            ConsumerFactory<String, String> cf) {
        ConcurrentKafkaListenerContainerFactory<String, String> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(cf);
        ConcurrentMessageListenerContainer<String, String> container = factory.createContainer(replyTopic);
        container.getContainerProperties().setGroupId("reply-listener-" + java.util.UUID.randomUUID());
        container.setAutoStartup(false);   // started by ReplyingKafkaTemplate's lifecycle
        return container;
    }

    @Bean
    public ReplyingKafkaTemplate<String, String, String> replyingKafkaTemplate(
            @org.springframework.beans.factory.annotation.Qualifier("replyProducerFactory")
            ProducerFactory<String, String> pf,
            ConcurrentMessageListenerContainer<String, String> replyContainer) {
        return new ReplyingKafkaTemplate<>(pf, replyContainer);
    }
}
