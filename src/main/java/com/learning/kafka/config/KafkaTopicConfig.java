package com.learning.kafka.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

/**
 * Declarative topic creation.
 *
 * <p>Spring Kafka's {@code KafkaAdmin} (auto-configured) scans the application context for
 * {@link NewTopic} beans on startup and creates any missing topics — also reconciles partition
 * counts upward (you cannot reduce partitions in Kafka). Using {@link TopicBuilder} makes the
 * intent obvious: name, partitions, replicas, and optional config overrides (retention etc.).
 */
@Configuration
public class KafkaTopicConfig {

    /** Main order topic — 3 partitions so we can demonstrate parallel consumption. */
    @Bean
    public NewTopic ordersTopic(@Value("${app.kafka.topics.orders}") String name) {
        return TopicBuilder.name(name)
                .partitions(3)
                .replicas(1)                       // single broker in docker-compose
                .config("retention.ms", "604800000") // 7 days
                .build();
    }

    /** Dead-letter topic for failed orders. Same partitioning so keys stay co-located. */
    @Bean
    public NewTopic ordersDltTopic(@Value("${app.kafka.topics.orders-dlt}") String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic paymentsTopic(@Value("${app.kafka.topics.payments}") String name) {
        return TopicBuilder.name(name).partitions(3).replicas(1).build();
    }

    @Bean
    public NewTopic inventoryTopic(@Value("${app.kafka.topics.inventory}") String name) {
        return TopicBuilder.name(name).partitions(2).replicas(1).build();
    }

    @Bean
    public NewTopic auditTopic(@Value("${app.kafka.topics.audit}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic retryableTopic(@Value("${app.kafka.topics.retryable}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic batchTopic(@Value("${app.kafka.topics.batch}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic filteredTopic(@Value("${app.kafka.topics.filtered}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic avroOrdersTopic(@Value("${app.kafka.topics.avro-orders}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic replyRequestTopic(@Value("${app.kafka.topics.reply-request}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic replyResponseTopic(@Value("${app.kafka.topics.reply-response}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic txOrdersTopic(@Value("${app.kafka.topics.tx-orders}") String name) {
        return TopicBuilder.name(name).partitions(1).replicas(1).build();
    }

    @Bean
    public NewTopic streamsInputTopic(@Value("${app.kafka.topics.streams-input}") String name) {
        return TopicBuilder.name(name).partitions(2).replicas(1).build();
    }

    @Bean
    public NewTopic streamsOutputTopic(@Value("${app.kafka.topics.streams-output}") String name) {
        return TopicBuilder.name(name).partitions(2).replicas(1).build();
    }
}
