package com.learning.kafka;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;

/**
 * Entry point.
 *
 * <p>{@code @EnableKafka} activates the {@link org.springframework.kafka.annotation.KafkaListener}
 * infrastructure (Spring Boot would normally auto-configure it, but enabling explicitly is a
 * good habit when you also customise factories).
 *
 * <p>{@code @EnableKafkaStreams} starts the Kafka Streams machinery so the topology defined in
 * {@code OrderStreamProcessor} is built and run on startup.
 */
@SpringBootApplication
@EnableKafka
@EnableKafkaStreams
public class KafkaLearningApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaLearningApplication.class, args);
    }
}
