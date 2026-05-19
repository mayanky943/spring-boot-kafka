package com.learning.kafka.config;

import jakarta.persistence.EntityManagerFactory;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Spring Boot normally auto-creates a {@link JpaTransactionManager} when one isn't already
 * present. Because we declare a {@code KafkaTransactionManager} for transactional producers,
 * that auto-config skips itself — leaving Spring Data JPA without a {@code transactionManager}.
 *
 * <p>Declaring the JPA transaction manager explicitly (and marking it {@code @Primary}) restores
 * default {@code @Transactional} behaviour for our repository code while still letting the
 * Kafka one be referenced by qualifier.
 */
@Configuration
public class TransactionManagerConfig {

    @Bean
    @Primary
    public PlatformTransactionManager transactionManager(EntityManagerFactory emf) {
        return new JpaTransactionManager(emf);
    }
}
