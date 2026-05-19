package com.learning.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.learning.kafka.controller.OrderController;
import com.learning.kafka.repository.OrderRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;

import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Boots the whole application against an in-process {@code EmbeddedKafkaBroker}, calls the REST
 * endpoint, and asserts that the consumer side persists the order to H2.
 *
 * <p>Lists every topic the app needs so the embedded broker has them ready. The streams
 * topology is disabled via the test profile so it does not race against unrelated topics.
 */
@SpringBootTest
@AutoConfigureMockMvc
@ActiveProfiles("test")
@DirtiesContext
@EmbeddedKafka(
        partitions = 3,
        controlledShutdown = true,
        topics = {
                "orders-topic", "orders-topic.DLT",
                "payments-topic", "inventory-topic", "audit-topic",
                "retryable-topic", "retryable-topic-retry-0",
                "retryable-topic-retry-1", "retryable-topic-retry-2",
                "retryable-topic-retry-3", "retryable-topic-dlt",
                "batch-topic", "filtered-topic",
                "avro-orders-topic",
                "reply-request-topic", "reply-response-topic",
                "tx-orders-topic",
                "streams-input-topic", "streams-output-topic"
        },
        brokerProperties = {
                "auto.create.topics.enable=true",
                "transaction.state.log.replication.factor=1",
                "transaction.state.log.min.isr=1"
        }
)
class OrderFlowIntegrationTest {

    @Autowired private MockMvc mockMvc;
    @Autowired private OrderRepository orderRepository;
    @Autowired private ObjectMapper objectMapper;

    @BeforeEach
    void cleanDb() {
        orderRepository.deleteAll();
    }

    @Test
    void postingAnOrderProducesEventAndConsumerPersistsIt() throws Exception {
        var req = OrderController.CreateOrderRequest.builder()
                .customerId("CUST-42")
                .product("Mechanical Keyboard")
                .quantity(2)
                .amount(new BigDecimal("259.99"))
                .build();

        mockMvc.perform(post("/api/orders")
                        .contentType(MediaType.APPLICATION_JSON)
                        .content(objectMapper.writeValueAsString(req)))
                .andExpect(status().isAccepted());

        // The consumer runs asynchronously; wait until the row appears in H2.
        await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> {
            assertThat(orderRepository.findAll())
                    .as("Expected the OrderConsumer to persist exactly one row")
                    .hasSize(1)
                    .first()
                    .satisfies(o -> {
                        assertThat(o.getCustomerId()).isEqualTo("CUST-42");
                        assertThat(o.getProduct()).isEqualTo("Mechanical Keyboard");
                        assertThat(o.getQuantity()).isEqualTo(2);
                    });
        });
    }
}
