package com.learning.kafka.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * The core event payload moved across most JSON topics in this project.
 *
 * <p>Lombok generates getters/setters/builder. Jackson uses the no-arg constructor + setters,
 * so {@code @NoArgsConstructor} is required for {@code JsonDeserializer} to work.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String orderId;
    private String customerId;
    private String product;
    private int quantity;
    private BigDecimal amount;
    private Instant createdAt;
    private OrderStatus status;

    /** Used by tests / retry-DLT examples to force an exception inside the listener. */
    private boolean simulateFailure;

    @JsonCreator
    public static OrderEvent of(@JsonProperty("orderId") String orderId,
                                @JsonProperty("customerId") String customerId,
                                @JsonProperty("product") String product,
                                @JsonProperty("quantity") int quantity,
                                @JsonProperty("amount") BigDecimal amount) {
        return OrderEvent.builder()
                .orderId(orderId)
                .customerId(customerId)
                .product(product)
                .quantity(quantity)
                .amount(amount)
                .createdAt(Instant.now())
                .status(OrderStatus.CREATED)
                .build();
    }
}
