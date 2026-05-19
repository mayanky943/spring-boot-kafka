package com.learning.kafka.service;

import com.learning.kafka.model.OrderEntity;
import com.learning.kafka.model.OrderEvent;
import com.learning.kafka.model.OrderStatus;
import com.learning.kafka.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;

/** Application service mediating between REST controllers and the database. */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository repository;

    @Transactional
    public OrderEntity upsertFromEvent(OrderEvent event) {
        OrderEntity entity = OrderEntity.builder()
                .orderId(event.getOrderId())
                .customerId(event.getCustomerId())
                .product(event.getProduct())
                .quantity(event.getQuantity())
                .amount(event.getAmount())
                .status(event.getStatus() == null ? OrderStatus.CREATED : event.getStatus())
                .createdAt(event.getCreatedAt())
                .build();
        OrderEntity saved = repository.save(entity);
        log.info("Order persisted: {}", saved.getOrderId());
        return saved;
    }

    public Optional<OrderEntity> findById(String orderId) {
        return repository.findById(orderId);
    }

    public List<OrderEntity> findAll() {
        return repository.findAll();
    }
}
