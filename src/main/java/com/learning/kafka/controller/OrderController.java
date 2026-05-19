package com.learning.kafka.controller;

import com.learning.kafka.model.OrderEntity;
import com.learning.kafka.model.OrderEvent;
import com.learning.kafka.producer.OrderProducer;
import com.learning.kafka.producer.PaymentProducer;
import com.learning.kafka.producer.TransactionalOrderProducer;
import com.learning.kafka.producer.AvroOrderProducer;
import com.learning.kafka.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Positive;
import lombok.Builder;
import lombok.Data;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.math.BigDecimal;
import java.util.List;
import java.util.UUID;

/**
 * REST entry point for the learning project.
 *
 * <p>Every endpoint demonstrates a different way to send to Kafka. Hit them via Swagger UI at
 * {@code http://localhost:8090/swagger-ui.html}.
 */
@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Tag(name = "Orders", description = "Endpoints that demonstrate different producer patterns")
public class OrderController {

    private final OrderProducer orderProducer;
    private final PaymentProducer paymentProducer;
    private final TransactionalOrderProducer txProducer;
    private final AvroOrderProducer avroProducer;
    private final OrderService orderService;

    @Operation(summary = "Create an order — async producer send (default JSON)")
    @PostMapping
    public ResponseEntity<OrderEvent> createOrder(@Valid @RequestBody CreateOrderRequest req) {
        OrderEvent event = OrderEvent.of(
                UUID.randomUUID().toString(),
                req.getCustomerId(),
                req.getProduct(),
                req.getQuantity(),
                req.getAmount());
        orderProducer.sendAsync(event);
        return ResponseEntity.accepted().body(event);
    }

    @Operation(summary = "Create an order — synchronous producer send (blocks until ack)")
    @PostMapping("/sync")
    public ResponseEntity<OrderEvent> createOrderSync(@Valid @RequestBody CreateOrderRequest req) {
        OrderEvent event = OrderEvent.of(
                UUID.randomUUID().toString(),
                req.getCustomerId(),
                req.getProduct(),
                req.getQuantity(),
                req.getAmount());
        orderProducer.sendSync(event);
        return ResponseEntity.ok(event);
    }

    @Operation(summary = "Create an order that throws on the consumer side — used to demo retry + DLT")
    @PostMapping("/failing")
    public ResponseEntity<OrderEvent> createFailingOrder(@Valid @RequestBody CreateOrderRequest req) {
        OrderEvent event = OrderEvent.of(
                UUID.randomUUID().toString(),
                req.getCustomerId(),
                req.getProduct(),
                req.getQuantity(),
                req.getAmount());
        event.setSimulateFailure(true);
        orderProducer.sendToRetryable(event);
        return ResponseEntity.accepted().body(event);
    }

    @Operation(summary = "Create a payment event")
    @PostMapping("/payment")
    public ResponseEntity<String> createPayment(@RequestParam String orderId,
                                                @RequestParam BigDecimal amount) {
        paymentProducer.sendPayment(orderId, amount);
        return ResponseEntity.ok("Payment event sent for order " + orderId);
    }

    @Operation(summary = "Send to the transactional topic. Producer + consumer use exactly-once.")
    @PostMapping("/tx")
    public ResponseEntity<OrderEvent> createTransactional(@Valid @RequestBody CreateOrderRequest req) {
        OrderEvent event = OrderEvent.of(
                UUID.randomUUID().toString(),
                req.getCustomerId(),
                req.getProduct(),
                req.getQuantity(),
                req.getAmount());
        txProducer.sendInTransaction(event);
        return ResponseEntity.ok(event);
    }

    @Operation(summary = "Send an Avro-serialised order (uses Schema Registry)")
    @PostMapping("/avro")
    public ResponseEntity<String> createAvro(@Valid @RequestBody CreateOrderRequest req) {
        String id = UUID.randomUUID().toString();
        avroProducer.send(id, req.getCustomerId(), req.getProduct(), req.getQuantity(), req.getAmount().doubleValue());
        return ResponseEntity.ok("Avro order sent: " + id);
    }

    @Operation(summary = "Send to Kafka Streams input topic — feeds the spend-per-customer aggregation")
    @PostMapping("/streams")
    public ResponseEntity<OrderEvent> sendToStreams(@Valid @RequestBody CreateOrderRequest req) {
        OrderEvent event = OrderEvent.of(
                UUID.randomUUID().toString(),
                req.getCustomerId(),
                req.getProduct(),
                req.getQuantity(),
                req.getAmount());
        orderProducer.sendToStreamsInput(event);
        return ResponseEntity.accepted().body(event);
    }

    @Operation(summary = "List persisted orders (saved by the consumer side)")
    @GetMapping
    public List<OrderEntity> list() {
        return orderService.findAll();
    }

    @Operation(summary = "Fetch a persisted order by id")
    @GetMapping("/{id}")
    public ResponseEntity<OrderEntity> get(@PathVariable String id) {
        return orderService.findById(id)
                .map(ResponseEntity::ok)
                .orElseGet(() -> ResponseEntity.notFound().build());
    }

    @Data
    @Builder
    public static class CreateOrderRequest {
        @NotBlank private String customerId;
        @NotBlank private String product;
        @Positive private int quantity;
        @Positive private BigDecimal amount;
    }
}
