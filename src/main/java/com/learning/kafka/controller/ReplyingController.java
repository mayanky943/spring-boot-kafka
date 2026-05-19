package com.learning.kafka.controller;

import com.learning.kafka.producer.ReplyingOrderProducer;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Exposes the {@link ReplyingOrderProducer} so the request-reply pattern can be tried over HTTP.
 */
@RestController
@RequestMapping("/api/reply")
@RequiredArgsConstructor
@Tag(name = "Request-Reply", description = "Synchronous RPC-style call over Kafka")
public class ReplyingController {

    private final ReplyingOrderProducer producer;

    @Operation(summary = "Send a question to Kafka and block until the consumer responds")
    @GetMapping
    public ResponseEntity<String> ask(@RequestParam(defaultValue = "ping") String message)
            throws ExecutionException, InterruptedException, TimeoutException {
        String reply = producer.sendAndReceive(message).get(10, TimeUnit.SECONDS);
        return ResponseEntity.ok(reply);
    }
}
