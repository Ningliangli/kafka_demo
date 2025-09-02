package com.example.kafkademo;

import java.util.Map;
import java.util.UUID;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

// OrderController.java
@RestController
@RequestMapping("/orders")
public class OrderController {
    private final OrderProducer producer;
    public OrderController(OrderProducer producer) { this.producer = producer; }

    @PostMapping
    public ResponseEntity<?> create(@RequestBody Order order) {
        producer.send(order.orderId(), order);
        return ResponseEntity.accepted().body(Map.of("status", "queued", "key", order.orderId()));
    }
}

