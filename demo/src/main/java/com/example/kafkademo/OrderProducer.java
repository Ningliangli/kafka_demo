package com.example.kafkademo;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

// OrderProducer.java
@Service
public class OrderProducer {
    private final KafkaTemplate<String, Order> kafkaTemplate; // <Order> now
    private final String topic;

    public OrderProducer(KafkaTemplate<String, Order> kafkaTemplate,
                         @Value("${app.topic}") String topic) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic = topic;
    }
    public void send(String key, Order payload) {
        kafkaTemplate.send(topic, key, payload);
    }
}
