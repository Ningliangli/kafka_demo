package com.example.kafkademo;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderConsumer {
    @KafkaListener(topics = "${app.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void onMessage(ConsumerRecord<String, Order> record) {
        System.out.printf("✅ Consumed: partition=%d offset=%d key=%s order=%s%n",
                record.partition(), record.offset(), record.key(), record.value());
    }
}