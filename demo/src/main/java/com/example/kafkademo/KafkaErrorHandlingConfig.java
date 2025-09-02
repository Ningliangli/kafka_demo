package com.example.kafkademo;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.util.backoff.ExponentialBackOff;

@Configuration
public class KafkaErrorHandlingConfig {

    @Bean
    NewTopic ordersDlt() {
        return new NewTopic("demo.orders.DLT", 3, (short) 1);
    }

    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<Object, Object> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, ex) -> new org.apache.kafka.common.TopicPartition("demo.orders.DLT", record.partition()));
        var backoff = new ExponentialBackOff(500L, 2.0); // start 0.5s, double each retry
        backoff.setMaxElapsedTime(5_000L);
        return new DefaultErrorHandler(recoverer, backoff);
    }
}

