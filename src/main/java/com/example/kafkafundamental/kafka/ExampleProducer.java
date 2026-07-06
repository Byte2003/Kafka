package com.example.kafkafundamental.kafka;

import com.example.kafkafundamental.model.ExampleMessage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;

/**
 * Simple producer wrapper that sends ExampleMessage to a topic.
 */
@Service
@ConditionalOnProperty(name = "messaging.provider", havingValue = "kafka", matchIfMissing = true)
public class ExampleProducer {

    private final KafkaTemplate<String, ExampleMessage> kafkaTemplate;

    @Value("${app.kafka.topic.example:example-topic}")
    private String topic;

    public ExampleProducer(KafkaTemplate<String, ExampleMessage> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void send(ExampleMessage message) {
        kafkaTemplate.send(topic, message.getId(), message);
    }
}

