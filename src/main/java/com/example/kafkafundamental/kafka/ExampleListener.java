package com.example.kafkafundamental.kafka;

import com.example.kafkafundamental.model.ExampleMessage;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Vector;

@Service
public class ExampleListener {

    private final List<ExampleMessage> received = new Vector<>();

    @KafkaListener(topics = "${app.kafka.topic.example}", groupId = "${spring.kafka.consumer.group-id}")
    public void listen(ExampleMessage message) {
        // store received messages for testing/learning purposes
        received.add(message);
        System.out.println("Received message from Kafka: " + message);
    }

    public List<ExampleMessage> getReceived() {
        return received;
    }
}

