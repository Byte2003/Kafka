package com.example.kafkafundamental.web;

import com.example.kafkafundamental.kafka.ExampleListener;
import com.example.kafkafundamental.kafka.ExampleProducer;
import com.example.kafkafundamental.model.ExampleMessage;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/messages")
public class ExampleController {

    private final ExampleProducer producer;
    private final ExampleListener listener;

    public ExampleController(ExampleProducer producer, ExampleListener listener) {
        this.producer = producer;
        this.listener = listener;
    }

    @PostMapping
    public ResponseEntity<Void> sendMessage(@RequestBody ExampleMessage message) {
        if (message.getId() == null || message.getId().isBlank()) {
            message.setId(UUID.randomUUID().toString());
        }
        if (message.getTimestamp() == null) {
            message.setTimestamp(Instant.now().toEpochMilli());
        }
        producer.send(message);
        return ResponseEntity.accepted().build();
    }

    @GetMapping("/received")
    public ResponseEntity<List<ExampleMessage>> getReceivedMessages() {
        return ResponseEntity.ok(listener.getReceived());
    }
}

