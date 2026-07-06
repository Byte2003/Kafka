package com.example.kafkafundamental.web;

import com.example.kafkafundamental.messaging.MessageService;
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

    private final MessageService messageService;

    public ExampleController(MessageService messageService) {
        this.messageService = messageService;
    }

    @PostMapping
    public ResponseEntity<Void> sendMessage(@RequestBody ExampleMessage message) {
        if (message.getId() == null || message.getId().isBlank()) {
            message.setId(UUID.randomUUID().toString());
        }
        if (message.getTimestamp() == null) {
            message.setTimestamp(Instant.now().toEpochMilli());
        }
        messageService.send(message);
        return ResponseEntity.accepted().build();
    }

    @GetMapping("/received")
    public ResponseEntity<List<ExampleMessage>> getReceivedMessages() {
        return ResponseEntity.ok(messageService.getReceived());
    }
}

