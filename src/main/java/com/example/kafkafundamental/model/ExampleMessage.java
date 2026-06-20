package com.example.kafkafundamental.model;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Simple message payload for Kafka examples.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class ExampleMessage {
    private String id;
    private String payload;
    private Long timestamp;  // Use Long (wrapper) to allow null during JSON deserialization
}

