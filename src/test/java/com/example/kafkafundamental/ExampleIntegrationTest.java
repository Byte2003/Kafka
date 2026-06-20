package com.example.kafkafundamental;

import com.example.kafkafundamental.kafka.ExampleListener;
import com.example.kafkafundamental.kafka.ExampleProducer;
import com.example.kafkafundamental.model.ExampleMessage;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.util.concurrent.TimeUnit;

@SpringBootTest(properties = "spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration,org.springframework.boot.autoconfigure.orm.jpa.HibernateJpaAutoConfiguration")
@EmbeddedKafka(partitions = 1, topics = {"example-topic"})
public class ExampleIntegrationTest {

    @Autowired
    private ExampleProducer producer;

    @Autowired
    private ExampleListener listener;

    // Configure Spring Kafka to use the embedded broker
    @DynamicPropertySource
    static void registerKafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", () -> System.getProperty("spring.embedded.kafka.brokers", "localhost:9092"));
    }

    @Test
    public void whenSendMessage_thenListenerReceivesIt() throws Exception {
        ExampleMessage msg = new ExampleMessage("1", "hello world", System.currentTimeMillis());
        producer.send(msg);

        // wait up to 5 seconds for the listener to pick up the message
        boolean received = false;
        for (int i = 0; i < 10; i++) {
            if (!listener.getReceived().isEmpty()) {
                received = true;
                break;
            }
            TimeUnit.MILLISECONDS.sleep(500);
        }

        Assertions.assertTrue(received, "Listener should have received the message");
        Assertions.assertEquals(1, listener.getReceived().size());
        Assertions.assertEquals("hello world", listener.getReceived().get(0).getPayload());
    }
}

