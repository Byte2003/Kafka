# KafkaFundamental — Learn Apache Kafka with Spring Boot

A hands-on Spring Boot sample project designed to teach the fundamentals of Apache Kafka, including message production, consumption, and integration with Spring for Apache Kafka.

## Overview

This project demonstrates:
- **Message Producer**: Sending messages to a Kafka topic via an HTTP endpoint
- **Message Consumer**: Listening for messages from a Kafka topic
- **REST API**: HTTP endpoints to send and retrieve messages
- **In-Memory Storage**: Collecting consumed messages for inspection
- **Docker Integration**: Running the complete stack (Zookeeper, Kafka, Spring Boot app) in containers

## Project Structure

### Key Source Files

| File | Purpose |------|
| `src/main/java/com/example/kafkafundamental/model/ExampleMessage.java` | Message data model (POJO) with id, payload, and timestamp |
| `src/main/java/com/example/kafkafundamental/kafka/ExampleProducer.java` | Sends messages to Kafka topic using `KafkaTemplate` |
| `src/main/java/com/example/kafkafundamental/kafka/ExampleListener.java` | Consumes messages from Kafka using `@KafkaListener` annotation |
| `src/main/java/com/example/kafkafundamental/web/ExampleController.java` | REST controller with POST/GET endpoints for message operations |
| `src/main/resources/application.properties` | Kafka configuration (broker address, topic name, consumer group, etc.) |
| `docker-compose.yml` | Docker Compose configuration for Zookeeper, Kafka, and Spring Boot app |
| `Dockerfile` | Multi-stage Docker image for containerized Spring Boot application |
|------|---

### Configuration Files

- **`application.properties`**: Spring Boot and Kafka settings
- **`docker-compose.yml`**: Services definition (Zookeeper, Kafka, Spring Boot app)
- **`pom.xml`**: Maven dependencies (Spring Boot, Spring Kafka, etc.)

## Prerequisites

### System Requirements
- **Java 21** or higher (project configured for Java 21)
- **Maven 3.6+** (or use the included `mvnw` wrapper script)
- **Docker 20.10+** and **Docker Compose 2.0+** (for containerized setup)
- **macOS** (tested on macOS; Linux and Windows with WSL2 also supported)

### Verify Prerequisites

```bash
# Check Java version (should be 21+)
java -version

# Check Maven version (should be 3.6+)
./mvnw -v

# Check Docker and Docker Compose
docker --version
docker compose version
```

---

## Quick Start: Running Everything in Docker (Recommended)

The easiest way to get started is to run Zookeeper, Kafka, and the Spring Boot application all together using Docker Compose.

### Switching messaging provider (Kafka <-> RabbitMQ)

This project can run against either Apache Kafka (default) or RabbitMQ. You can switch providers by setting the `messaging.provider` property in `src/main/resources/application.properties` or by passing an environment variable to the container:

- Default (Kafka): `messaging.provider=kafka`
- RabbitMQ: `messaging.provider=rabbit`

When `messaging.provider=rabbit` the app will use RabbitMQ queue `app.rabbit.queue` (default `example-queue`). Make sure a RabbitMQ broker is available and update your Docker Compose or environment variables accordingly.

### RabbitMQ Management UI (message tracking)

When running RabbitMQ (the `rabbitmq:3-management` image) the Management UI is available at:

```
http://localhost:15672
```

Login with the default credentials (if you kept them in `docker-compose.yml`):

- user: `guest`
- password: `guest`

How to inspect messages:

1. Open the Management UI and click the "Queues" tab.
2. Select the queue `example-queue` (or the queue name you configured via `app.rabbit.queue`).
3. Use the "Get messages" section to fetch messages from the queue (you can preview and requeue or delete).
4. You can also view message rates, consumers, and purge the queue from this UI.

Tip: the Management UI is a convenient way to track/poke messages while developing. For automated monitoring, consider integrating Prometheus exporters or using RabbitMQ's HTTP API.

### Step 1: Build the Application JAR

```bash
cd /Users/byte/Java_learning/KafkaFundamental

# Clean previous builds and build the JAR
./mvnw clean -DskipTests package
```

This creates `/target/KafkaFundamental-0.0.1-SNAPSHOT.jar` which Docker will copy into the container.

### Step 2: Start All Services

```bash
# Start Zookeeper, Kafka, and the Spring Boot app
docker compose up -d
```

### Step 3: Verify Services Are Running

```bash
# Check the status of all containers
docker compose ps

# Expected output shows all containers in "Up" state
# CONTAINER ID   IMAGE                                    STATUS
# <id>           confluentinc/cp-zookeeper:7.4.0         Up
# <id>           confluentinc/cp-kafka:7.4.0             Up
# <id>           provectuslabs/kafka-ui:latest           Up
# <id>           kafkafundamental-app:latest             Up
```

### Step 3b: Access Kafka UI Dashboard (Optional)

```bash
# Open Kafka UI in your browser
# http://localhost:8089
```

You can now see:
- All Kafka topics and their messages
- Consumer groups and their offsets
- Partition replication status
- Real-time message monitoring

### Step 4: Send and Receive Test Messages

```bash
# Send a test message (returns HTTP 202 Accepted)
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"payload":"Hello from Kafka!"}'

# Retrieve messages received by the listener
curl http://localhost:8080/api/messages/received | jq .

# Expected: Array with received message containing id, payload, and timestamp
# [
#   {
#     "id": "<uuid>",
#     "payload": "Hello from Kafka!",
#     "timestamp": 1781969156929
#   }
# ]
```

### Step 5: Stop All Services

```bash
docker compose down
```

---

## Running Locally with Kafka in Docker

If you prefer to run the Spring Boot app directly on your machine (not in a container), but keep Kafka in Docker:

### Step 1: Start Kafka and Zookeeper Only

```bash
# Start only Kafka and Zookeeper (not the app service)
docker compose up -d zookeeper kafka

# Wait 5-10 seconds for Kafka to fully initialize
sleep 10

# Verify Kafka is running
docker compose logs kafka | tail -20
```

### Step 2: Build and Run the Spring Boot App Locally

```bash
# Build the application
./mvnw clean -DskipTests package

# Run the app with Spring Boot Maven plugin
./mvnw spring-boot:run
```

The app will start on `http://localhost:8080`.

### Step 3: Test the Application

```bash
# Send a message
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"id":"msg-001","payload":"Test message from localhost"}'

# Retrieve received messages
curl http://localhost:8080/api/messages/received | jq .

# View application logs
# Check the terminal running the Spring Boot app for listener messages
```

### Step 4: Stop Services

```bash
# Stop only Kafka and Zookeeper
docker compose stop zookeeper kafka

# Or stop everything
docker compose down
```

---

## Kafka Configuration

### Configuration Location

The Kafka configuration is defined in two places:

#### 1. **Docker Compose Configuration** (`docker-compose.yml`)

Defines the Kafka broker behavior when running in Docker:

```yaml
kafka:
  image: confluentinc/cp-kafka:7.4.0
  environment:
    KAFKA_BROKER_ID: 1                              # Unique broker identifier
    KAFKA_ZOOKEEPER_CONNECT: 'zookeeper:2181'       # Zookeeper connection
    KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092       # Bind address (all interfaces)
    KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092  # Docker internal address
    KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1       # Offset storage replication
  ports:
    - "9092:9092"                                   # Expose to host machine
  depends_on:
    - zookeeper
```

#### 2. **Application Configuration** (`application.properties`)

Defines how the Spring Boot app connects to Kafka:

```properties
# Kafka broker address
spring.kafka.bootstrap-servers=localhost:9092

# Topic configuration
kafka.topic=example-topic

# Producer configuration
spring.kafka.producer.value-serializer=org.springframework.kafka.support.serializer.JsonSerializer

# Consumer configuration
spring.kafka.consumer.group-id=example-group
spring.kafka.consumer.value-deserializer=org.springframework.kafka.support.serializer.JsonDeserializer
spring.kafka.consumer.properties.spring.json.trusted.packages=com.example.kafkafundamental.model
```

**Important**: When running the app in Docker, the environment variable `SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:9092` overrides this setting in the compose file.

### Key Configuration Parameters

| Parameter | Default | Purpose |
|-----------|---------|---------|
| `KAFKA_BROKER_ID` | 1 | Unique identifier for the Kafka broker |
| `KAFKA_ZOOKEEPER_CONNECT` | zookeeper:2181 | Address of Zookeeper coordination service |
| `KAFKA_LISTENERS` | PLAINTEXT://0.0.0.0:9092 | Address the broker listens on (all interfaces) |
| `KAFKA_ADVERTISED_LISTENERS` | PLAINTEXT://kafka:9092 | Address clients use to connect (Docker hostname or localhost) |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | 1 | How many broker replicas store consumer offsets |
| `kafka.topic` | example-topic | Topic name for messages |
| `spring.kafka.consumer.group-id` | example-group | Consumer group identifier |

### Changing Configuration

To modify Kafka settings:

1. **For Docker setup**: Edit `docker-compose.yml` and rebuild:
   ```bash
   docker compose down
   docker compose up -d
   ```

2. **For local setup**: Edit `application.properties` and restart the app:
   ```bash
   # Stop current running instance (Ctrl+C)
   ./mvnw spring-boot:run
   ```

---

## Kafka UI - Visual Monitoring Dashboard

**Kafka UI** is a modern web interface for monitoring and managing your Kafka cluster. It's automatically included in the Docker Compose setup and runs on port **8089**.

### Accessing Kafka UI

```bash
# After running "docker compose up -d", access the dashboard
# http://localhost:8089
```

### Features Available

- **Topics**: View all topics, partitions, replication factor, and message count
- **Messages**: Browse messages in each topic with JSON/string formatting
- **Consumer Groups**: Monitor consumer group status, lag, and offsets
- **Cluster Info**: View broker configuration and cluster health
- **Topic Management**: Create new topics (in web UI)

### Using Kafka UI - Quick Guide

#### **1. View All Topics**

1. Navigate to http://localhost:8089
2. Click "Topics" in the left sidebar
3. You'll see `example-topic` listed with:
   - Partition count: 1
   - Replication factor: 1
   - Total messages

#### **2. Browse Messages in a Topic**

1. Click on `example-topic`
2. Click the "Messages" tab
3. View all messages in JSON format
4. Use the offset selector to jump to specific positions
5. Messages show:
   - `id`: UUID of the message
   - `payload`: Message content
   - `timestamp`: When the message was created

#### **3. Monitor Consumer Groups**

1. Click "Consumer Groups" in the left sidebar
2. Select `example-group` to see:
   - Members: 1 (the listener)
   - Current offset position
   - Lag (messages pending consumption)
   - Member assignments per partition

#### **4. Watch Messages in Real-Time**

1. Open two browser windows
2. Window 1: Kafka UI at http://localhost:8089/topics/example-topic/messages
3. Window 2: Send a test message:
   ```bash
   curl -X POST http://localhost:8080/api/messages \
     -H "Content-Type: application/json" \
     -d '{"payload":"Real-time test"}'
   ```
4. New message appears in Window 1 instantly!

### Example Workflow

```bash
# Terminal 1: Start all services
docker compose up -d

# Browser: Open Kafka UI
# http://localhost:8089

# Terminal 2: Send messages
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"payload":"First message"}'

curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"payload":"Second message"}'

# Browser: Refresh or watch live in Kafka UI
# You'll see both messages appear in the topic!
```

### Troubleshooting Kafka UI

#### **Problem: Kafka UI shows no topics**

```bash
# 1. Verify Kafka is running
docker compose ps | grep kafka

# 2. Check Kafka UI logs
docker compose logs kafka-ui

# 3. Verify bootstrap server configuration
docker compose exec kafka-ui env | grep KAFKA_CLUSTERS
```

#### **Problem: Kafka UI port 8089 already in use**

Edit `docker-compose.yml` and change the port:

```yaml
kafka-ui:
  ...
  ports:
    - "9001:8080"  # Change 8089 to any available port
```

Then restart:

```bash
docker compose down
docker compose up -d
```

Access at http://localhost:9001

---

## Testing the Application

### Option 1: Send Simple Messages (Auto-Generated ID and Timestamp)

```bash
# Minimal JSON payload - ID and timestamp are auto-generated
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{"payload":"Simple message"}'
```

### Option 2: Send Complete Messages (All Fields)

```bash
# Complete message with all fields
curl -X POST http://localhost:8080/api/messages \
  -H "Content-Type: application/json" \
  -d '{
    "id":"custom-msg-001",
    "payload":"Complete message",
    "timestamp":1781969156929
  }'
```

### Option 3: Bulk Test Multiple Messages

```bash
# Send 5 test messages
for i in {1..5}; do
  curl -X POST http://localhost:8080/api/messages \
    -H "Content-Type: application/json" \
    -d "{\"payload\":\"Bulk message $i\"}"
  
  sleep 0.5  # Small delay between requests
done

# Retrieve all messages
curl http://localhost:8080/api/messages/received | jq .
```

### Option 4: Using HTTP Testing Tool

The project includes an HTTP testing file:

```bash
# Open and run requests from testing.http
cat src/main/java/com/example/kafkafundamental/kafka/testing.http
```

### Verify Messages Are Consumed

```bash
# GET endpoint returns array of messages received by the listener
curl http://localhost:8080/api/messages/received | jq '.'

# Use jq to pretty-print and count messages
curl http://localhost:8080/api/messages/received | jq 'length'

# Filter messages by payload
curl http://localhost:8080/api/messages/received | jq '.[] | select(.payload | contains("test"))'
```

---

## Running Unit and Integration Tests

### Run All Tests

```bash
./mvnw test
```

### Run Specific Test Class

```bash
# Run a specific test
./mvnw test -Dtest=KafkaFundamentalApplicationTests

# Run integration tests only
./mvnw test -Dtest=ExampleIntegrationTest
```

### Test Output

Tests use **Embedded Kafka** which starts an in-memory Kafka broker for testing:

- No need for external Kafka running during tests
- Tests run in isolation
- Automatic cleanup after each test

### Important Test Notes

- Integration tests may take longer due to Embedded Kafka initialization
- Tests configure their own topics and consumer groups
- The in-memory Kafka is independent from the Docker Kafka instance

---

## Monitoring and Debugging

### Check Service Status

```bash
# Show all running containers
docker compose ps

# Show services status with detailed info
docker compose ps -a
```

### View Logs

```bash
# View all logs
docker compose logs -f

# View specific service logs (last 50 lines, follow new logs)
docker compose logs -f --tail=50 kafka
docker compose logs -f --tail=50 app

# View logs for a specific time period
docker compose logs --since 5m kafka
```

### Check Kafka Connectivity

```bash
# Verify Kafka is accepting connections
# From inside the kafka container
docker exec kafkafundamental-kafka-1 \
  kafka-broker-api-versions.sh --bootstrap-server localhost:9092

# List all topics in the broker
docker exec kafkafundamental-kafka-1 \
  kafka-topics.sh --bootstrap-server localhost:9092 --list

# Describe a specific topic
docker exec kafkafundamental-kafka-1 \
  kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic example-topic
```

### Check Consumer Group Status

```bash
# List all consumer groups
docker exec kafkafundamental-kafka-1 \
  kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Describe a consumer group (committed offsets, lag, etc.)
docker exec kafkafundamental-kafka-1 \
  kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group example-group --describe
```

---

## Troubleshooting

### Problem: Application Cannot Connect to Kafka

**Symptoms**: Connection timeout or "Unable to connect to Kafka broker"

**Solutions**:

```bash
# 1. Verify Kafka is running
docker compose ps

# 2. Check Kafka logs for errors
docker compose logs kafka | grep -i error

# 3. Test connectivity from the app container
docker compose exec app ping kafka

# 4. Verify bootstrap servers configuration
docker compose exec app env | grep KAFKA_BOOTSTRAP_SERVERS
```

### Problem: "Each listener must have a different port" Error

**Symptoms**: Kafka container crashes with listener port conflict

**Solution**: The docker-compose.yml has been fixed to use a single listener:
```yaml
KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9092
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
```

No duplicate `PLAINTEXT_HOST` listener is configured.

### Problem: Port Already in Use

**Symptoms**: "Address already in use" error when starting services

**Solutions**:

```bash
# 1. Check which process is using the port
lsof -i :9092   # For Kafka
lsof -i :2181   # For Zookeeper
lsof -i :8080   # For Spring Boot app

# 2. Stop any conflicting Kafka/Zookeeper instances
docker compose down

# 3. Or use different ports in docker-compose.yml
# Edit the ports section for the service
```

### Problem: Messages Not Consumed by Listener

**Symptoms**: GET `/api/messages/received` returns empty array

**Solutions**:

```bash
# 1. Check if topic was created
docker exec kafkafundamental-kafka-1 \
  kafka-topics.sh --bootstrap-server localhost:9092 --list

# 2. Check consumer group offset
docker exec kafkafundamental-kafka-1 \
  kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group example-group --describe

# 3. Check app logs for listener errors
docker compose logs app | grep -i listener

# 4. Verify message was sent
# Check Kafka topic for messages
docker exec kafkafundamental-kafka-1 \
  kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic example-topic --from-beginning --max-messages 5
```

### Problem: Docker Build Fails

**Symptoms**: "failed to pull base image" or "not found"

**Solutions**:

```bash
# 1. Ensure Docker daemon is running
docker ps

# 2. Build JAR locally first
./mvnw clean -DskipTests package

# 3. Build with no cache
docker compose build --no-cache app

# 4. Check Docker connectivity
docker pull eclipse-temurin:21-jdk
```

### Problem: Old Code Running in Container

**Symptoms**: Code changes don't appear after restart

**Solutions**:

```bash
# 1. Rebuild JAR locally
./mvnw clean -DskipTests package

# 2. Force rebuild without Docker cache
docker compose build --no-cache app

# 3. Remove and recreate container
docker compose rm -f app
docker compose up -d app

# 4. Or full restart
docker compose down
docker compose up -d
```

---

## Understanding the Application Flow

### Message Production Flow

1. **HTTP Request** → POST to `/api/messages`
2. **Controller** → Receives JSON, generates ID and timestamp if missing
3. **Producer** → Sends message to Kafka topic via `KafkaTemplate`
4. **Kafka Broker** → Stores message in `example-topic` partition
5. **HTTP Response** → Returns 202 Accepted

### Message Consumption Flow

1. **Kafka Broker** → Receives message in `example-topic`
2. **Listener Container** → Polls topic for new messages
3. **ExampleListener** → `@KafkaListener` receives deserialized message
4. **In-Memory Storage** → Message added to a thread-safe list
5. **REST Query** → GET `/api/messages/received` returns collected messages

### Architecture Diagram

```
HTTP Client
    ↓
    ├─→ POST /api/messages → ExampleController → ExampleProducer
    │                                                    ↓
    │                                           KafkaTemplate
    │                                                    ↓
    └─→ GET /api/messages/received              Kafka Broker
         ↑                                          ↓
         │                                  ExampleListener
         └─ ExampleListener.getReceived() ← (persists messages)
```

---

## Environment Variables Reference

When running in Docker, override defaults with environment variables:

### For the Kafka Broker

Set in `docker-compose.yml` under `kafka` → `environment`:

```yaml
KAFKA_BROKER_ID=1
KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181
KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092
KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1
```

### For the Spring Boot App

Set in `docker-compose.yml` under `app` → `environment`:

```yaml
SPRING_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
```

Or override in `application.properties`:

```properties
spring.kafka.bootstrap-servers=localhost:9092
kafka.topic=example-topic
spring.kafka.consumer.group-id=example-group
```

---

## Frequently Asked Questions

### Q: Can I run Kafka on a different port?

**A**: Yes. In `docker-compose.yml`:
1. Change `ports: - "9999:9092"` (host:container)
2. Change `KAFKA_LISTENERS: PLAINTEXT://0.0.0.0:9999`
3. For local app, update `spring.kafka.bootstrap-servers=localhost:9999`
4. For Docker app, the internal address `kafka:9092` stays the same

### Q: How do I persist Kafka data between restarts?

**A**: Add volumes to `docker-compose.yml`:
```yaml
kafka:
  ...
  volumes:
    - kafka-data:/var/lib/kafka/data
volumes:
  kafka-data:
```

### Q: Can I watch Kafka messages in real-time?

**A**: Use the Kafka console consumer:
```bash
docker exec kafkafundamental-kafka-1 \
  kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic example-topic --from-beginning
```

### Q: How do I clear consumed messages?

**A**: Messages are stored in-memory in the app. Restart to clear:
```bash
docker compose restart app
```

### Q: Can I change the topic name?

**A**: Yes:
1. Update `kafka.topic=my-topic` in `application.properties`
2. Rebuild and restart the app
3. Topic will be auto-created by Kafka on first message

---

## Next Steps for Learning

1. **Examine the Source Code**:
   - Read `ExampleProducer.java` to understand `KafkaTemplate`
   - Read `ExampleListener.java` to understand `@KafkaListener`
   - Check `ExampleMessage.java` for the message model

2. **Extend the Project**:
   - Add message filtering in the listener
   - Implement error handling and dead-letter topics
   - Add message validation in the controller
   - Create multiple topics for different message types

3. **Advanced Topics**:
   - Consumer groups and partitioning
   - Message ordering guarantees
   - Exactly-once semantics
   - Transaction support

---

## Additional Resources

- [Apache Kafka Official Documentation](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka Reference](https://spring.io/projects/spring-kafka)
- [Confluentinc Platform Images on Docker Hub](https://hub.docker.com/u/confluentinc)
- [Kafka CLI Tools Guide](https://kafka.apache.org/quickstart)

---

## Support and Issues

If you encounter problems:

1. Check the **Troubleshooting** section above
2. Review Docker logs: `docker compose logs`
3. Check application logs: `docker compose logs app`
4. Verify Kafka connectivity with the provided commands

---

**Enjoy learning Apache Kafka with Spring Boot!** 🚀


