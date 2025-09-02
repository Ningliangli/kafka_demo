# Project Flow and Kafka Testing Guide

This guide explains the end-to-end flow of the Kafka demo, how messages move through the system, and how to test with a local Kafka server (including partitioning, ordering by key, and an optional dead-letter topic).

## What This App Does

- Exposes `POST /orders` to accept an `Order` JSON payload.
- Publishes the `Order` to Kafka with the `orderId` as the message key.
- Consumes the `Order` from Kafka and logs partition, offset, key, and payload.
- Auto-creates the main topic with 3 partitions at startup.
- Optionally configures retries with exponential backoff and a dead-letter topic (DLT).

## Key Components

- Application entrypoint: `src/main/java/com/example/kafkademo/KafkaDemoApplication.java`
- Data model: `src/main/java/com/example/kafkademo/Order.java`
- REST API: `src/main/java/com/example/kafkademo/OrderController.java`
- Producer: `src/main/java/com/example/kafkademo/OrderProducer.java`
- Consumer: `src/main/java/com/example/kafkademo/OrderConsumer.java`
- Topic auto-create (3 partitions): `src/main/java/com/example/kafkademo/TopicConfig.java`
- Optional retries + DLT: `src/main/java/com/example/kafkademo/KafkaErrorHandlingConfig.java`
- Configuration: `src/main/resources/application.yml`

## Configuration Highlights

- `spring.kafka.bootstrap-servers: localhost:9092`
- Producer serialization: `JsonSerializer`
- Consumer deserialization: `JsonDeserializer` with `spring.json.trusted.packages: "*"`
- Consumer group: `demo-consumers`
- App topic: `demo.orders` (auto-created with 3 partitions on startup)
- Server port: `8080`

## Message Flow (Step-by-step)

1. A client sends an HTTP request to `POST /orders` with a JSON `Order` payload: `{ "orderId": "A1002", "item": "phone", "qty": 1 }`.
2. `OrderController` receives the request and calls `OrderProducer.send(order.orderId(), order)`.
3. `OrderProducer` uses `KafkaTemplate<String, Order>` to publish to topic `demo.orders`.
   - Key: `orderId`
   - Value: JSON-serialized `Order`
4. Kafka routes the message to a partition based on the key hash (default partitioner).
5. `OrderConsumer` (group `demo-consumers`) consumes records and logs partition, offset, key, and value.
6. Optional: If the listener throws repeatedly, the configured error handler republishes the record to `demo.orders.DLT` with the same partition number.

## Partitioning and Per-Key Ordering

- Messages with the same key are routed to the same partition.
- Kafka preserves message order within a partition.
- Therefore, per-key order is preserved because all records for that key land in one partition and are processed in the order they were written.

## Prerequisites

- Java 17+
- A Kafka broker reachable at `localhost:9092`

Tip: The app auto-creates the main topic (`demo.orders`) with 3 partitions via `TopicConfig`. You only need a running broker.

## Start Kafka Locally

Choose one approach:

1) Docker (single-broker KRaft)

- If you use Docker, a simple and reliable option is a KRaft-based image (no ZooKeeper).
- Example compose (adjust as needed):

```yaml
version: '3.8'
services:
  kafka:
    image: bitnami/kafka:3.6
    container_name: kafka
    ports:
      - "9092:9092"
    environment:
      - KAFKA_CFG_NODE_ID=1
      - KAFKA_CFG_PROCESS_ROLES=broker,controller
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
      - KAFKA_CFG_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092
      - KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER
      - KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=1@localhost:9093
      - KAFKA_ENABLE_KRAFT=yes
```

Bring it up:

- `docker compose up -d`

2) Local binaries (Windows/Linux/macOS)

- Download Apache Kafka and follow the quickstart for your platform.
- Start ZooKeeper (if using older Kafka with ZooKeeper) and then the Kafka broker, or use KRaft mode for newer Kafka versions.
- Ensure the broker listens on `localhost:9092`.

## Run the Application

- Start the app (Windows): `mvnw.cmd spring-boot:run`
- Start the app (macOS/Linux): `./mvnw spring-boot:run`

On startup, the app will attempt to create the topic `demo.orders` with 3 partitions.

## Test the API and Observe Ordering

Send several requests. Same key -> same partition; order preserved.

Windows (cmd.exe):

```
curl -X POST http://localhost:8080/orders ^
  -H "Content-Type: application/json" ^
  -d "{\"orderId\":\"CUST-42-A\",\"item\":\"notebook\",\"qty\":1}"

curl -X POST http://localhost:8080/orders ^
  -H "Content-Type: application/json" ^
  -d "{\"orderId\":\"CUST-42-A\",\"item\":\"pen\",\"qty\":3}"

curl -X POST http://localhost:8080/orders ^
  -H "Content-Type: application/json" ^
  -d "{\"orderId\":\"CUST-42-A\",\"item\":\"eraser\",\"qty\":2}"

REM Different key -> may land in another partition
curl -X POST http://localhost:8080/orders ^
  -H "Content-Type: application/json" ^
  -d "{\"orderId\":\"CUST-99-B\",\"item\":\"stapler\",\"qty\":1}"
```

macOS/Linux (bash):

```
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"CUST-42-A","item":"notebook","qty":1}'

curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"CUST-42-A","item":"pen","qty":3}'

curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"CUST-42-A","item":"eraser","qty":2}'

# Different key -> may land in another partition
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"CUST-99-B","item":"stapler","qty":1}'
```

Check application logs. All `CUST-42-A` messages should:
- Show the same `partition` number
- Appear in the original send order

## Inspect Topics and Messages (optional)

With Kafka CLI tools installed:

- Describe the topic and partitions:
  - `kafka-topics --bootstrap-server localhost:9092 --describe --topic demo.orders`
- Consume from the beginning (print keys):
  - macOS/Linux: `kafka-console-consumer --bootstrap-server localhost:9092 --topic demo.orders --from-beginning --property print.key=true --property key.separator=" : "`
  - Windows: `kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic demo.orders --from-beginning --property print.key=true --property key.separator=" : "`

## Verify Dead-Letter (optional)

The app defines `demo.orders.DLT` (3 partitions) and an error handler that retries with exponential backoff, then publishes to the DLT on failure.

To simulate a failure path temporarily, you can add a guard in `OrderConsumer` to throw for a specific condition (e.g., `item == "fail"`). Example snippet:

```java
// Inside onMessage
if ("fail".equals(record.value().item())) {
    throw new RuntimeException("Simulated failure");
}
```

Then send:

- `{"orderId":"CUST-ERR","item":"fail","qty":1}`

Observe retries in logs and eventual publish to `demo.orders.DLT`. To view DLT records:

- macOS/Linux: `kafka-console-consumer --bootstrap-server localhost:9092 --topic demo.orders.DLT --from-beginning --property print.key=true`
- Windows: `kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic demo.orders.DLT --from-beginning --property print.key=true`

Remove the failure snippet after testing.

## Troubleshooting

- Connection refused: Ensure Kafka is running and reachable at `localhost:9092`.
- Serialization errors: Confirm producer/consumer JSON serializer/deserializer settings in `application.yml`.
- Topic not found: The app should auto-create `demo.orders`; verify logs and broker permissions.
- Odd symbols in Windows console logs: Use plain ASCII in log messages.

---

You can keep this guide alongside `README.md` and share it with teammates as a hands-on walkthrough for local testing.

