# Kafka Demo (Spring Boot)

Spring Boot app that publishes and consumes Order messages via Apache Kafka. Provides a POST /orders endpoint that enqueues orders as JSON and a Kafka listener that logs consumed records.

## Overview
- Boot app: `src/main/java/com/example/kafkademo/KafkaDemoApplication.java`
- Data model: `src/main/java/com/example/kafkademo/Order.java` (Java record)
- Producer: `src/main/java/com/example/kafkademo/OrderProducer.java`
- Consumer: `src/main/java/com/example/kafkademo/OrderConsumer.java`
- REST API: `src/main/java/com/example/kafkademo/OrderController.java`
- Config: `src/main/resources/application.yml`

## Architecture
- Controller accepts JSON Order, publishes with key `orderId`.
- Producer uses `KafkaTemplate<String, Order>` and JSON serialization.
- Consumer deserializes JSON into `Order` and logs partition/offset/key/value.

## Configuration
`src/main/resources/application.yml`:
- `spring.kafka.bootstrap-servers`: `localhost:9092`
- Producer: `key-serializer` String, `value-serializer` `JsonSerializer`
- Consumer: `key-deserializer` String, `value-deserializer` `JsonDeserializer`
- Consumer props: `spring.json.trusted.packages: "*"`
- `spring.kafka.consumer.group-id`: `demo-consumers`
- `app.topic`: `demo.orders`
- `server.port`: `8080`

Override via environment or external YAML if needed.

## Data Model
- `Order`: `orderId: String`, `item: String`, `qty: int`

Example JSON:
{
  "orderId": "A1002",
  "item": "phone",
  "qty": 1
}

## API
- Method: POST
- Path: `/orders`
- Request body: Order JSON
- Response: `202 Accepted`, body: `{ "status": "queued", "key": "<orderId>" }`

Windows (cmd.exe) test:
```
curl -X POST http://localhost:8080/orders ^
  -H "Content-Type: application/json" ^
  -d "{\"orderId\":\"A1002\",\"item\":\"phone\",\"qty\":1}"
```

macOS/Linux (bash) test:
```
curl -X POST http://localhost:8080/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"A1002","item":"phone","qty":1}'
```

## Build and Run
- Prereqs: Java 17+, Kafka at `localhost:9092`
- Run: `./mvnw spring-boot:run` (macOS/Linux) or `mvnw.cmd spring-boot:run` (Windows)
- Package: `./mvnw clean package`
- Create topic (if needed):
  `kafka-topics --bootstrap-server localhost:9092 --create --topic demo.orders --partitions 1 --replication-factor 1`

## Message Flow
1) Client POSTs an `Order` to `/orders`.
2) `OrderController` calls `producer.send(order.orderId(), order)`.
3) Producer publishes to topic `demo.orders` with JSON value.
4) `OrderConsumer` listens on `demo.orders` (group `demo-consumers`) and logs partition/offset/key/value.

## Real-World Upgrades Implemented
- Real JSON DTOs: `Order` record as a typed payload.
- Producer/Consumer serialization:
  - Producer `value-serializer`: `org.springframework.kafka.support.serializer.JsonSerializer`
  - Consumer `value-deserializer`: `org.springframework.kafka.support.serializer.JsonDeserializer`
  - Consumer trust setting: `spring.json.trusted.packages: "*"`
- End-to-end typed flow: Controller -> Producer -> Kafka -> Consumer uses `Order` type throughout.

## Notes
- `application.properties` exists but `application.yml` holds the active settings.
- If your console prints odd symbols in consumer logs on Windows, prefer plain ASCII in the log message.

