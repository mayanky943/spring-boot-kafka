# Spring Boot + Kafka — End-to-End Learning Project

A single Spring Boot application that demonstrates **every major Kafka feature** you are likely
to use in production, with the source organised so each concept is in its own file.

> Build the project once, run `docker compose up -d`, start the app, then hit the Swagger UI at
> http://localhost:8090/swagger-ui.html and watch each topic light up in Kafka UI
> at http://localhost:8080.

---

## 1. What you'll learn

| Area                                       | Where it lives                                            |
| ------------------------------------------ | --------------------------------------------------------- |
| Topic creation via `KafkaAdmin`            | `config/KafkaTopicConfig.java`                            |
| Synchronous & asynchronous producer sends  | `producer/OrderProducer.java`                             |
| Custom partitioner                         | `partitioner/CustomPartitioner.java`                      |
| JSON serialisation with type headers       | `application.yml` + producer/consumer configs             |
| `@KafkaListener` basics                    | `consumer/OrderConsumer.java`                             |
| Multiple consumer groups (pub-sub)         | `OrderConsumer` + `InventoryConsumer`                     |
| Manual acknowledgment                      | `consumer/PaymentConsumer.java`                           |
| Batch listening                            | `consumer/BatchConsumer.java`                             |
| Record filter strategy                     | `consumer/FilteredConsumer.java`                          |
| Error handling: retry + Dead Letter Topic  | `KafkaConsumerConfig` (`DefaultErrorHandler`)             |
| Non-blocking retries via `@RetryableTopic` | `consumer/RetryableConsumer.java`                         |
| DLT consumer                               | `consumer/DltConsumer.java`                               |
| Transactions / exactly-once                | `producer/TransactionalOrderProducer.java`                |
| Avro + Confluent Schema Registry           | `config/AvroKafkaConfig.java`, `src/main/avro/*.avsc`     |
| Request-Reply over Kafka                   | `producer/ReplyingOrderProducer.java`, `RequestReply...`  |
| Kafka Streams (KStream/KTable, aggregate)  | `streams/OrderStreamProcessor.java`                       |
| Spring Data JPA + H2                       | `model/OrderEntity.java`, `service/OrderService.java`     |
| REST + OpenAPI (Swagger UI)                | `controller/OrderController.java`                         |
| Actuator + Micrometer metrics              | `application.yml` (`management.endpoints.*`)              |
| Embedded Kafka tests                       | `src/test/java/.../OrderFlowIntegrationTest.java`         |

---

## 2. Prerequisites

| Tool                       | Version used while authoring |
| -------------------------- | ---------------------------- |
| JDK                        | 17                           |
| Maven                      | 3.9+                         |
| Docker Desktop             | 20+                          |

---

## 3. Run it

```bash
# 1) start Kafka + Schema Registry + Kafka UI
docker compose up -d
docker compose ps          # verify everything is healthy

# 2) build (generates Avro classes too)
mvn clean package

# 3) run
mvn spring-boot:run
```

Then open:

| Service        | URL                                          |
| -------------- | -------------------------------------------- |
| App / Swagger  | http://localhost:8090/swagger-ui.html        |
| H2 console     | http://localhost:8090/h2-console (JDBC URL `jdbc:h2:mem:learndb`) |
| Actuator       | http://localhost:8090/actuator               |
| Kafka UI       | http://localhost:8080                        |
| Schema Reg.    | http://localhost:8081/subjects               |

---

## 4. Try it (curl examples)

```bash
# Send an order (async produce → consumed by 3 listeners + persisted)
curl -X POST http://localhost:8090/api/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-1","product":"Keyboard","quantity":2,"amount":99.99}'

# Send a synchronous order (blocks until ack)
curl -X POST http://localhost:8090/api/orders/sync \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-2","product":"Mouse","quantity":1,"amount":29.99}'

# Send an order that fails on the consumer — exercises retry topics + DLT
curl -X POST http://localhost:8090/api/orders/failing \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-3","product":"Webcam","quantity":1,"amount":49.99}'

# Transactional send
curl -X POST http://localhost:8090/api/orders/tx \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-4","product":"Headphones","quantity":1,"amount":159.00}'

# Avro send (registers schema on first call)
curl -X POST http://localhost:8090/api/orders/avro \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-5","product":"Tablet","quantity":1,"amount":499.00}'

# Kafka Streams — push an event to the streams input topic and watch the spend KTable update
curl -X POST http://localhost:8090/api/orders/streams \
  -H "Content-Type: application/json" \
  -d '{"customerId":"CUST-6","product":"Charger","quantity":1,"amount":19.99}'

# Request-Reply over Kafka
curl "http://localhost:8090/api/reply?message=hello"

# Inspect persisted orders
curl http://localhost:8090/api/orders
```

In Kafka UI you can browse messages on `orders-topic`, `retryable-topic.DLT`,
`streams-output-topic`, etc., to see exactly what was produced.

---

## 5. Project layout

```
src/main/
├── avro/
│   └── OrderAvro.avsc               -- Avro schema, generated to Java at build time
├── java/com/learning/kafka/
│   ├── KafkaLearningApplication.java
│   ├── config/                      -- Kafka producer, consumer, streams, avro, reply
│   ├── consumer/                    -- One file per consumer pattern (read these in order)
│   ├── producer/                    -- One file per producer pattern
│   ├── partitioner/CustomPartitioner.java
│   ├── streams/OrderStreamProcessor.java
│   ├── controller/                  -- REST entry points (Swagger-documented)
│   ├── service/, repository/, model/, exception/
└── resources/application.yml        -- annotated configuration
```

**Suggested reading order** (top→bottom mirrors easy→advanced):

1. `application.yml`
2. `config/KafkaTopicConfig.java`
3. `producer/OrderProducer.java` then `consumer/OrderConsumer.java`
4. `consumer/InventoryConsumer.java` *(see how a second group sees every record)*
5. `partitioner/CustomPartitioner.java` + `config/KafkaProducerConfig.java`
6. `consumer/PaymentConsumer.java` *(manual ack)*
7. `consumer/BatchConsumer.java` and `FilteredConsumer.java`
8. `config/KafkaConsumerConfig.java` *(DefaultErrorHandler + DLT recoverer)* and `consumer/DltConsumer.java`
9. `consumer/RetryableConsumer.java` *(non-blocking retries via `@RetryableTopic`)*
10. `producer/TransactionalOrderProducer.java` + `consumer/TransactionalOrderConsumer.java`
11. `config/AvroKafkaConfig.java`, `producer/AvroOrderProducer.java`, `consumer/AvroOrderConsumer.java`
12. `config/ReplyingKafkaConfig.java`, `producer/ReplyingOrderProducer.java`, `consumer/RequestReplyConsumer.java`
13. `streams/OrderStreamProcessor.java`

---

## 6. Kafka concepts cheat-sheet

| Concept            | In Kafka                                | In this project                          |
| ------------------ | --------------------------------------- | ---------------------------------------- |
| **Topic**          | Append-only log split into partitions   | `orders-topic` (3 partitions)            |
| **Partition**      | Ordered shard of a topic                | Selected by `CustomPartitioner`          |
| **Offset**         | Monotonic position within a partition   | Logged by `OrderConsumer`                |
| **Consumer group**  | Set of consumers sharing partitions    | `order-persistence-group`, `inventory-consumer-group` |
| **Replica**        | Copy of a partition on another broker   | All topics: replicas=1 (single broker)   |
| **acks**           | Producer durability setting             | `acks=all` everywhere                    |
| **Idempotence**    | Dedupes producer retries                | `enable.idempotence=true`                |
| **Transactions**   | Atomic multi-record / multi-topic write | `TransactionalOrderProducer`             |
| **read_committed** | Consumer skips aborted-tx records       | Default for our consumers                |
| **DLT**            | Dead-letter topic                       | `orders-topic.DLT`, `retryable-topic-dlt`|
| **KStream / KTable** | Stream + changelog table              | `OrderStreamProcessor`                   |
| **Schema Registry** | Centralised schema versioning          | Confluent registry @ :8081 + Avro        |

---

## 7. Test

```bash
mvn test
```

`OrderFlowIntegrationTest` boots the whole app against an in-process `EmbeddedKafkaBroker`,
posts to `/api/orders`, and asserts that the consumer side wrote the row to H2.
`PartitionerTest` is a fast pure-Java unit test for the routing logic.

Tests do **not** need Docker — they use Spring Kafka's embedded broker.

---

## 8. Stopping everything

```bash
docker compose down -v
```

Removes containers and the persistent Kafka volume so the next start is fresh.

---

## 9. Where to go next

- Tweak `consumer.concurrency` and watch partition assignment in Kafka UI
- Add a fourth listener to `orders-topic` and see Kafka rebalance the partitions
- Change a field in `OrderAvro.avsc`, redeploy, and observe Schema Registry track the version
- Add a windowed aggregation to `OrderStreamProcessor` (orders per customer per minute)
- Enable TLS / SASL by adding `spring.kafka.security.*` properties
