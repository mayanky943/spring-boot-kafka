# The Complete Beginner's Guide to This Project

> A line-by-line, plain-English tour of **kafka-spring-boot-learning**.
> Read top-to-bottom and by the end you will understand:
> what Kafka is, why we use it, how every class in this project works,
> and how Spring Boot quietly wires it all together.

---

## Table of contents

1. [What is this project?](#1-what-is-this-project)
2. [What is Kafka? (in plain English)](#2-what-is-kafka-in-plain-english)
3. [Why do we need Kafka?](#3-why-do-we-need-kafka)
4. [Kafka vocabulary — every term defined](#4-kafka-vocabulary--every-term-defined)
5. [What is Spring Boot doing for us?](#5-what-is-spring-boot-doing-for-us)
6. [The big-picture architecture](#6-the-big-picture-architecture)
7. [What happens when you call POST /api/orders — the end-to-end flow](#7-what-happens-when-you-call-post-apiorders--the-end-to-end-flow)
8. [Tour of every file (in reading order)](#8-tour-of-every-file-in-reading-order)
    - 8.1 [`pom.xml` — the project recipe](#81-pomxml--the-project-recipe)
    - 8.2 [`docker-compose.yml` — the Kafka cluster on your laptop](#82-docker-composeyml--the-kafka-cluster-on-your-laptop)
    - 8.3 [`application.yml` — the configuration knobs](#83-applicationyml--the-configuration-knobs)
    - 8.4 [`KafkaLearningApplication.java` — the entry point](#84-kafkalearningapplicationjava--the-entry-point)
    - 8.5 [Model classes — the events that move through Kafka](#85-model-classes--the-events-that-move-through-kafka)
    - 8.6 [`KafkaTopicConfig` — creating topics from code](#86-kafkatopicconfig--creating-topics-from-code)
    - 8.7 [`KafkaProducerConfig` — how messages are sent](#87-kafkaproducerconfig--how-messages-are-sent)
    - 8.8 [`CustomPartitioner` — choosing which partition a message lands in](#88-custompartitioner--choosing-which-partition-a-message-lands-in)
    - 8.9 [`OrderProducer` — the everyday producer](#89-orderproducer--the-everyday-producer)
    - 8.10 [`KafkaConsumerConfig` — how messages are received](#810-kafkaconsumerconfig--how-messages-are-received)
    - 8.11 [`OrderConsumer` & friends — listening to topics](#811-orderconsumer--friends--listening-to-topics)
    - 8.12 [Error handling, retries, and the Dead-Letter Topic](#812-error-handling-retries-and-the-dead-letter-topic)
    - 8.13 [Manual acknowledgment, batch, and filtered consumers](#813-manual-acknowledgment-batch-and-filtered-consumers)
    - 8.14 [Transactions — exactly-once writes](#814-transactions--exactly-once-writes)
    - 8.15 [Avro + Schema Registry — typed events](#815-avro--schema-registry--typed-events)
    - 8.16 [Request-Reply — synchronous RPC over Kafka](#816-request-reply--synchronous-rpc-over-kafka)
    - 8.17 [Kafka Streams — real-time aggregation](#817-kafka-streams--real-time-aggregation)
    - 8.18 [JPA, H2, REST and OpenAPI — the supporting cast](#818-jpa-h2-rest-and-openapi--the-supporting-cast)
    - 8.19 [`TransactionManagerConfig` — the one quirky fix](#819-transactionmanagerconfig--the-one-quirky-fix)
    - 8.20 [The tests](#820-the-tests)
9. [How Spring Boot wires everything together](#9-how-spring-boot-wires-everything-together)
10. [Mental models that will make Kafka click](#10-mental-models-that-will-make-kafka-click)
11. [Glossary — every term in this guide, A→Z](#11-glossary--every-term-in-this-guide-az)

---

## 1. What is this project?

It is **one Spring Boot application** that demonstrates every important way to use Kafka.
You can call REST endpoints, the application sends events to Kafka, and several internal
"listeners" inside the same app react to those events — log them, save them to a database,
retry on failure, route bad messages to a dead-letter topic, run real-time aggregations,
and so on.

Think of it as a sandbox: one app playing all the roles (producer, consumer, stream
processor) so you can see every Kafka feature in isolation without standing up multiple
microservices.

The "domain" is **orders** — you POST an order via REST, an `OrderEvent` is published to
Kafka, consumers do various things with it (persist to H2, audit-log, simulate inventory
reservation, etc.).

---

## 2. What is Kafka? (in plain English)

Imagine a giant **append-only notebook** sitting between many applications. Whenever one
application learns something interesting ("a new order was placed"), it writes a line in
that notebook. Other applications read the notebook at their own pace. They never write
on each other's pages, they never call each other — they all just read from and write to
the shared notebook.

That notebook is **Kafka**.

A few key properties:

- The notebook is **never erased** (until you tell it to — usually after days/weeks).
- Every line gets a permanent **page number** (an *offset*).
- Multiple notebooks can exist (one per *topic*).
- Each notebook can be split into multiple parallel volumes (*partitions*) so many
  applications can write/read in parallel.
- Readers (consumers) can stop, go to lunch, and come back — Kafka remembers exactly
  where each reader was last reading.

In technical terms: **Kafka is a distributed, partitioned, replicated, append-only commit
log**. But the notebook analogy gets you 90% of the intuition.

---

## 3. Why do we need Kafka?

### Problem 1 — services calling each other directly is fragile

If `OrderService` calls `InventoryService` calls `EmailService` synchronously over HTTP,
then any one of those being slow or down breaks the whole chain. Failures cascade.

**With Kafka:** `OrderService` writes one line to the orders notebook and immediately
moves on. Inventory, email, audit, and analytics each read from the notebook at their
own speed, independently. If `EmailService` is down for an hour, when it comes back it
just picks up reading from where it left off. **Loose coupling and resilience.**

### Problem 2 — you can't replay HTTP calls from yesterday

A direct HTTP call is gone the moment it returns. If a downstream system was buggy and
processed orders incorrectly, you have no way to "redo" yesterday's traffic.

**With Kafka:** the messages are durable. You can rewind a consumer to last week and
re-process. Great for fixing bugs and onboarding new systems ("hey new analytics
service, here's the last 30 days of orders").

### Problem 3 — bursts overwhelm slow consumers

If your order rate suddenly spikes 100×, a slow database downstream will be crushed.

**With Kafka:** the spike is buffered in the topic. Consumers drain it at their own
sustainable rate. The producer's job is done the moment Kafka acknowledges the write.

### Problem 4 — multiple consumers of the same data

If your "order created" event needs to feed warehouse, accounting, marketing, fraud,
recommendation engine — that's 5 HTTP calls every time. Adding a sixth means changing
the producer.

**With Kafka:** the producer writes once, and any number of consumer groups subscribe
independently. Adding a new consumer doesn't touch the producer.

### Problem 5 — streaming analytics

You want "running total spend per customer in the last 5 minutes". You can compute this
in real time from the stream — no overnight batch job — using Kafka Streams.

---

## 4. Kafka vocabulary — every term defined

| Term | Plain-English meaning |
| --- | --- |
| **Broker** | A single Kafka server. A cluster is several brokers. Our docker-compose runs **1 broker**. |
| **Cluster** | A group of brokers acting together. |
| **Topic** | A named notebook. Example: `orders-topic`. |
| **Partition** | A parallel volume of a topic. A topic with 3 partitions can be written/read 3× in parallel. Order is guaranteed **within** a partition, not across the topic. |
| **Offset** | The line number of a message inside a partition. Strictly monotonic per partition. |
| **Record / Message / Event** | One entry: a key, a value, headers, a timestamp. (These three words mean the same thing in Kafka.) |
| **Key** | An optional label on a record. Kafka uses it to decide which partition the record goes to (so all records with the same key end up on the same partition → strict per-key ordering). |
| **Value** | The actual payload — your business data. |
| **Headers** | Metadata key-value pairs attached to the record (similar to HTTP headers). |
| **Producer** | An application that writes records to a topic. |
| **Consumer** | An application that reads records from a topic. |
| **Consumer group** | A set of consumers that share the work of reading a topic. Each partition is read by exactly one consumer in the group. Two **different** groups each get a full copy of every record (publish-subscribe). |
| **Replica** | A copy of a partition on a different broker, for durability. |
| **Leader / Follower** | Each partition has one leader replica that accepts writes; followers replicate from it. If the leader dies, a follower is promoted. |
| **Commit / Acknowledge** | A consumer telling Kafka "I've successfully processed up to offset X". On restart, the consumer resumes from the last committed offset. |
| **acks** | Producer setting — `acks=all` means "don't return success until **all** in-sync replicas have stored the record". The strongest durability. |
| **Idempotent producer** | A producer that uses a sequence number per partition so Kafka can dedupe retried sends. With it enabled, you can retry safely without creating duplicates. |
| **Transaction** | A group of writes that either all become visible to consumers or none do. Enables exactly-once. |
| **Read-committed** | Consumer mode that hides records from aborted transactions. |
| **Retention** | How long Kafka keeps records before deleting them (we set 7 days on `orders-topic`). |
| **Schema** | The structure of the value. For JSON we trust the class definition; for Avro the schema is registered explicitly. |
| **Schema Registry** | A separate service (Confluent's) that stores Avro schemas and assigns each version an ID. Producers send the ID instead of the schema; consumers fetch the schema by ID. |
| **DLT (Dead-Letter Topic)** | A topic where records that could not be processed (after retries) get parked for human inspection. |
| **Kafka Streams** | A Java library bundled with Kafka for writing real-time stream-processing applications: filter, map, group, aggregate, join. |
| **KStream / KTable** | A stream of records vs. a table whose rows are the latest value per key. You can convert between them. |
| **Zookeeper** | An older coordination service Kafka used until recently. Newer Kafka uses KRaft instead. Our docker-compose still uses Zookeeper because the Confluent 7.5 image expects it. |
| **Bootstrap servers** | The initial broker addresses a client connects to. Kafka tells the client about the rest of the cluster from there. |

If a term isn't clear, jump to the [Glossary](#11-glossary--every-term-in-this-guide-az) at the end.

---

## 5. What is Spring Boot doing for us?

Spring Boot is a framework that does three big things:

1. **Auto-wiring (Dependency Injection).** When a class has a `@Service`/`@Component`/
   `@Configuration` annotation, Spring creates one instance and shares it with anyone who
   needs it. You never call `new OrderService()` — Spring does. Other classes ask for it
   by listing it in a constructor parameter (`@RequiredArgsConstructor` from Lombok
   generates that constructor for us).

2. **Auto-configuration.** Spring Boot looks at the jars on your classpath and at
   `application.yml` and creates sensible default beans. Because we have
   `spring-kafka` on the classpath, Spring Boot automatically creates a `KafkaAdmin`, a
   default `KafkaTemplate`, a `KafkaListenerContainerFactory`, and so on. We override
   them only when we need custom behaviour.

3. **Embedded server + opinionated layout.** `mvn spring-boot:run` starts an embedded
   Tomcat at port 8090, scans your code, registers all REST endpoints, exposes
   actuator/health URLs, etc. You don't write any of that wiring code.

For Kafka specifically, the most important Spring Boot helpers are:

| Spring class | What it does |
| --- | --- |
| `KafkaTemplate<K,V>` | Producer helper — easy `send(topic, key, value)` API. |
| `@KafkaListener` | Annotation that turns any method into a consumer. The framework spawns a thread, polls Kafka, deserialises records, and calls your method. |
| `KafkaAdmin` | Creates topics from `NewTopic` beans on startup. |
| `ConcurrentKafkaListenerContainerFactory` | Builds the listener container with the right consumer settings (factory, ack mode, batch mode, filter, error handler...). |
| `KafkaTransactionManager` | Lets `@Transactional` work with Kafka producers. |
| `StreamsBuilder` | Defines a Kafka Streams topology (auto-started when `@EnableKafkaStreams` is on). |

---

## 6. The big-picture architecture

```
            ┌─────────────────────────────────────────────────────────────────────┐
            │                       Your laptop                                   │
            │                                                                     │
   browser ─┤      ┌──────────────────────┐                                      │
            │      │  Spring Boot app     │                                      │
            │      │  (this project)      │                                      │
            │ REST │  port 8090           │                                      │
            ├─────►│                      │                                      │
            │      │  ┌───────────────┐   │      ┌───────────────────────────┐   │
            │      │  │ Controllers   │   │      │  Kafka broker (Docker)    │   │
            │      │  └──────┬────────┘   │      │  port 9092                │   │
            │      │         │            │      │                           │   │
            │      │  ┌──────▼────────┐   │ send │  ┌──────────────────────┐ │   │
            │      │  │ Producers     ├───┼──────┼──► orders-topic         │ │   │
            │      │  └───────────────┘   │      │  ├ payments-topic       │ │   │
            │      │                      │      │  ├ retryable-topic      │ │   │
            │      │  ┌───────────────┐   │ poll │  ├ avro-orders-topic    │ │   │
            │      │  │ Consumers     │◄──┼──────┼──┤ streams-input-topic  │ │   │
            │      │  │ (@KafkaListener)  │      │  └ ...                  │ │   │
            │      │  └──────┬────────┘   │      │                           │   │
            │      │         │            │      └───────────┬───────────────┘   │
            │      │  ┌──────▼────────┐   │                  │                   │
            │      │  │ H2 database   │   │      ┌───────────▼───────────────┐   │
            │      │  │ (in-memory)   │   │      │  Schema Registry (Docker) │   │
            │      │  └───────────────┘   │      │  port 8081                │   │
            │      │                      │      └───────────────────────────┘   │
            │      └──────────────────────┘                                      │
            │                                       ┌───────────────────────┐   │
            │                                       │  Kafka UI (Docker)    │   │
            │                                       │  port 8080            │   │
            │                                       └───────────────────────┘   │
            └─────────────────────────────────────────────────────────────────────┘
```

**Inside the Spring Boot app**, every Kafka piece has a clear home in the package layout:

```
com.learning.kafka
├── KafkaLearningApplication      ← main(), boots everything
├── config/                       ← @Configuration classes: producer, consumer, streams, avro, reply, topics, txMgr
├── model/                        ← POJOs (OrderEvent, PaymentEvent) and JPA entity
├── repository/                   ← Spring Data JPA repository (DB access)
├── partitioner/                  ← Custom partitioning logic
├── producer/                     ← One class per producer pattern
├── consumer/                     ← One class per consumer pattern
├── streams/                      ← Kafka Streams topology
├── controller/                   ← REST entry points
├── service/                      ← Application service mediating between layers
└── exception/                    ← Global error handler for REST
```

---

## 7. What happens when you call POST /api/orders — the end-to-end flow

Let's walk through a single request, step by step.

```
1. HTTP POST hits /api/orders
        │
        ▼
2. Spring's DispatcherServlet routes to OrderController#createOrder
        │
        ▼
3. Controller builds an OrderEvent (UUID id, timestamp, status=CREATED)
        │
        ▼
4. Controller calls orderProducer.sendAsync(event)
        │
        ▼
5. OrderProducer wraps the event in a ProducerRecord, adds headers
        │
        ▼
6. KafkaTemplate hands the record to the Kafka producer client
        │
        ▼
7. Kafka producer client:
   • runs CustomPartitioner → picks a partition based on customerId
   • serialises the value with JsonSerializer → bytes
   • batches with other in-flight records (linger.ms = 5)
   • compresses (snappy)
   • sends to the leader broker for that partition
   • broker replicates to ISR, returns ack
        │
        ▼
8. The CompletableFuture in sendAsync completes; we log the partition/offset
        │
        ▼
9. Meanwhile, several listener container threads are polling Kafka:
   • OrderConsumer#persistOrder  (group: order-persistence-group)
   • OrderConsumer#auditOrder    (group: order-audit-group)
   • InventoryConsumer#onOrder   (group: inventory-consumer-group)
   Each group gets its own copy of the record.
        │
        ▼
10. For each listener:
    • Kafka returns bytes
    • ErrorHandlingDeserializer wraps JsonDeserializer (so bad bytes → DLT, not crash)
    • JsonDeserializer turns bytes into an OrderEvent instance
    • Container thread invokes the @KafkaListener method with the OrderEvent
        │
        ▼
11. persistOrder calls OrderService.upsertFromEvent → JpaRepository.save → H2 row
        │
        ▼
12. The container commits the offset (because ack-mode = MANUAL_IMMEDIATE is configured
    globally and the @KafkaListener uses kafkaListenerContainerFactory which leaves
    Spring to ack after the method returns successfully)
        │
        ▼
13. HTTP response 202 Accepted returned to the caller (step 8 of producer side already
    happened — for sendAsync the response is returned even before the consumer runs)
```

Now `GET /api/orders` reads the H2 row back.

The whole point: **steps 4-8 (produce) and steps 9-12 (consume) are decoupled**. The
producer doesn't wait for the consumer; the consumer doesn't know about the producer.
Kafka is the middle layer.

---

## 8. Tour of every file (in reading order)

### 8.1 `pom.xml` — the project recipe

Maven's `pom.xml` lists all libraries (called "dependencies"). When you run `mvn`,
Maven downloads each one into `~/.m2/repository` and adds it to the compile/runtime
classpath.

Important groups:

- **`spring-boot-starter-web`** — REST + embedded Tomcat.
- **`spring-boot-starter-data-jpa` + `h2`** — JPA-based persistence in an in-memory DB.
- **`spring-kafka`** — Spring's Kafka integration. Pulls in the official `kafka-clients`.
- **`kafka-streams`** — the streams library.
- **`kafka-avro-serializer` + `avro`** — Confluent's Avro+SchemaRegistry support and
  Apache Avro itself.
- **`lombok`** — generates getters, setters, builders, constructors via annotations.
  Saves boilerplate.
- **`springdoc-openapi-starter-webmvc-ui`** — Swagger UI at /swagger-ui.html.
- **`spring-kafka-test`** — embedded Kafka broker for tests.
- **`awaitility`** — `await().until(...)` syntax for asynchronous tests.

The build section configures:

- **`spring-boot-maven-plugin`** — produces a runnable fat jar (`java -jar ...`).
- **`avro-maven-plugin`** — at `generate-sources` phase scans `src/main/avro/*.avsc` and
  generates the matching Java classes (like `OrderAvro`) into
  `target/generated-sources/avro`. That's why you can `import com.learning.kafka.avro.OrderAvro`
  even though no `.java` file exists for it.

---

### 8.2 `docker-compose.yml` — the Kafka cluster on your laptop

This file describes four containers Docker should run:

1. **`zookeeper`** — Kafka 3.5 still needs Zookeeper for cluster coordination (storing
   topic metadata, leader elections). Port 2181.
2. **`kafka`** — the broker. Two listeners are configured:
   - `PLAINTEXT://kafka:29092` — used by **other Docker containers** (Schema Registry,
     Kafka UI) talking to Kafka over the Docker network.
   - `PLAINTEXT_HOST://localhost:9092` — used by **your Spring Boot app running on the
     host machine**.
   - The trick is `KAFKA_ADVERTISED_LISTENERS` — Kafka tells each client which address
     to use based on the listener it connected on.
3. **`schema-registry`** — Confluent's schema service at :8081. Stores Avro schemas.
4. **`kafka-ui`** — Provectus' web console at :8080. Browse topics, see messages, view
   consumer-group lag, inspect schemas. **The single best tool for understanding what
   Kafka is doing.**

`docker compose up -d` starts them all in the background. `docker compose down -v`
removes them including their data volumes.

---

### 8.3 `application.yml` — the configuration knobs

This file is split into sections; every line is annotated in the actual file. The key
ideas:

**`spring.kafka.bootstrap-servers: localhost:9092`** — where to find Kafka. The producer
and consumer clients connect here first.

**`spring.kafka.producer.*`** — defaults for the auto-created `KafkaTemplate`:

- `key-serializer` / `value-serializer` — how to turn the key/value into bytes. We use
  `StringSerializer` for keys and `JsonSerializer` (Spring Kafka's helper) for values.
  JsonSerializer uses Jackson under the hood to write JSON, plus it adds Java-type
  headers so the consumer can reconstruct the right class.
- `acks: all` — wait for all in-sync replicas to confirm.
- `retries: 3` — retry transient errors.
- `enable.idempotence: true` — dedupes retried sends so retries don't create duplicates.
- `linger.ms: 5` — wait up to 5 ms to batch more records before sending. Tradeoff: a
  tiny bit of latency for a lot more throughput.
- `compression.type: snappy` — compress batches. Tiny CPU cost, big network/disk savings.

**`spring.kafka.consumer.*`** — defaults for consumers:

- `group-id` — every consumer needs one. Two consumers with the same group share work;
  two with different groups each get every record.
- `auto-offset-reset: earliest` — when a fresh consumer has no committed offset, start
  at the **earliest** message in the topic. The other option is `latest`.
- `value-deserializer: ErrorHandlingDeserializer` + `spring.deserializer.value.delegate.class: JsonDeserializer`
  — this is **important**. `ErrorHandlingDeserializer` wraps the real deserializer. If
  deserialisation fails (corrupt bytes), it doesn't crash the consumer thread; it
  reports the failure to the error handler which can send it to a DLT. Without this,
  one poison-pill message can stop your consumer forever.
- `spring.json.trusted.packages` — for security, `JsonDeserializer` only instantiates
  classes from packages you list.
- `spring.json.value.default.type` — used if the producer didn't include type headers.

**`spring.kafka.listener.*`** — defaults for `@KafkaListener` containers:

- `ack-mode: manual_immediate` — caller calls `Acknowledgment#acknowledge()` to commit
  the offset. Other options: `RECORD` (commit after every record automatically),
  `BATCH` (commit after each poll batch), `TIME`, `COUNT`, `MANUAL`.
- `concurrency: 3` — three consumer threads per listener (each will be assigned some
  partitions of the topic). For a 3-partition topic, three threads = max parallelism.

**`spring.kafka.streams.*`** — the Streams application:

- `application-id` — Kafka Streams uses this as both the consumer group AND the prefix
  for internal state-store/changelog topics. Treat it as sticky for the lifetime of
  the topology.
- Default SerDes (serializer+deserializer pairs) for keys and values.

**`app.kafka.topics.*`** — our **own** properties that hold the topic names. We
reference them from `@Value("${app.kafka.topics.orders}")` everywhere instead of
hard-coding strings. Change the topic name in one place.

**`management.endpoints`** — exposes /actuator/health, /actuator/metrics, etc.

---

### 8.4 `KafkaLearningApplication.java` — the entry point

```java
@SpringBootApplication
@EnableKafka
@EnableKafkaStreams
public class KafkaLearningApplication {
    public static void main(String[] args) {
        SpringApplication.run(KafkaLearningApplication.class, args);
    }
}
```

Three annotations:

- `@SpringBootApplication` — combination of `@Configuration` + `@EnableAutoConfiguration`
  + `@ComponentScan`. Tells Spring "this is the root config, scan the package and below
  for components, and use auto-configuration".
- `@EnableKafka` — turns on the `@KafkaListener` annotation processor. (Spring Boot
  often does this for you, but adding it explicitly is harmless and makes intent clear.)
- `@EnableKafkaStreams` — boots the Kafka Streams machinery (without it, the
  `StreamsBuilder` injection wouldn't trigger anything).

When `SpringApplication.run(...)` is called, Spring:
1. Scans `com.learning.kafka.**` for `@Component`/`@Service`/`@Repository`/`@Configuration`.
2. Reads `application.yml` and binds it to internal config classes.
3. Creates all beans (in dependency order). For Kafka: `KafkaAdmin` → producer factory → `KafkaTemplate` → consumer factory → listener container factory → starts all `@KafkaListener` containers → starts the Streams topology.
4. Starts the embedded Tomcat at port 8090.
5. Registers a JVM shutdown hook so containers stop cleanly on Ctrl-C.

---

### 8.5 Model classes — the events that move through Kafka

**`OrderEvent.java`** — the JSON payload that travels on most topics.

- Lombok's `@Data` generates getters, setters, `equals`, `hashCode`, `toString`.
- `@NoArgsConstructor` is required for Jackson — when the consumer side reads bytes,
  Jackson calls the no-arg constructor and then uses setters.
- `@Builder` enables `OrderEvent.builder().orderId(...).build()` style.
- The custom `@JsonCreator` `of(...)` is a convenience factory; Jackson will not use it
  for deserialisation because we marked it `@JsonCreator` with named parameters, but
  internally Jackson prefers setters when the no-arg constructor exists. The factory
  is for **producer-side** construction.

**`OrderStatus.java`** — a Java enum (`CREATED`, `PAID`, `SHIPPED`, …). Jackson
serialises it as a string.

**`PaymentEvent.java`** — separate event published to `payments-topic`.

**`OrderEntity.java`** — a JPA entity (notice `@Entity` and `@Table(name="orders")`).
This is the **database** representation, distinct from the wire-format `OrderEvent`.
Hibernate maps it to an `orders` table in H2.

The separation between Event (transport) and Entity (storage) is deliberate. Real
systems often evolve them independently.

---

### 8.6 `KafkaTopicConfig` — creating topics from code

```java
@Bean
public NewTopic ordersTopic(@Value("${app.kafka.topics.orders}") String name) {
    return TopicBuilder.name(name)
            .partitions(3)
            .replicas(1)
            .config("retention.ms", "604800000")  // 7 days
            .build();
}
```

Spring Boot auto-configures a `KafkaAdmin` bean. On startup, `KafkaAdmin` scans the
context for every `NewTopic` bean and tells the broker to create them if they don't
exist. (It will also **increase** partition counts if you change them — Kafka doesn't
allow decreasing.)

In real production you usually manage topics via Terraform or `kafka-topics.sh` because
multiple apps shouldn't compete to define a topic. But for a learning project, declaring
them inline keeps everything in one place.

Why **3 partitions** for `orders-topic`?
- We can run up to 3 consumer threads in parallel (one per partition).
- Records are spread across partitions by the partitioner (next file). Records with the
  same key always go to the same partition → strict ordering per key.

---

### 8.7 `KafkaProducerConfig` — how messages are sent

We declare **two** producer factories:

1. **`orderProducerFactory`** — the default factory used by `KafkaTemplate`. Uses the
   `CustomPartitioner`, with `acks=all` and idempotence.
2. **`transactionalProducerFactory`** — a separate factory with a
   `TransactionIdPrefix("tx-order-")`. Setting that prefix unlocks Kafka transactions
   for this producer.

Each factory gets its own `KafkaTemplate`. The one marked `@Primary` is the default
when a class asks for `KafkaTemplate<String, Object>` without a qualifier. The
transactional one is fetched with `@Qualifier("transactionalKafkaTemplate")`.

Lastly, the `kafkaTransactionManager` bean wraps the transactional factory. It plugs
into Spring's `@Transactional` framework — any code in a `@Transactional("kafkaTransactionManager")`
method participates in a Kafka transaction.

#### Why explicit factories?

Spring Boot creates a default `KafkaTemplate` from `application.yml`. The moment you
need a custom property like a partitioner class — or two different templates — you
write a `@Configuration` like this one and Spring respects what you defined.

---

### 8.8 `CustomPartitioner` — choosing which partition a message lands in

```java
public int partition(String topic, Object key, byte[] keyBytes,
                     Object value, byte[] valueBytes, Cluster cluster) {
    int n = cluster.partitionCountForTopic(topic);
    String k = key == null ? "" : key.toString();
    if (k.startsWith("VIP-")) return 0;          // VIPs go to partition 0
    return 1 + (Math.abs(k.hashCode()) % (n - 1));
}
```

Kafka's default partitioner hashes the key and modulo'd by partition count. Replacing it
gives you control: maybe you want a dedicated lane for VIP customers, or you want all
events from one region in one partition for ordering. This class shows the pattern; in
real systems most teams stick with the default unless they have a specific need.

The partitioner runs **client-side** inside the producer, *before* the network call.

---

### 8.9 `OrderProducer` — the everyday producer

The four key methods:

**`sendAsync(OrderEvent)`** — fire-and-forget with callback.
```java
CompletableFuture<SendResult<...>> future = kafkaTemplate.send(record);
future.whenComplete((result, ex) -> { ... });
```
Returns immediately. The callback runs on Kafka's I/O thread when the broker acks.
**Preferred for throughput.**

**`sendSync(OrderEvent)`** — blocks the caller thread.
```java
SendResult<...> result = kafkaTemplate.send(...).get();
```
Lower throughput, but the caller knows the message is committed before continuing.
Use sparingly — e.g., for critical bootstrapping calls.

**`recordWithHeaders(...)`** — builds a `ProducerRecord` with our custom headers
(`source`, `eventType`). Headers are like HTTP headers — useful for routing, tracing,
and observability without parsing the body.

**`sendToRetryable(OrderEvent)`** / **`sendToBatch(...)`** / **`sendToStreamsInput(...)`**
— different topic destinations for the various demo flows.

#### Note about `JsonSerializer`

When we send an `OrderEvent`, Jackson serialises it to JSON bytes. By default the
serializer also adds a header `__TypeId__` carrying the Java class name. The consumer
side's `JsonDeserializer` reads that header to know which class to deserialise into.
**This couples producer and consumer**, which is fine for one-codebase demos but
discouraged across teams; production typically uses Avro instead.

---

### 8.10 `KafkaConsumerConfig` — how messages are received

This is the densest config class — it declares **four listener container factories**:

1. **`kafkaListenerContainerFactory`** (the default `@Primary`):
   - Standard JSON deserialisation via the base factory.
   - Wired with a **`DefaultErrorHandler`** + **`DeadLetterPublishingRecoverer`**: any
     listener that throws will retry up to 3 times (1 sec apart), then publish the
     record to `<topic>.DLT`.
2. **`batchKafkaListenerContainerFactory`** — same factory but with
   `setBatchListener(true)`. Listeners get `List<ConsumerRecord<...>>` instead of one
   record at a time.
3. **`filteredKafkaListenerContainerFactory`** — adds a `RecordFilterStrategy` that
   drops records where `quantity == 0`. Filtered records are silently acked so the
   consumer advances past them.
4. **`manualAckListenerContainerFactory`** — uses `MANUAL_IMMEDIATE` ack mode, so the
   listener method takes an `Acknowledgment` parameter and must call `ack.acknowledge()`
   explicitly.

Each `@KafkaListener` picks its factory via `containerFactory="..."`.

#### What is a "listener container"?

It's the Spring-Kafka machinery that wraps a Kafka consumer client. On start it:
1. Creates a Kafka consumer with the factory's properties.
2. Subscribes to the topic(s) on the annotation.
3. In a loop: `poll()` records → deserialise → invoke your method → handle exceptions →
   commit offsets (according to ack-mode).

The `Concurrent` variant runs N such loops in parallel threads.

---

### 8.11 `OrderConsumer` & friends — listening to topics

```java
@KafkaListener(
        topics = "${app.kafka.topics.orders}",
        groupId = "order-persistence-group",
        containerFactory = "kafkaListenerContainerFactory"
)
public void persistOrder(@Payload OrderEvent event,
                         @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                         @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                         @Header(KafkaHeaders.OFFSET) long offset,
                         @Header(value = "source", required = false) String source) { ... }
```

Look at the method signature — that's a lot of useful Kafka knowledge in one snippet:

- `@Payload OrderEvent event` — the deserialised body. Spring picks it up from the
  argument type.
- `@Header(KafkaHeaders.RECEIVED_TOPIC)` — Spring exposes standard Kafka properties as
  headers. There are many: `RECEIVED_PARTITION`, `OFFSET`, `RECEIVED_KEY`,
  `RECEIVED_TIMESTAMP`, etc.
- `@Header(value = "source")` — our **own** custom header we set in the producer.

In the same file, **`auditOrder`** uses a *different* `groupId`. That means there are
**two consumer groups** for the same topic: `order-persistence-group` saves to DB,
`order-audit-group` logs. Kafka delivers every record to both groups. Add a third group
without touching the producer and you've extended the system.

**`InventoryConsumer`** is a third group. **Three listeners, three groups, one topic.**

---

### 8.12 Error handling, retries, and the Dead-Letter Topic

There are **two flavours of error handling** demonstrated. Both solve the same problem
("a record failed processing — what now?") with different tradeoffs.

#### Flavour A — `DefaultErrorHandler` (blocking retries)

Configured in `KafkaConsumerConfig.kafkaListenerContainerFactory`:

```java
DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
        kafkaTemplate, (rec, ex) -> new TopicPartition(dlt, rec.partition()));
DefaultErrorHandler eh = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3L));
factory.setCommonErrorHandler(eh);
```

What happens on listener exception:
1. Sleep 1 sec, retry. Up to 3 retries. **The partition is paused during retries** —
   no other records on that partition are processed until this one succeeds or exhausts.
2. After 3 failed retries, the `DeadLetterPublishingRecoverer` re-publishes the record
   to `<topic>.DLT` with rich diagnostic headers (`kafka_dlt-exception-message`,
   `kafka_dlt-original-topic`, etc.).
3. Offset is committed → the partition resumes.

**Tradeoff**: simple, in-order, but blocks the partition. Bad if retries take long.

#### Flavour B — `@RetryableTopic` (non-blocking retries)

Used on `RetryableConsumer`:
```java
@RetryableTopic(
        attempts = "4",
        backoff = @Backoff(delay = 1000, multiplier = 2.0),
        dltStrategy = DltStrategy.FAIL_ON_ERROR
)
@KafkaListener(topics = "${app.kafka.topics.retryable}", ...)
public void onRetryable(OrderEvent event) { ... }

@DltHandler
public void onDlt(OrderEvent event) { ... }
```

What happens on exception:
1. The framework re-publishes the record to an auto-created **retry topic**
   (`retryable-topic-retry-0`) with a delay header.
2. A consumer for that retry topic waits the delay, then re-invokes the listener.
3. If it fails again, it goes to `retryable-topic-retry-1` with a longer delay
   (exponential because `multiplier = 2.0`).
4. After all attempts are exhausted, the record lands on `retryable-topic-dlt` and the
   method annotated `@DltHandler` is called.

**Tradeoff**: doesn't block the partition (retries are on separate topics), but uses
more topics and breaks per-partition ordering for failed records.

`DltConsumer` is a regular consumer subscribed to `orders-topic.DLT` (Flavour A's DLT)
to demonstrate how you would handle DLT records: alert, save to a "needs human review"
table, etc.

---

### 8.13 Manual acknowledgment, batch, and filtered consumers

**`PaymentConsumer`** receives a `PaymentEvent` and an `Acknowledgment ack`:
```java
public void onPayment(PaymentEvent event, Acknowledgment ack) {
    try {
        // business processing
        ack.acknowledge();   // commit only on success
    } catch (Exception e) {
        // do not ack → Kafka re-delivers on next poll
    }
}
```
This is the **finest-grained at-least-once** pattern: the offset is committed only
when **your** code says "I'm done". A crash or unhandled exception means the record is
redelivered. (Note: redelivery may be a duplicate, so your processing must be idempotent
— see the glossary.)

**`BatchConsumer`** takes `List<ConsumerRecord<String, OrderEvent>>` because its factory
sets `setBatchListener(true)`. Inside one method invocation you might get 50 records.
Useful when downstream calls are way cheaper in bulk (e.g., a single bulk DB insert).

**`FilteredConsumer`** has a `RecordFilterStrategy` configured on its factory that drops
records matching a predicate before the listener method is called. Filtered records are
acked silently so the consumer keeps moving.

---

### 8.14 Transactions — exactly-once writes

```java
@Transactional("kafkaTransactionManager")
public void sendInTransaction(OrderEvent event) {
    txKafkaTemplate.send(txTopic, event.getOrderId(), event);
    txKafkaTemplate.send(txTopic, audit.getOrderId(), audit);
}
```

Combined with:

- A producer factory that has `setTransactionIdPrefix("tx-order-")`.
- A `KafkaTransactionManager` bean.
- Consumer property `isolation.level=read_committed`.

…you get exactly-once delivery between this producer and a read-committed consumer:

- Both sends inside the method either become visible together or neither does.
- If the method throws, the transaction is **aborted**; the records are written to the
  partition but tagged "aborted", and `read_committed` consumers skip them.

This is one of Kafka's most powerful features and one of the trickiest to operate. In
production, the trio "transactional producer + read_committed consumer + idempotent
sink" is what gives you exactly-once.

---

### 8.15 Avro + Schema Registry — typed events

**Why Avro?** JSON is great for humans but sloppy for evolving schemas. With Avro:
- The schema is a separate, machine-readable file (`OrderAvro.avsc`).
- The producer registers the schema in the **Schema Registry** on first send and gets
  back an integer ID.
- Each message on the wire is `[1-byte magic] [4-byte schema ID] [Avro-encoded bytes]`.
  No field names in the payload → smaller and faster than JSON.
- The consumer fetches the schema by ID and decodes the bytes.
- Schema evolution (adding optional fields, etc.) is validated by the registry, so
  consumers running older code can still read newer messages and vice versa, depending
  on compatibility rules.

**In this project:**

1. `src/main/avro/OrderAvro.avsc` — the schema (a JSON file describing the shape).
2. The `avro-maven-plugin` generates `com.learning.kafka.avro.OrderAvro` at build time.
3. `AvroKafkaConfig` defines a separate producer factory and consumer factory wired
   with `KafkaAvroSerializer`/`KafkaAvroDeserializer` and the registry URL.
4. `AvroOrderProducer` builds `OrderAvro` instances and sends with the
   `avroKafkaTemplate`.
5. `AvroOrderConsumer` listens with `containerFactory = "avroKafkaListenerContainerFactory"`
   and receives the generated class directly because the consumer is configured with
   `SPECIFIC_AVRO_READER=true`.

If you POST to `/api/orders/avro` and then `curl http://localhost:8081/subjects`, you'll
see the schema appear in the registry.

---

### 8.16 Request-Reply — synchronous RPC over Kafka

Two topics (`reply-request-topic` and `reply-response-topic`) are used as a request and
response channel. The flow:

1. `ReplyingOrderProducer.sendAndReceive(message)` calls
   `replyingKafkaTemplate.sendAndReceive(record)`.
2. Spring writes a header `kafka_replyTopic` with the reply topic name and a
   `kafka_correlationId` (UUID).
3. The record is sent to `reply-request-topic`.
4. On the server side, `RequestReplyConsumer.handle(message)` is invoked. The method
   is annotated `@SendTo`, which tells Spring "the return value is your response".
5. Spring publishes the return value to the topic in the `kafka_replyTopic` header,
   copying the correlation ID.
6. The `ReplyingKafkaTemplate` on the client side has a listener container subscribed
   to `reply-response-topic`. When it sees a record with the matching correlation ID,
   it completes the `RequestReplyFuture`.
7. The caller `.get()` unwraps the response.

You get a future-based API that looks synchronous, transported over Kafka. Useful for
intra-system RPC when you want all the operational benefits of Kafka (audit, replay)
even for request-style calls.

`ReplyingController` exposes this over HTTP at `/api/reply?message=hello`.

---

### 8.17 Kafka Streams — real-time aggregation

Kafka Streams turns the broker into a stream processor. The application reads from a
topic, transforms records, and writes to another topic — and Streams handles parallelism,
state stores, fault tolerance.

In `OrderStreamProcessor.buildPipeline(StreamsBuilder builder)`:

```java
KStream<String, OrderEvent> orders = builder.stream(inputTopic, Consumed.with(...));

KTable<String, BigDecimal> spendPerCustomer = orders
        .map((k, v) -> KeyValue.pair(v.getCustomerId(), v))   // re-key by customer
        .groupByKey(Grouped.with(...))
        .aggregate(
                () -> BigDecimal.ZERO,
                (customer, order, total) -> total.add(order.getAmount()),
                Materialized.as(Stores.persistentKeyValueStore("spend-per-customer-store"))
        );

spendPerCustomer.toStream().to(outputTopic, Produced.with(...));
```

What this means:

1. **`builder.stream(...)`** — read each new record from the input topic as it arrives.
2. **`.map(...)`** — produce a new key/value pair. Here we re-key from `orderId` to
   `customerId` so the next operation groups by customer.
3. **`.groupByKey()`** — partition the stream by key (Streams may need to repartition
   internally, creating a hidden topic).
4. **`.aggregate(...)`** — for each key, maintain an accumulator. Every time a new
   record arrives with that key, the accumulator is updated and stored in a local
   **state store** (RocksDB on disk), with an internal **changelog topic** backing it
   so it can be rebuilt on restart. **This is stateful streaming, and Kafka handles
   the durability for you.**
5. **`.toStream().to(outputTopic)`** — every change to the KTable is also written to
   `streams-output-topic` so other services can consume the running totals.

To exercise it: POST a few orders to `/api/orders/streams` with the same `customerId`
and watch `streams-output-topic` in Kafka UI.

**`@EnableKafkaStreams`** on the main app + a method that injects `StreamsBuilder` is
all it takes — Spring Boot starts the topology for you.

---

### 8.18 JPA, H2, REST and OpenAPI — the supporting cast

- **`OrderRepository extends JpaRepository<OrderEntity, String>`** — that one line is
  Spring Data JPA's magic. At startup, Spring generates an implementation with `save`,
  `findById`, `findAll`, `delete`, etc. Zero boilerplate.
- **H2** — an in-memory SQL database that lives inside the JVM. Great for demos because
  there's nothing to install. Visit /h2-console with JDBC URL `jdbc:h2:mem:learndb`.
- **`OrderService`** — service layer. Wraps repository calls and is marked
  `@Transactional` so DB writes happen inside a JDBC transaction.
- **`OrderController`** — REST entry points. Lombok's `@RequiredArgsConstructor`
  generates a constructor with `OrderProducer`, `PaymentProducer`, etc. as parameters,
  and Spring injects them.
- **Bean validation** — `@Valid @RequestBody CreateOrderRequest` triggers JSR-380
  validation (`@NotBlank`, `@Positive`). On violation, `GlobalExceptionHandler` returns
  a 400 with the field errors.
- **`@Operation`/`@Tag`** — Springdoc OpenAPI annotations. Springdoc scans them and
  serves the live Swagger UI at /swagger-ui.html. Try requests right from the page.

---

### 8.19 `TransactionManagerConfig` — the one quirky fix

When you add a `KafkaTransactionManager`, Spring Boot's automatic `JpaTransactionManager`
creation is suppressed (its `@ConditionalOnMissingBean(PlatformTransactionManager.class)`
sees the Kafka one and stays quiet). Without a JPA transaction manager, `@Transactional`
on `OrderService` fails at runtime.

The fix is one bean:

```java
@Bean
@Primary
public PlatformTransactionManager transactionManager(EntityManagerFactory emf) {
    return new JpaTransactionManager(emf);
}
```

Now we have both: the default `transactionManager` is the JPA one (`@Primary`), and the
Kafka one is referenced by qualifier (`@Transactional("kafkaTransactionManager")`).

This is the one piece of "magic" you would not have discovered by accident — it took a
test failure to surface it. Worth knowing about whenever you add a non-JDBC
`PlatformTransactionManager`.

---

### 8.20 The tests

**`OrderFlowIntegrationTest`** — boots the entire Spring application with an
**`@EmbeddedKafka`** annotation that starts an in-process Kafka broker on a random port.
The test:

1. Tells Spring (via `application-test.yml`) to point `spring.kafka.bootstrap-servers`
   at `${spring.embedded.kafka.brokers}`, which the annotation sets automatically.
2. Lists all the topics so the broker has them ready before listeners try to subscribe.
3. POSTs to `/api/orders` via MockMvc.
4. Uses **Awaitility** (`await().atMost(10, SECONDS).untilAsserted(...)`) to wait until
   the consumer side has written the row to H2 — because the consume step is async.

**`PartitionerTest`** — a plain JUnit test. No Spring. Constructs a fake `Cluster` and
verifies the routing rules. Fast feedback for pure logic.

The combination is intentional: **fast unit tests where possible, integration tests
only where you need real Kafka semantics.**

---

## 9. How Spring Boot wires everything together

Sequence on startup (simplified):

1. `main()` calls `SpringApplication.run(KafkaLearningApplication.class)`.
2. Spring creates an `ApplicationContext` (a registry of beans).
3. **Auto-configuration kicks in**. Because `spring-kafka` is on the classpath and
   `spring.kafka.*` properties are present, Spring Boot creates:
   - A `KafkaAdmin` bean (using bootstrap-servers).
   - A `DefaultKafkaProducerFactory` (using `spring.kafka.producer.*`).
   - A `KafkaTemplate` from that factory.
   - A `DefaultKafkaConsumerFactory`.
   - A `ConcurrentKafkaListenerContainerFactory`.

4. **Our `@Configuration` classes run** (because of `@ComponentScan` in
   `@SpringBootApplication`). Beans we explicitly declare (like
   `kafkaListenerContainerFactory` in `KafkaConsumerConfig`) **override** the
   auto-configured ones because they share the same bean name.

5. `KafkaAdmin` reads every `NewTopic` bean and reconciles topics with the broker.

6. The application context starts up listener containers. Each `@KafkaListener` method
   becomes a `MethodKafkaListenerEndpoint` registered with the
   `KafkaListenerEndpointRegistry`, which uses the named `containerFactory` to build a
   `ConcurrentMessageListenerContainer`. The container starts:
   - Spawns `concurrency` threads.
   - Each thread creates a Kafka consumer client.
   - Subscribes to the topics.
   - Begins polling in a loop.

7. Kafka Streams is started by `StreamsBuilderFactoryBean`. The framework calls every
   bean method that takes a `StreamsBuilder` parameter — that's how
   `OrderStreamProcessor.buildPipeline` runs. The resulting topology becomes a
   `KafkaStreams` instance and is started.

8. Tomcat starts at port 8090. The DispatcherServlet is ready. The HTTP server is open
   for traffic.

When a request arrives:

1. Tomcat hands it to Spring's `DispatcherServlet`.
2. `DispatcherServlet` matches the URL/method to a handler (your controller method).
3. Argument resolvers turn JSON body into `CreateOrderRequest`, headers into method args.
4. Your method runs.
5. The return value is serialised back to JSON by Jackson and written to the response.

On shutdown (Ctrl-C):

1. JVM shutdown hook runs.
2. Spring fires `ContextClosedEvent`.
3. Listener containers stop polling, commit pending offsets, close.
4. Streams topology stops.
5. Kafka clients close their connections.
6. Tomcat stops.

You wrote essentially none of this lifecycle code. That's what "Spring manages everything"
means in concrete terms.

---

## 10. Mental models that will make Kafka click

A few models I find useful — keep them in mind whenever you read Kafka code:

**1. Kafka is a log, not a queue.**
A queue forgets a message once it's consumed. Kafka *never* deletes a message just
because someone read it. It's just a log; consumers track their own positions. That's
why two groups can read the same data independently, and why you can rewind.

**2. Ordering is per partition.**
Records on partition 0 are strictly ordered. Records on partition 1 are strictly
ordered. But there's no global order across partitions. If you need strict ordering of
all events for one entity, route them all to the same partition (use the entity's id
as the key).

**3. Consumer groups are units of parallelism.**
- One group, one partition → one consumer instance does all the work.
- One group, N partitions → up to N consumers in the group share work, one each.
- More consumers than partitions → extras sit idle.
- Two groups → each gets a full copy of the data, independently.

**4. The producer doesn't know who consumes; the consumer doesn't know who produced.**
This is the **decoupling** Kafka gives you. Both sides only know the topic.

**5. At-least-once is the default; exactly-once is achievable.**
Without transactions, you might process the same record twice on a crash. Design
your consumers to be **idempotent** — applying the same record twice should be safe.
For "real" exactly-once, you also need transactions + read_committed + idempotent sinks.

**6. Errors don't disappear; they move.**
Failed records go to a DLT or retry topic. The system stays moving. You decide later
whether to reprocess them.

**7. Schemas matter more than you think.**
Even in JSON, an unexpected null or a renamed field will crash consumers. With Avro +
Schema Registry, evolution is contractual.

---

## 11. Glossary — every term in this guide, A→Z

**Ack-mode** — how Spring's listener container commits offsets. Common values: `RECORD`,
`BATCH`, `MANUAL_IMMEDIATE`.

**acks** (producer) — durability setting. `acks=all` waits for every in-sync replica to
confirm before returning success.

**Application context (Spring)** — the registry of beans Spring builds at startup.

**Auto-offset-reset** — what a fresh consumer does when no offset is committed yet.
`earliest` reads from the beginning; `latest` only sees new records.

**Avro** — a binary serialisation format that pairs a schema with each value.

**Bean** — an object whose lifecycle is managed by Spring.

**Bootstrap servers** — the initial broker addresses a Kafka client connects to.

**Broker** — a single Kafka server process.

**Changelog topic** — an internal topic Kafka Streams uses to back a state store, so it
can be rebuilt after a crash.

**Commit (offset)** — telling Kafka "I've processed up to here". On restart, the
consumer resumes from the last commit.

**Consumer group** — a set of consumers that share work for a topic. One partition is
assigned to exactly one consumer in the group.

**Correlation ID** — an identifier that ties a request to its response, used by
ReplyingKafkaTemplate.

**Dead-Letter Topic (DLT)** — a topic where unprocessable records are parked.

**Dependency Injection (DI)** — Spring's mechanism of passing collaborators into your
class via the constructor instead of you instantiating them.

**Deserializer** — converts bytes back into a Java object.

**ErrorHandlingDeserializer** — Spring's wrapper that turns deserialisation errors into
recoverable events instead of consumer-thread crashes.

**Idempotence (producer)** — producer-side dedupe of retries.

**Idempotent processing** — your consumer code can safely process the same record twice
without bad effects.

**In-sync replica (ISR)** — a follower replica that's caught up to the leader.

**Kafka Streams** — a Java library for stream processing.

**Key (record)** — the optional label on a record; determines partition routing.

**KStream** — an abstraction for an unbounded record stream in Kafka Streams.

**KTable** — an abstraction for a changelog-backed view of latest values per key.

**Leader (partition)** — the replica that accepts writes for a partition.

**Listener container** — Spring's wrapper around a Kafka consumer, polling and
dispatching to your method.

**Offset** — the position of a record within a partition.

**Partition** — a parallel shard of a topic.

**Partitioner** — code on the producer that decides which partition a record goes to.

**Producer** — application that writes to Kafka.

**ProducerFactory** — Spring's factory that produces Kafka producer instances based on
configured properties.

**Read-committed** — consumer setting that hides records from aborted transactions.

**RecordFilterStrategy** — a Spring-Kafka hook to drop records before they reach the
listener method.

**Replica** — a copy of a partition on another broker.

**ReplyingKafkaTemplate** — a Spring helper that pairs a producer with a reply-topic
listener to provide a `sendAndReceive` API.

**Retention** — how long Kafka keeps records before deletion.

**Retry topic** — an auto-created topic that `@RetryableTopic` uses to delay and retry
failed records.

**Schema Registry** — a separate service that stores Avro schemas and assigns IDs.

**SerDe** — a (serializer, deserializer) pair used by Kafka Streams.

**Serializer** — converts a Java object into bytes for the wire.

**State store** — local key-value storage (RocksDB) used by stateful Streams operations.

**Topic** — a named, partitioned, append-only log.

**Transaction (Kafka)** — a group of writes that become visible atomically.

**Transactional id (prefix)** — a string Kafka uses to identify a transactional
producer instance for fencing.

**Trusted packages** — security setting for `JsonDeserializer`; classes must be in a
listed package.

**Zookeeper** — the legacy coordination service Kafka uses up to and including the
broker version in our docker-compose.

---

## Final words

When you're stuck, fall back to this:

1. **What topic is this?** (Look up its `@Value` reference.)
2. **What producer wrote it?** (`Ctrl-F` for `.send(topicName`.)
3. **What container factory is the consumer using?** (Look at `containerFactory=` on
   the `@KafkaListener`.)
4. **What's the group?** (`groupId=`.)
5. **What happens on error?** (Find the factory in `KafkaConsumerConfig` — does it
   have an error handler? Or is there a `@RetryableTopic`?)

Those five questions take you from any line of code to a complete understanding of its
Kafka behaviour.

Happy learning. The application is small enough to read end-to-end in an afternoon, and
once you understand it, you'll recognise the same patterns in every production
Spring + Kafka system you'll ever touch.
