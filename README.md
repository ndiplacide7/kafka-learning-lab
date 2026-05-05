# Kafka Learning Lab

> A hands-on Spring Boot project to learn Apache Kafka through a real-world
> Order Processing System — with working code, visual explanations, and guided experiments.

---

## Table of Contents

1. [What is Kafka?](#what-is-kafka)
2. [Key Concepts Visualized](#key-concepts-visualized)
3. [Project Architecture](#project-architecture)
4. [Prerequisites](#prerequisites)
5. [Quick Start](#quick-start)
6. [Project Structure](#project-structure)
7. [Guided Experiments](#guided-experiments)
8. [Understanding the Code](#understanding-the-code)
9. [Kafka UI Walkthrough](#kafka-ui-walkthrough)
10. [Common Pitfalls](#common-pitfalls)
11. [What to Learn Next](#what-to-learn-next)

---

## What is Kafka?

Imagine a **busy newspaper publishing company**:

```
Reporters (Producers)
    → file stories to the Editor's Desk (Kafka Broker)
    → the desk organizes stories by section: Sports, Business, Tech (Topics)
    → multiple printing presses run in parallel (Partitions)

Subscribers (Consumers)
    → pick up papers from their assigned printing press
    → the company keeps all past editions for a while (Retention)
    → if a subscriber misses a day, they pick up where they left off (Offsets)
```

**Traditional Message Queues (RabbitMQ, SQS)** are like a **post office**:
- One letter → delivered to ONE recipient → letter is gone.

**Apache Kafka** is like a **public announcement board**:
- One message → ALL interested parties read it → message stays for a configurable period.
- The warehouse team reads it. The notification team reads it. The analytics team reads it.
- All from the same source, independently.

This makes Kafka ideal for **event-driven architectures** where multiple systems
need to react to the same events.

---

## Key Concepts Visualized

### 1. Topic & Partitions

```
orders TOPIC (3 partitions)
┌──────────────────────────────────────────────────────────────┐
│                                                              │
│  Partition 0: [order#1]──[order#4]──[order#7]──[order#10]   │
│               offset:0   offset:1   offset:2   offset:3  ▶  │
│                                                              │
│  Partition 1: [order#2]──[order#5]──[order#8]──[order#11]   │
│               offset:0   offset:1   offset:2   offset:3  ▶  │
│                                                              │
│  Partition 2: [order#3]──[order#6]──[order#9]──[order#12]   │
│               offset:0   offset:1   offset:2   offset:3  ▶  │
│                                                              │
└──────────────────────────────────────────────────────────────┘
```

- **Topic** = a named category/channel (`orders`, `payments`, `user-events`)
- **Partition** = how a topic is split for parallelism; more partitions → more throughput
- **Offset** = the position of a message inside a partition (like a page number)
- Messages within a partition are **always in order** — across partitions, no guarantee

### 2. Message Keys & Partition Routing

```
Producer sends order for CUST-001
   → hash("CUST-001") % 3 partitions = Partition 0

All orders from CUST-001 → always Partition 0 → always in order!
All orders from CUST-002 → always Partition 1 → always in order!
All orders from CUST-003 → always Partition 2 → always in order!
```

Same key → same partition → guaranteed ordering per key.

### 3. Consumer Groups

```
                   orders topic
                 ┌─────────────┐
                 │ Partition 0 │──────────────┐
                 │ Partition 1 │───────────┐  │
                 │ Partition 2 │────────┐  │  │
                 └─────────────┘        │  │  │
                                        ▼  ▼  ▼
                 Group: warehouse-service
                 ┌──────────────────────────────────────────┐
                 │  Thread-0 (P0)  │ Thread-1 (P1)  │ Thread-2 (P2) │
                 │  CUST-001 orders│ CUST-002 orders│ CUST-003 orders│
                 └──────────────────────────────────────────┘

                 Group: notification-service  (SAME messages, independently!)
                 ┌──────────────────────────────────────────┐
                 │  Thread-0 (P0)  │ Thread-1 (P1)  │ Thread-2 (P2) │
                 │  sends emails   │ sends emails   │ sends emails   │
                 └──────────────────────────────────────────┘
```

Two groups → both receive ALL messages → completely independent.

### 4. Offset Tracking

```
Partition 0:  [msg0][msg1][msg2][msg3][msg4][msg5]...
                                   ↑
                    warehouse offset = 3   (next to read: msg3)

                              ↑
               notification offset = 2    (a bit behind — that's fine!)
```

If the warehouse service crashes and restarts, it resumes at offset 3.

### 5. Dead Letter Topic

```
Normal flow:
  orders topic → WarehouseConsumer → processes → ack ✓

Failure flow:
  orders topic → WarehouseConsumer → fails
                                       ↓
                                   retry 1 (wait 2s) → fails
                                       ↓
                                   retry 2 (wait 2s) → fails
                                       ↓
                                   retry 3 (wait 2s) → fails
                                       ↓
                              → orders.DLT  (investigate here)
```

The message is **never lost** — it's safely stored in the DLT for investigation.

---

## Project Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                    Your Machine (Host)                       │
│                                                             │
│   curl / Postman / Browser                                  │
│        │                                                    │
│        ▼                                                    │
│   OrderController  (REST API :8080)                         │
│        │                                                    │
│        ▼                                                    │
│   OrderService     (business logic)                         │
│        │                                                    │
│        ▼                                                    │
│   OrderProducer    (Kafka producer)                         │
│        │                                                    │
└────────┼────────────────────────────────────────────────────┘
         │ localhost:9094
┌────────┼────────────────────────────────────────────────────┐
│        ▼               Docker Network                       │
│   ┌──────────────────────────────────────┐                  │
│   │        KAFKA BROKER  (KRaft)         │                  │
│   │   orders (3p) │ orders.DLT │ notif.  │                  │
│   └───────────┬───────────────────┬──────┘                  │
│               │                   │                         │
│               ▼                   ▼                         │
│   WarehouseConsumer          DLT Consumer                   │
│   NotificationConsumer                                      │
│                                                             │
│   Kafka UI  :8085   (visual dashboard)                      │
└─────────────────────────────────────────────────────────────┘
```

### Why Docker Compose?

Kafka infrastructure (broker + UI) runs in Docker so you do not need to install
anything beyond Docker. The Spring Boot app runs locally so you can:
- See logs directly in your terminal
- Use hot reload with DevTools
- Modify code and restart quickly

### Why KRaft Mode? (No Zookeeper)

Before Kafka 3.3, Kafka required ZooKeeper — a separate service to manage cluster
metadata. KRaft (Kafka Raft) is Kafka's built-in consensus mechanism, making
ZooKeeper unnecessary. One less service to run, faster startup, simpler setup.

---

## Prerequisites

| Tool         | Version | Check command            |
|--------------|---------|--------------------------|
| Java (JDK)   | 21+     | `java -version`          |
| Maven        | 3.8+    | `mvn -version`           |
| Docker       | 24+     | `docker -version`        |
| Docker Compose | v2+   | `docker compose version` |

> **Apple Silicon (M1/M2/M3/M4)**: all tools work natively on arm64.
> The `bitnami/kafka` image is multi-arch.

---

## Quick Start

### Step 1 — Clone the repository

```bash
git clone <repo-url>
cd kafka-learning-lab
```

### Step 2 — Start Kafka with Docker Compose

```bash
docker compose up -d
```

This starts:
- `kafka-learning-lab` — the Kafka broker (KRaft mode, no ZooKeeper)
- `kafka-ui` — the visual dashboard at http://localhost:8085

Wait ~15–20 seconds for Kafka to initialize, then verify:

```bash
docker compose ps
# Both containers should show Status "running" / "healthy"

# Optional: stream Kafka startup logs
docker compose logs -f kafka
# Press Ctrl+C to stop following
```

### Step 3 — Build and run the Spring Boot app

```bash
mvn spring-boot:run
```

You will see the startup banner:

```
╔══════════════════════════════════════════════════════╗
║         Kafka Learning Lab is running!               ║
║                                                      ║
║   App:      http://localhost:8080                    ║
║   Kafka UI: http://localhost:8085                    ║
║   Health:   http://localhost:8080/actuator/health    ║
╚══════════════════════════════════════════════════════╝
```

### Step 4 — Open Kafka UI

Visit **http://localhost:8085** — you should see the `kafka-learning-lab` cluster
with three topics: `orders`, `order-notifications`, `orders.DLT`.

### Step 5 — Send your first order

```bash
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-001&product=Laptop"
```

Then watch:
- **Terminal logs** → producer prints the partition and offset; both consumers process the message
- **Kafka UI** → browse the message in the `orders` topic

---

## Project Structure

```
kafka-learning-lab/
│
├── docker-compose.yml                     # Kafka broker + Kafka UI infrastructure
├── pom.xml                                # Maven dependencies
├── test-commands.sh                       # Runnable experiment script
│
└── src/
    ├── main/
    │   ├── java/com/kafkalab/
    │   │   ├── KafkaLearningLabApplication.java   # Spring Boot entry point
    │   │   │
    │   │   ├── config/
    │   │   │   ├── KafkaTopicConfig.java           # Topic definitions (partitions, retention)
    │   │   │   └── KafkaConsumerConfig.java        # Consumer factory + error handler
    │   │   │
    │   │   ├── model/
    │   │   │   ├── Order.java                      # Kafka message payload + validation
    │   │   │   └── OrderStatus.java                # Order lifecycle states (enum)
    │   │   │
    │   │   ├── producer/
    │   │   │   └── OrderProducer.java              # Async, sync, and explicit-partition sends
    │   │   │
    │   │   ├── consumer/
    │   │   │   ├── WarehouseConsumer.java          # Group 1: inventory processing + DLT handler
    │   │   │   └── NotificationConsumer.java       # Group 2: email/SMS simulation
    │   │   │
    │   │   ├── service/
    │   │   │   └── OrderService.java               # Business logic + in-memory stats
    │   │   │
    │   │   ├── controller/
    │   │   │   └── OrderController.java            # REST API endpoints
    │   │   │
    │   │   └── exception/
    │   │       ├── OrderProcessingException.java   # Domain exception for failed processing
    │   │       └── GlobalExceptionHandler.java     # Centralized @RestControllerAdvice
    │   │
    │   └── resources/
    │       └── application.yml                     # All configuration (heavily commented)
    │
    └── test/
        └── java/com/kafkalab/
            └── KafkaLearningLabApplicationTests.java  # Context smoke test (EmbeddedKafka)
```

---

## Guided Experiments

Run these experiments in order — each one teaches a specific Kafka concept.

Use the included script to run all of them automatically:

```bash
chmod +x test-commands.sh
./test-commands.sh
```

Or run them individually below.

---

### Experiment 1 — Basic Message Flow

**Goal**: Understand how a message travels from producer to consumer.

```bash
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-001&product=MacBook"
```

**What to observe in the logs**:
```
Sending order [abc-123] for customer [CUST-001] to topic [orders]
Order [abc-123] delivered — topic=[orders] partition=[1] offset=[0]
[WAREHOUSE] Received order at 10:30:15
  From: topic=orders, partition=1, offset=0
  Key (customerId): CUST-001
[WAREHOUSE] Order [abc-123] processed and acknowledged
[NOTIFICATION] Processing order event — partition=1, offset=0
[NOTIFICATION] Notifications sent for order [abc-123]
```

**Key observations**:
- The same partition number appears in both the producer and consumer logs
- Both consumers (Warehouse + Notification) received the same message
- The offset starts at 0 and increments with each new message

---

### Experiment 2 — Partition Routing (Keys in Action)

**Goal**: See how the message key determines which partition receives the message.

```bash
# Same customer = same partition (run 3 times and compare the partition numbers)
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-001"
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-001"
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-001"
```

All three will show the **same partition number**. The offset increments: 0, 1, 2.

Now try different customers:
```bash
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-001"
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-002"
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-003"
```

Different customers likely land on different partitions.

Check: **Kafka UI → Topics → orders → Messages**, filter by partition.

---

### Experiment 3 — Burst Mode (Observe Parallelism)

**Goal**: See 3 consumer threads processing messages in parallel across 3 partitions.

```bash
curl -X POST "http://localhost:8080/api/orders/burst?count=9&customerId=CUST-BURST"
```

In the logs you will see all 3 warehouse threads working simultaneously:
```
[warehouse-service-0-C-1] [WAREHOUSE] Received order — partition=0
[warehouse-service-0-C-2] [WAREHOUSE] Received order — partition=1
[warehouse-service-0-C-3] [WAREHOUSE] Received order — partition=2
```

The thread names reveal which partition each thread owns — horizontal scaling in action.

---

### Experiment 4 — Consumer Groups (Independent Processing)

**Goal**: Confirm that two consumer groups are truly independent.

```bash
curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-MULTI"
```

Both consumers react to the same message:
```
[WAREHOUSE] Order processed
[NOTIFICATION] Notifications sent
```

One producer, one topic, two independent consumer groups — the fan-out pattern.

---

### Experiment 5 — Dead Letter Topic (Failure Handling)

**Goal**: Watch a message fail, retry, then land in the Dead Letter Topic.

```bash
curl -X POST "http://localhost:8080/api/orders/fail"
```

Watch the retry sequence in the logs (~8 seconds total):
```
[WAREHOUSE] Failed to process order [xxx]: Simulated failure...
  (Spring Kafka waits 2 seconds)
[WAREHOUSE] Failed to process order [xxx]: Simulated failure...   ← retry 1
  (Spring Kafka waits 2 seconds)
[WAREHOUSE] Failed to process order [xxx]: Simulated failure...   ← retry 2
  (Spring Kafka waits 2 seconds)
Message permanently failed — routing to DLT.                      ← retry 3 exhausted

[DLT] Dead letter message received — order [xxx]
  kafka_dlt-exception-message: Simulated failure: ...
```

Check: **Kafka UI → Topics → orders.DLT → Messages**

---

### Experiment 6 — Synchronous vs Asynchronous Send

**Goal**: Understand the latency vs. safety trade-off.

```bash
# Async: returns immediately; broker confirm happens in background
time curl -X POST "http://localhost:8080/api/orders/quick?customerId=CUST-ASYNC"

# Sync: waits for broker confirmation before returning
time curl -X POST "http://localhost:8080/api/orders/sync?customerId=CUST-SYNC"
```

The sync response will be slightly slower. Use async for high throughput and
sync for critical operations (financial events, compliance records).

---

### Experiment 7 — Consumer Restart (Offset Recovery)

**Goal**: See that consumers resume from their last offset after a restart.

1. Send 5 orders
2. Stop the Spring Boot app (`Ctrl+C`)
3. Send 5 more orders — these queue up inside Kafka while the app is down
4. Restart the app (`mvn spring-boot:run`)

The consumers immediately process all 5 queued messages. Kafka held them,
waiting for the consumer group to come back online.

---

## Understanding the Code

### Message Flow Through the Stack

```java
// 1. Controller receives HTTP request
@PostMapping("/quick")
public ResponseEntity<?> placeQuickOrder(@RequestParam String customerId) {
    Order order = Order.newOrder(customerId, ...);
    orderService.placeOrder(order);
}

// 2. Service validates and calls the producer
public Order placeOrder(Order order) {
    validateOrder(order);
    orderProducer.sendOrder(order);
}

// 3. Producer sends to Kafka with customerId as the KEY
public void sendOrder(Order order) {
    ProducerRecord<String, Order> record = new ProducerRecord<>(
        "orders",              // topic
        order.getCustomerId(), // KEY → determines partition
        order                  // VALUE → serialized to JSON
    );
    kafkaTemplate.send(record);
}

// 4. Consumer receives the message
@KafkaListener(topics = "orders", groupId = "warehouse-service")
public void processOrder(Order order, Acknowledgment ack) {
    // ... process ...
    ack.acknowledge(); // Tell Kafka: "I am done with this message"
}
```

### Why `ack.acknowledge()` Matters

```
Without manual ack (auto-commit every 5s):
  Message received → process fails at 3s → auto-commit fires at 5s
  Result: Kafka thinks it is done — message LOST

With manual ack:
  Message received → process fails → no ack → Spring Kafka retries
  Result: Message is reprocessed — no data loss
```

### The Error Handler Chain

```java
// In KafkaConsumerConfig:
FixedBackOff backOff = new FixedBackOff(2000L, 3L);
// 2000 ms between retries, 3 total attempts

DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, backOff);
// recoverer = DeadLetterPublishingRecoverer → sends to orders.DLT after all retries fail
```

---

## Kafka UI Walkthrough

Visit **http://localhost:8085** and explore:

**Topics page**
- Three topics: `orders`, `order-notifications`, `orders.DLT`
- Click any topic → see partition count, replication factor, message count

**Messages tab (inside a topic)**
- Browse messages in real-time
- Filter by partition to see which customer lands where
- Click a message to view the full JSON payload, headers, offset, and timestamp

**Consumers tab**
- Consumer groups: `warehouse-service`, `notification-service`
- Check **LAG** per partition:
  - LAG = 0 → consumer is caught up ✓
  - LAG > 0 → consumer is falling behind; investigate throughput

---

## Common Pitfalls

### "Connection refused" to Kafka

```
Caused by: org.apache.kafka.common.errors.TimeoutException
```

**Fix**: Kafka is not ready yet. Wait 15–20 seconds after `docker compose up -d`.
```bash
docker compose ps   # check both containers show "healthy"
```

### Consumer not receiving messages

**Cause**: `auto-offset-reset: latest` — consumer only sees NEW messages after joining.  
**Fix**: Our config uses `earliest`. If you changed it, restart the app to re-read from offset 0.

### "Unknown magic byte" deserialization error

**Cause**: Mismatch between producer and consumer serializer config.  
**Fix**: Ensure `spring.json.add.type.headers: false` on the producer and
`spring.json.use.type.headers: false` on the consumer — they must match.

### Kafka UI shows `orders.DLT` does not exist yet

**Cause**: The DLT topic is created on app startup by Spring Boot's admin client.  
**Fix**: Start the Spring Boot app once — it creates all three topics automatically.

---

## What to Learn Next

### 1. Kafka Streams

Transform data in-flight rather than just producing and consuming:
```
orders → [filter high-value] → premium-orders → [join with customer] → enriched-orders
```

### 2. Exactly-Once Semantics

Guarantee each message is processed exactly once — no duplicates, no losses:
```java
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
```

### 3. Schema Registry (Avro)

Use typed schemas with backward/forward compatibility instead of raw JSON.
Avro schemas generate Java classes and enforce contract between producers and consumers.

### 4. Kafka Connect

Move data between Kafka and external systems without writing code:
- JDBC Source Connector: database table → Kafka topic
- S3 Sink Connector: Kafka topic → AWS S3

### 5. Consumer Rebalancing

When consumer instances are added or removed, Kafka rebalances partition ownership.
Understanding rebalancing prevents processing gaps during rolling deployments.

---

## Stop the Infrastructure

```bash
# Stop the Spring Boot app
Ctrl+C

# Stop containers (data is preserved in the kafka_data volume)
docker compose down

# Stop containers AND delete all data (start completely fresh)
docker compose down -v
```

---

## Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Spring Kafka Reference](https://docs.spring.io/spring-kafka/reference/)
- [Kafka: The Definitive Guide (free PDF)](https://www.confluent.io/resources/kafka-the-definitive-guide-v2/)
- [Kafka Visualized](https://softwaremill.com/kafka-visualisation/)

---

## License

MIT — use this freely for learning and sharing.

---

*Every line of code is explained. Break things, experiment, and enjoy Kafka.*
