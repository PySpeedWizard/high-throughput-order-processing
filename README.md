# High-Throughput Order Processing System

A backend system designed to demonstrate high-throughput order processing using **Java, Spring Boot, Apache Kafka, and PostgreSQL**. The project explores asynchronous event-driven processing, Kafka producer batching, consumer batch processing, and performance optimization through load testing.

## Architecture

![High-Throughput Order Processing System Architecture](docs/architecture.png)

### Order Lifecycle

1. **Order Creation:** Client sends an order request to the Spring Boot REST API.
2. **Initial Persistence:** `OrderService` saves the order to PostgreSQL (`orders` table).
3. **Event Publishing:** An `OrderCreatedEvent` is created from the saved order and published to Kafka's `orders` topic.
4. **Event Consumption:** Kafka consumer group `order-service-group` consumes events from the topic partitions.
5. **Order Processing:** `OrderProcessingService` handles the event and processing logic.
6. **Processing Persistence:** Processing status and details are stored in PostgreSQL (`order_processing` table).

## Tech Stack

| Technology | Purpose |
|---|---|
| Java 21 | Backend development |
| Spring Boot | Application framework |
| Spring Kafka | Kafka integration |
| Apache Kafka | Event streaming and asynchronous processing |
| PostgreSQL | Relational data persistence |
| Spring Data JPA / Hibernate | ORM and database access |
| Flyway | Database schema migrations |
| Docker Compose | Infrastructure management |
| k6 | Load testing |
| Spring Boot Actuator | Application health and metrics |
| Prometheus | Metrics collection |
| Grafana | Metrics visualization |

## Key Features

- RESTful API for order creation
- PostgreSQL persistence before Kafka event publishing
- Event-driven asynchronous order processing
- Kafka producer batching
- Configurable compression
- Idempotent Kafka producer configuration
- Kafka consumer group-based processing
- Batch listener acknowledgment
- PostgreSQL persistence for processing results
- Database schema management using Flyway
- Load testing using k6
- Application metrics and monitoring integration

## Kafka Configuration

### Current Configuration

| Configuration | Value |
|---|---|
| Topic | `orders` |
| Partitions | 3 |
| Consumer Group | `order-service-group` |
| Producer Batch Size | 32 KB |
| Producer Linger | 10 ms |
| Compression | `none` |
| Producer Acknowledgment | `acks=all` |
| Producer Idempotence | Enabled |
| Consumer Auto Commit | Disabled |
| Consumer Ack Mode | Batch |
| Consumer Concurrency | 3 |
| Consumer Max Poll Records | 100 |
| Consumer Max Poll Interval | 300000 ms |
| Partition Assignment | CooperativeStickyAssignor |
| Offset Reset | `earliest` |

The current producer configuration uses compression disabled based on the observed local k6 benchmark results. Compression settings remain subject to further performance evaluation.

## Performance Benchmark

Load testing was performed using k6 with 200 virtual users over 5 minutes.

### Original Benchmark Results

| Metric | Baseline Run 7 | Optimized Run 8 |
|---|---:|---:|
| Virtual Users | 200 | 200 |
| Duration | 5 minutes | 5 minutes |
| Total Requests | 1,613,301 | 1,800,323 |
| Throughput | 5,376.82 req/s | 6,000.36 req/s |
| Average Latency | 37.13 ms | 33.26 ms |
| p95 Latency | 78.87 ms | 66.15 ms |
| HTTP Failures | 0% | 0% |

### Performance Improvements

- Throughput increased by **11.60%**
- Average latency reduced by **10.42%**
- p95 latency reduced by **16.13%**
- **187,022 additional requests** processed during the benchmark

*Benchmark figures are based on the recorded test results.*

### Kafka Configuration Tuning Experiments — December 29, 2026

Additional experiments were conducted to evaluate the effect of Kafka producer and consumer configuration changes on API performance.

| Run | Experiment | Total Requests | Throughput | Avg Latency | p95 Latency | HTTP Failures |
|---|---|---:|---:|---:|---:|---:|
| Run 9 | Producer Tune A: `linger.ms=15`, `batch.size=65536` | 1,384,101 | 4,613.35 req/s | 43.28 ms | 88.64 ms | 0% |
| Run 10 | Consumer configuration verification: `max.poll.records=100` | 1,367,497 | 4,556.87 req/s | 43.74 ms | 89.32 ms | 0% |
| Run 11 | Consumer Tune: `max.poll.records=500` | 1,241,093 | 4,136.11 req/s | 48.27 ms | 96.62 ms | 0% |
| Run 12 | Producer Compression Tune: `compression.type=none`, `linger.ms=10` | 1,441,346 | 4,804.04 req/s | 41.56 ms | 83.65 ms | 0% |
| Run 13 | Producer Compression Tune: `compression.type=lz4`, `linger.ms=10` | 1,339,238 | 4,463.46 req/s | 44.73 ms | 92.60 ms | 0% |

All these reported experiments used:

- 200 virtual users
- 5-minute duration
- 0% HTTP failure rate
- 100% checks passed

### Observations from Kafka Tuning

- Increasing `max.poll.records` from 100 to 500 did not improve the observed HTTP performance.
- The producer batching experiment with `linger.ms=15` and `batch.size=65536` performed worse than the earlier configuration.
- In the comparable producer compression tests, `compression.type=none` achieved higher HTTP throughput than `lz4`.
- Run 12 achieved **4,804.04 req/s**, compared with **4,463.46 req/s** in Run 13.
- The producer compression comparison was performed with the same `linger.ms=10` and `batch.size=32768` values.

These results reflect the measured behavior of the local test environment and workload. They do not establish that the same configuration will perform better in every Kafka deployment.

**Important:** k6 measures HTTP API throughput and response latency. Kafka consumer processing throughput and end-to-end order completion require separate measurements, including consumer lag and database record validation.


## Reliability and Failure Handling

This project includes reliability mechanisms to handle duplicate processing and failed Kafka events.

### Idempotent Database Upserting

PostgreSQL upsert logic is implemented using `ON CONFLICT (order_id) DO UPDATE`.

This helps prevent duplicate records when the same order event is processed more than once. Instead of inserting a duplicate row, the existing record is updated based on the `order_id`.

**Implementation:**
- Uses PostgreSQL `ON CONFLICT (order_id) DO UPDATE`.
- Supports idempotent database writes for repeated order events.
- Helps handle duplicate event processing during retries or reprocessing.

### Dead Letter Topic (DLT)

A `DefaultErrorHandler` with a `DeadLetterPublishingRecoverer` is configured for consumer failures.

- Backoff: 2-second interval, 3 retry attempts.
- Records that still fail are published to `orders-dlt`.

**Current limitations (work in progress):**
- `ErrorHandlingDeserializer` is not configured yet, so malformed messages are not routed to the DLT.
- The batch listener does not yet identify the failed record with `BatchListenerFailedException`, so one failure can affect the whole batch.

### Reliability Testing

- Tested DLT handling with a simulated consumer exception and confirmed in Kafka UI that the test order reached `orders-dlt`.
- Tested the idempotent database upsert: `order_id` is the conflict key, so repeated processing does not create duplicate rows.

## Project Structure

```text
high-throughput-order-processing/
├── docs/
├── infrastructure/
│   ├── docker-compose.yml
│   └── prometheus.yml
├── load-tests/
│   └── order-load-test.js
├── src/
│   ├── main/
│   │   ├── java/com/orderprocessing/orderservice/
│   │   └── resources/
│   │       ├── application.yaml
│   │       └── db/migration/
│   └── test/
├── pom.xml
├── mvnw
└── README.md
```

## Running the Project

### Prerequisites

- Java 21
- Git
- Docker Desktop (or Docker Engine with Docker Compose)
- k6 (for load testing)

### 1. Clone the Repository

```bash
git clone https://github.com/PySpeedWizard/high-throughput-order-processing.git
cd high-throughput-order-processing
```

### 2. Start Infrastructure

Make sure Docker is running, then:

```bash
docker compose -f infrastructure/docker-compose.yml up -d
```

| Service | Address |
|---|---|
| Kafka | `localhost:9094` |
| PostgreSQL | `localhost:5432` |
| Kafka UI | http://localhost:8081 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

### 3. Run the Application

```bash
export DB_USERNAME=orderuser
export DB_PASSWORD=orderpass
./mvnw spring-boot:run
```

The application runs on port `8082`.

### 4. Run the Load Test

With the application running, open another terminal:

```bash
k6 run load-tests/order-load-test.js
```

## Monitoring

Spring Boot Actuator exposes `health`, `info`, `metrics` and `prometheus` endpoints. Prometheus scrapes `/actuator/prometheus` every 5 seconds.

To view metrics in Grafana, open http://localhost:3000 and add a Prometheus data source with the URL `http://prometheus:9090`. Dashboards are not yet included in the repository.

## Learning Outcomes

Through this project, I explored:

- Kafka producer batching and its effect on throughput
- Event-driven backend architecture
- Kafka partitioning and consumer groups
- Batch consumer processing
- PostgreSQL persistence and database bottlenecks
- Load testing and performance analysis
- Monitoring backend application metrics
- Reliability considerations in database and Kafka interactions
- Benchmark-driven configuration tuning

## Acknowledgment

This project was inspired by a technical discussion with **Sharath Kumar Reddy Suram** on LinkedIn about Kafka producer batching, consumer processing, partitioning, and reliability considerations.

His technical insights motivated me to implement and explore these concepts through a practical Spring Boot project.

## Author

**Gopal Suresh Masulkar**

Java Backend Developer | Spring Boot | Apache Kafka | PostgreSQL

GitHub: [PySpeedWizard](https://github.com/PySpeedWizard)