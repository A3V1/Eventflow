# **EventFlow — Distributed Real-Time Event Processing Platform**

**Domain:** Backend Engineering, Distributed Systems and Cloud Infrastructure

**Primary language:** Go (Golang)

**Core technologies:** Apache Kafka, Redis, PostgreSQL, gRPC, Docker, Kubernetes, Prometheus and Grafana.

## **1. Problem statement**

Large-scale applications serving millions of customers generate continuous streams of events across multiple services. Traditional synchronous architectures struggle to handle traffic spikes, service failures, duplicate events and inconsistent application states.

EventFlow aims to provide a scalable, fault-tolerant, event-driven backend platform that enables reliable event ingestion, asynchronous processing, real-time updates and failure recovery while maintaining data consistency under high workloads.

## **2. Project objective**

Build a production-oriented distributed backend system that demonstrates how large-scale applications handle:

- Millions of business events.
- Concurrent requests and sudden traffic spikes.
- Communication between distributed microservices.
- Data consistency across independent services.
- Infrastructure and application failures.
- Horizontal scaling and resource optimization.
- Real-time monitoring and observability.

The objective is not simply to integrate Kafka and Redis, but to demonstrate **why these technologies are required, what problems they solve and what architectural trade-offs they introduce.**

# **Part I — Project scope**

## **3. Real-world use case: E-commerce flash sale**

EventFlow will be validated through a simulated large-scale e-commerce marketplace during a flash sale.

Consider a marketplace with one million daily active users, thousands of products and limited inventory. During a flash sale, thousands of customers attempt to purchase products simultaneously.

The backend must prevent overselling, duplicate payments, lost orders and inconsistent inventory while continuing to serve incoming traffic.

The e-commerce application is the demonstration environment. **EventFlow's actual product is the underlying event processing infrastructure.**

## **4. Functional requirements**

| Module               | Functionality                                | Priority |
| -------------------- | -------------------------------------------- | -------- |
| API gateway          | Authentication, routing, rate limiting       | P0       |
| Event ingestion      | Validate and publish incoming events         | P0       |
| Event processing     | Concurrent Kafka consumers                   | P0       |
| Order management     | Order lifecycle and state transitions        | P0       |
| Inventory management | Atomic stock reservation and release         | P0       |
| Payment simulation   | Idempotent payment processing                | P0       |
| Event deduplication  | Prevent duplicate business effects           | P0       |
| Failure recovery     | Retries, backoff and dead-letter queues      | P0       |
| Event replay         | Reprocess historical events safely           | P0       |
| Caching              | Low-latency data access using Redis          | P0       |
| Observability        | Metrics, logs and distributed tracing        | P0       |
| Real-time updates    | WebSocket-based order updates                | P1       |
| Multi-tenancy        | Independent customer applications and quotas | P1       |
| Event routing        | Configurable event subscriptions             | P1       |
| Autoscaling          | Dynamic worker scaling                       | P1       |
| Stream aggregation   | Real-time business metrics                   | P2       |

P0 represents MVP requirements, P1 represents production-oriented improvements, and P2 represents advanced functionality.

# **Part II — System design**

## **5. High-level architecture**

Logical architecture. Services own their respective database schemas, and the transactional outbox connects database changes to Kafka publishing.

## **6. Technology stack**

| Layer                  | Technology                  | Purpose                                          |
| ---------------------- | --------------------------- | ------------------------------------------------ |
| Programming language   | Go                          | Concurrent backend services                      |
| HTTP framework         | Gin / net/http              | REST APIs                                        |
| Messaging              | Apache Kafka                | Durable asynchronous events                      |
| Cache                  | Redis                       | Caching, rate limiting, ephemeral state          |
| Database               | PostgreSQL                  | Transactional business data                      |
| Database access        | pgx + sqlc                  | Type-safe database operations                    |
| Kafka client           | franz-go                    | Kafka producers and consumers                    |
| Redis client           | go-redis                    | Redis operations                                 |
| Internal communication | gRPC + Protobuf             | Synchronous service communication where required |
| Load balancing         | Nginx                       | Request distribution                             |
| Authentication         | JWT / API keys              | Access control                                   |
| Containerization       | Docker Compose              | Local infrastructure                             |
| Orchestration          | Kubernetes                  | Deployment and scaling                           |
| Metrics                | Prometheus                  | Performance monitoring                           |
| Visualization          | Grafana                     | Operational dashboards                           |
| Distributed tracing    | OpenTelemetry + Jaeger      | Cross-service request tracing                    |
| Load testing           | k6                          | Performance validation                           |
| Testing                | Go testing + Testcontainers | Unit and integration tests                       |
| CI/CD                  | GitHub Actions              | Automated testing and deployment                 |

## **7. Microservices**

### **7.1 API Gateway**

The entry point for external requests.

Responsibilities include request routing, authentication, Redis-based rate limiting, request validation, correlation IDs, request timeouts and access logging.

### **7.2 Event Ingestion Service**

Receives and validates application events before publishing them to Kafka.

It implements schema validation, batch ingestion, producer acknowledgements, partition-key selection, backpressure and event metadata enrichment.

### **7.3 Order Service**

Manages the complete order lifecycle.

The service owns order state and publishes order lifecycle events using the transactional outbox pattern.

### **7.4 Inventory Service**

Handles stock availability, reservation, release and concurrent inventory updates.

The key challenge is preventing overselling when thousands of customers attempt to purchase the same product.

PostgreSQL transactions and conditional updates enforce inventory correctness. Redis can accelerate availability reads but should not be the sole source of truth.

### **7.5 Payment Service**

Simulates payment authorization, success, failure and refunds.

It demonstrates idempotency keys, duplicate payment prevention, timeout handling, retry policies and compensation.

No actual payment gateway or financial transactions are required for the MVP.

### **7.6 Notification Service**

Consumes business events and generates simulated email, SMS and application notifications.

It demonstrates asynchronous delivery, independent scaling, retry policies, rate limiting and dead-letter queues.

### **7.7 Event Recovery Service**

Responsible for failed-event inspection, dead-letter queue management, controlled event replay and recovery auditing.

### **7.8 Query Service**

Provides efficient access to order status, product availability, event history and processing metrics using PostgreSQL and Redis.

## **8. Kafka architecture**

### **Proposed Kafka topics**

| Topic                  | Purpose                      | Partition key |
| ---------------------- | ---------------------------- | ------------- |
| `events.raw`           | General application events   | Entity ID     |
| `orders.events`        | Order lifecycle              | Order ID      |
| `inventory.commands`   | Stock reservation requests   | Product ID    |
| `inventory.events`     | Reservation results          | Order ID      |
| `payments.commands`    | Payment requests             | Order ID      |
| `payments.events`      | Payment results              | Order ID      |
| `notifications.events` | Notification requests        | Customer ID   |
| `events.retry`         | Retryable failures           | Entity ID     |
| `events.dlq`           | Terminal processing failures | Event ID      |

Partition keys must be chosen based on ordering requirements. Kafka guarantees ordering within a partition, not across an entire distributed application.

### **Consumer group architecture**

You will implement producer batching, consumer groups, partition assignment, offset management, consumer lag monitoring, rebalancing and at-least-once processing with idempotent business operations.

## **9. Redis architecture**

Redis will have specific responsibilities rather than being added simply to demonstrate another technology.

| Use case               | Redis implementation                  |
| ---------------------- | ------------------------------------- |
| API rate limiting      | Token bucket using atomic Lua scripts |
| Product caching        | Cache-aside with TTL                  |
| Order status caching   | Read-optimized state cache            |
| Session management     | Expiring key-value storage            |
| Hot-product protection | Request coalescing                    |
| Real-time updates      | Redis Pub/Sub for ephemeral fan-out   |
| Temporary coordination | Expiring leases where appropriate     |

Advanced concepts to explore include cache penetration, cache stampede, cache avalanche, eviction policies, hot keys, TTL jitter and cache invalidation.

Critical inventory, payment and order state remain durable in PostgreSQL.

## **10. Database design**

| Table                    | Purpose                               |
| ------------------------ | ------------------------------------- |
| `users`                  | Customer information                  |
| `products`               | Product catalogue                     |
| `inventory`              | Available and reserved stock          |
| `inventory_reservations` | Individual stock reservations         |
| `orders`                 | Order information and state           |
| `order_items`            | Products within orders                |
| `payments`               | Payment lifecycle                     |
| `processed_events`       | Durable event deduplication           |
| `outbox_events`          | Reliable event publication            |
| `event_history`          | Selected business event audit records |
| `failed_events`          | Failed-event metadata                 |
| `notifications`          | Notification delivery history         |

Database engineering concepts include ACID transactions, isolation levels, optimistic and pessimistic locking, composite indexes, connection pooling, query optimization and time-based table partitioning.

Initially, use one PostgreSQL instance with service-owned schemas. Separate database instances can be introduced later if justified.

# **Part III — Distributed systems engineering**

## **11. System design concepts to implement**

| Concept                   | Implementation in EventFlow                 |
| ------------------------- | ------------------------------------------- |
| Horizontal scaling        | Replicated API services and Kafka consumers |
| Load balancing            | Nginx and Kubernetes Services               |
| Event-driven architecture | Kafka-based communication                   |
| Eventual consistency      | Asynchronous business state transitions     |
| Idempotency               | Unique event IDs and database constraints   |
| Saga pattern              | Order, inventory and payment compensation   |
| Transactional outbox      | Atomic database state and event persistence |
| Backpressure              | Bounded Go worker queues                    |
| Circuit breaker           | External dependency protection              |
| Rate limiting             | Redis token bucket                          |
| Message ordering          | Kafka partition keys                        |
| Retry mechanisms          | Exponential backoff with jitter             |
| Dead-letter queues        | Failed-event isolation                      |
| Database partitioning     | Historical event storage                    |
| Caching                   | Redis cache-aside                           |
| Fault tolerance           | Worker recovery and event replay            |
| Graceful degradation      | Database fallback for cache reads           |
| Distributed tracing       | OpenTelemetry context propagation           |
| Service discovery         | Kubernetes DNS                              |
| Autoscaling               | CPU and consumer-lag-based scaling          |
| Schema evolution          | Versioned event contracts                   |
| Multi-tenancy             | Tenant-scoped authorization and quotas      |

## **12. Transactional outbox pattern**

One of the most important features of the project.

Consider a situation where an order is successfully created in PostgreSQL, but the service crashes before publishing the corresponding Kafka event.

Without a reliable mechanism, the order exists but downstream services never receive it.

The order and event are saved in the same database transaction. A separate publisher reliably sends pending events to Kafka.

Because the publisher can still send an event twice during recovery, downstream consumers must remain idempotent.

## **13. Saga pattern**

Distributed services cannot conveniently share one database transaction.

For example, consider the following execution:

**Order created**Order Service

**Inventory reserved**Inventory Service

**Payment failed**Payment Service

**Release inventory**Compensating transaction

**Cancel order**Consistent final business state

Implement a choreography-based Saga initially, where services react to business events. An orchestration-based Saga can later be implemented and compared as an architectural experiment.

## **14. Go-specific engineering**

The project should demonstrate practical Go knowledge, including:

| Go concept        | Application                                      |
| ----------------- | ------------------------------------------------ |
| Goroutines        | Concurrent event processing                      |
| Channels          | Internal task distribution                       |
| Worker pools      | Bounded concurrency                              |
| Context           | Cancellation and deadlines                       |
| Mutexes           | Shared-state synchronization                     |
| Interfaces        | Service abstraction                              |
| Generics          | Reusable processing components where appropriate |
| Error wrapping    | Traceable failures                               |
| Graceful shutdown | Safe consumer termination                        |
| Race detector     | Concurrent execution testing                     |
| pprof             | CPU and memory profiling                         |
| Benchmark tests   | Component-level performance analysis             |

# **Part IV — Implementation roadmap**

## **15. Proposed repository structure**

```
eventflow/
├── cmd/
│   ├── gateway/
│   ├── ingestion/
│   ├── order/
│   ├── inventory/
│   ├── payment/
│   ├── notification/
│   ├── recovery/
│   └── query/
├── internal/
│   ├── gateway/
│   ├── ingestion/
│   ├── order/
│   ├── inventory/
│   ├── payment/
│   ├── notification/
│   └── recovery/
├── pkg/
│   ├── kafka/
│   ├── redis/
│   ├── database/
│   ├── middleware/
│   ├── events/
│   ├── workerpool/
│   ├── idempotency/
│   ├── outbox/
│   └── telemetry/
├── api/
│   ├── openapi/
│   └── proto/
├── migrations/
├── configs/
├── deployments/
│   ├── docker/
│   └── kubernetes/
├── benchmarks/
│   ├── load/
│   ├── stress/
│   └── fault-injection/
├── tests/
│   ├── integration/
│   └── e2e/
├── docs/
│   ├── architecture/
│   ├── system-design/
│   ├── decisions/
│   └── benchmark-results/
├── docker-compose.yml
├── Makefile
├── go.mod
└── README.md
```

Use a monorepo initially to simplify development and shared infrastructure.

## **16. Development phases**

1

**Foundation and synchronous baseline**

Week 1

Go project setup, PostgreSQL schema, REST APIs, Docker Compose, basic order and inventory processing.

Deliverable: Working synchronous backend to use as a comparison baseline.

2

**Event-driven architecture**

Week 2

Kafka integration, event schemas, producers, consumers, partitioning and consumer groups.

Deliverable: Asynchronous order processing.

3

**Distributed business services**

Week 3

Inventory, payment and notification services, order state machine and Saga compensation.

Deliverable: Complete distributed business workflow.

4

**Reliability engineering**

Week 4

Transactional outbox, idempotency, retries, dead-letter queues, recovery and fault injection.

Deliverable: Recoverable event processing.

5

**Redis and concurrency optimization**

Week 5

Caching, rate limiting, worker pools, backpressure, connection pooling and profiling.

Deliverable: Optimized backend with measurable improvements.

6

**Observability**

Week 6

Prometheus metrics, Grafana dashboards, OpenTelemetry traces and structured logging.

Deliverable: Observable distributed system.

7

**Deployment and scaling**

Week 7

Kubernetes deployments, replicas, health checks, resource limits, load balancing and autoscaling.

Deliverable: Horizontally scalable deployment.

8

**Benchmarking and documentation**

Week 8

Load testing, flash-sale simulation, failure experiments, architectural documentation and public release.

Deliverable: Reproducible engineering case study.

Eight weeks is an ambitious indicative timeline. Reliability testing and distributed failure handling may require additional time.

# **Part V — Performance engineering**

## **17. Capacity estimation**

The system will be designed around a hypothetical marketplace serving one million daily active users.

## **EventFlow capacity planner**

Daily active users

1,000,000

Events per user per day

100

Peak traffic multiplier

10×

Average event size

1024 bytes

Daily event volume

# **100.0M**

Average events/sec

# **1,157**

Peak events/sec

# **11,574**

Raw daily data

# **102.4 GB**

7-day storage, 3 replicas

# **2.15 TB**

Peak payload bandwidth

# **94.8 Mbps**

Theoretical capacity estimates excluding compression, indexing and protocol overhead. These are not measured performance results.

## **18. Benchmark targets**

| Metric                            | Proposed target                |
| --------------------------------- | ------------------------------ |
| Sustained event ingestion         | 10,000 events/sec              |
| Peak event ingestion              | 50,000 events/sec              |
| Total events per large experiment | 10 million                     |
| P95 ingestion latency             | Under 50 ms                    |
| P99 ingestion latency             | Under 100 ms                   |
| Worker instances                  | 1–8                            |
| Duplicate business effects        | Zero in defined tests          |
| Inventory overselling             | Zero in defined tests          |
| Acknowledged event loss           | Zero in defined recovery tests |

These are stretch targets for the event ingestion layer, not guarantees for end-to-end transactional order processing. Final targets should be calibrated against your available hardware.

## **19. Experiments to conduct**

| Experiment                               | What it proves                                      |
| ---------------------------------------- | --------------------------------------------------- |
| Synchronous vs asynchronous architecture | Benefits and trade-offs of event-driven processing  |
| Redis enabled vs disabled                | Caching performance                                 |
| 1 vs 2 vs 4 vs 8 workers                 | Horizontal scalability                              |
| Different Kafka partition counts         | Parallel processing and partition limitations       |
| Worker crash during processing           | Recovery and offset management                      |
| Duplicate event injection                | Idempotency                                         |
| Payment service outage                   | Retry and compensation                              |
| Simultaneous stock purchases             | Transactional correctness                           |
| Kafka broker failure                     | Messaging availability under configured replication |
| Redis outage                             | Graceful degradation                                |
| Database slowdown                        | Backpressure and connection pooling                 |
| Sudden flash-sale traffic                | Rate limiting and overload protection               |
| Outbox publisher crash                   | Reliable event publication                          |
| Long-duration load test                  | Memory leaks and resource stability                 |

### **Expected benchmark presentation**

**Worker scaling experiment**

Illustrative example of the results you would publishHypothetical data, not actual benchmark results.

The final benchmark report should document hardware specifications, software versions, workload characteristics, Kafka configuration, database settings, throughput, latency percentiles, CPU consumption and memory utilization.

# **Part VI — Future aspirations**

## **20. Evolution beyond the MVP**

| Phase | Product evolution                   | Additional capabilities                                   |
| ----- | ----------------------------------- | --------------------------------------------------------- |
| V1    | Distributed backend                 | Reliable transactional event processing                   |
| V2    | General-purpose event platform      | Configurable routing, subscriptions and tenant isolation  |
| V3    | Distributed workflow infrastructure | Durable workflows, scheduling and checkpoints             |
| V4    | Intelligent event infrastructure    | Anomaly detection and workload-aware scaling              |
| V5    | Enterprise event platform           | Schema registry, governance and multi-region architecture |

### **Long-term capabilities**

The long-term vision is to evolve EventFlow from a single demonstration backend into reusable event infrastructure that other developers can integrate into their applications.

Potential additions include a Go SDK, event subscription APIs, configurable processing pipelines, webhook delivery, schema compatibility enforcement, CDC integration using Debezium, tenant-specific quotas and durable AI agent execution.

Multi-region replication, cross-region consistency and disaster recovery would be advanced system design explorations rather than immediate implementation commitments.

## **21. What is out of scope**

To keep the initial project achievable, do not build a full e-commerce frontend, real payment processing, your own Kafka implementation, a custom database, a full Apache Flink replacement, multi-region infrastructure or AI features without a clear requirement.

The focus should remain on backend infrastructure, correctness, reliability and scalability.

# **Part VII — Final deliverables**

## **22. Project completion checklist**

## **Project progress**

0/17

Working Go microservices

Kafka-based event processing

Redis caching and rate limiting

PostgreSQL transactional state

Saga compensation and transactional outbox

Idempotency and duplicate-event protection

Retries, dead-letter queues and event replay

Distributed tracing and monitoring

Docker Compose deployment

Kubernetes deployment

Automated unit and integration tests

Flash-sale workload simulator

Load and fault-injection benchmark suite

Published benchmark results

High-level and low-level system design documentation

Architecture decision records

Open-source GitHub repository

## **23. Resume positioning**

Once implemented, your resume could contain bullets along these lines, with actual measured results added later:

**EventFlow | Go, Kafka, Redis, PostgreSQL, Kubernetes**

- Developed a distributed event-driven backend platform in Go supporting concurrent event ingestion, asynchronous processing and horizontally scalable microservices.
- Implemented transactional outbox, Saga compensation, idempotent consumers and dead-letter queues to ensure reliable processing under distributed failures.
- Optimized backend performance through Redis caching, concurrent worker pools and Kafka partitioning, validated through reproducible load testing and fault-injection experiments.

## **24. How your two flagship projects complement each other**

| Engineering capability  | RustShift    | EventFlow |
| ----------------------- | ------------ | --------- |
| Primary language        | Rust         | Go        |
| Systems programming     | Yes          | Secondary |
| Distributed systems     | Secondary    | Yes       |
| Performance engineering | Yes          | Yes       |
| Memory efficiency       | Yes          | Secondary |
| Microservices           | Secondary    | Yes       |
| Kafka and Redis         | Not required | Yes       |
| Database engineering    | Secondary    | Yes       |
| Harness engineering     | Yes          | Future    |
| Cloud infrastructure    | Secondary    | Yes       |
| System design           | Yes          | Yes       |
| Developer tooling       | Yes          | Yes       |

**RustShift demonstrates how to make software efficient and correct. EventFlow demonstrates how to make software scalable and reliable.**

My recommendation is to begin EventFlow with a synchronous Go backend, establish baseline performance and progressively introduce distributed architecture. That way, every technology you add has an engineering justification and a measurable impact.

I have selected e-commerce flash sales as the reference workload and an eight-week development roadmap as planning assumptions. The architecture, performance targets and technology choices are proposals, not validated implementation results. The most important success criterion is a working, tested system—not the number of technologies in its architecture diagram.
