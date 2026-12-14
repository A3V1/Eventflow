# Flash-sale benchmark and recovery tests

14 December 2026 · [Inventory comparison](benchmark-layouts.json) · [Batched workers](benchmark-batched.json) · [Original native run](benchmark-run.json) · [Original Compose run](benchmark-compose.json)

## Inventory comparison

The [six native trials](benchmark-layouts.json) tested how SKU distribution affects the current batched consumers. Holding the product count at eight, moving from one inventory partition to four raised mean decision throughput by **6.6%**. Moving from one product to eight while keeping a single partition raised it by **19.6%**. Comparing only the two extremes would have attributed too much of the difference to Kafka.

| Trial | Products | Inventory records by partition (0–3) | HTTP 202/s | Decisions/s | Decision p95 (s) | Inventory p95 (s) |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 1 | 0 / 0 / 10000 / 0 | 2171.4 | 1355.5 | 2.782 | 2.728 |
| 2 | 8 | 0 / 0 / 10000 / 0 | 2588.1 | 1499.5 | 2.823 | 2.771 |
| 3 | 8 | 2500 / 2500 / 2500 / 2500 | 2470.5 | 1602.1 | 2.611 | 2.554 |
| 4 | 8 | 2500 / 2500 / 2500 / 2500 | 2871.1 | 1707.3 | 2.833 | 2.785 |
| 5 | 8 | 0 / 10000 / 0 / 0 | 2983.3 | 1605.8 | 2.882 | 2.826 |
| 6 | 1 | 0 / 10000 / 0 / 0 | 1716.1 | 1240.1 | 2.530 | 2.468 |

**Correctness.** All 60,000 requests returned a fresh order. Each trial produced 5,000 confirmations, 5,000 sold-out cancellations and exactly 5,000 simulated authorizations. The audit checked reservations, payment states, notifications and buyer and winner counts for each SKU. Each trial drained with zero stock, dead letters, missing receipts or pending outbox rows.

**What the timings mean.** Each rate comparison uses the arithmetic mean of two trial rates. k6 kept 32 clients busy, so actual arrival rates varied. Higher decision throughput did not consistently reduce tail latency. Inventory p95 measures time from event creation to the start of the inventory processing transaction. It includes outbox delay, broker delivery and queueing. The per-topic percentiles in `TopicMs` describe different populations and cannot be added to recover total latency.

**Reproduce.** Run `.\run.cmd -Compare` on the prepared Windows workspace or `pwsh -NoProfile -File ./scripts/benchmark.ps1 -Compare` with the Compose setup below. A 20-order warm-up precedes six sequential bursts, with the second half reversing the order of the first. Each multi-product burst sends 1,250 requests per SKU against 625 units. The checker chooses keys using Kafka's Murmur2 mapping for the four-partition inventory topic. The table's actual counts were independently checked using Kafka's `DumpLogSegments` on the isolated broker's `inventory.commands` logs. New runs generate fresh keys, so the single partition index may change.

## Recovery with batched workers

In a separate [native run](benchmark-batched.json), the current consumer processed groups of records from the same partition in one database transaction. On a batch error it fell back to processing individual records in order. The normal benchmark command below runs this suite, including the two crash scenarios.

| Scenario | Buyers | HTTP 202/s | HTTP p95 (ms) | Decisions/s | Decision p95 (s) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Burst | 100 | 1944.0 | 21.3 | 516.3 | 0.189 |
| Burst | 1,000 | 2116.2 | 24.8 | 1568.2 | 0.250 |
| Burst | 10,000 | 2397.1 | 22.4 | 1446.6 | 2.725 |
| Payment worker crash | 1,000 | 95.4 | 5.7 | 79.5 | 11.742 |
| Kafka broker crash | 1,000 | 95.6 | 4.9 | 29.6 | 32.343 |

In each crash trial the gateway admitted 384 new orders during the four-second measurement window. The outbox contained five records before restarting the payment worker and 397 before restarting Kafka. The publisher retained a timed-out batch during the broker outage, and the payment worker rejoined its consumer group. Both trials drained automatically with 500 confirmations, 500 sold-out cancellations, 500 payments, zero remaining stock and zero dead letters.

The crash trials used eight paced clients. Their rates are meaningful only for that workload. The earlier runs below provide historical context. A controlled comparison of batch sizes would be needed to estimate the speedup attributable to batching alone.

## Original benchmark runs

For 10,000 buyers on the original native run, the gateway accepted all orders in about **4.6 seconds**. The last order decision arrived about **29.7 seconds** after the first checkout began. On Docker Desktop those figures were **10.0 seconds** and **60.6 seconds**. Both runs confirmed 5,000 orders and cancelled the remaining 5,000 as sold out. The audit found no overselling, extra payment records, missing notifications or undelivered events. These samples were collected separately from the comparison above.

### Burst results

Each sale used 32 concurrent clients. Each buyer requested one unit. The gateway returned HTTP 202 for every request. The decision rate counts both confirmations and sold-out cancellations. Each latency cell lists **p50 / p95 / p99**.

#### Windows native

| Buyers | Accepted/s | HTTP latency (ms) | Decisions/s | Time to decision (s) | Time to confirmation, winners only (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 1412.3 | 15.9 / 33.1 / 34.6 | 250.5 | 0.260 / 0.337 / 0.346 | 0.214 / 0.267 / 0.271 |
| 1,000 | 1719.3 | 15.2 / 33.9 / 38.6 | 305.2 | 1.467 / 2.550 / 2.657 | 0.922 / 1.416 / 1.459 |
| 10,000 | 2183.4 | 11.8 / 25.3 / 62.5 | 336.8 | 13.831 / 23.896 / 24.916 | 7.923 / 13.240 / 13.720 |

#### Docker Compose

| Buyers | Accepted/s | HTTP latency (ms) | Decisions/s | Time to decision (s) | Time to confirmation, winners only (s) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 1026.7 | 21.3 / 50.6 / 55.4 | 148.7 | 0.476 / 0.572 / 0.587 | 0.325 / 0.523 / 0.533 |
| 1,000 | 1278.4 | 23.4 / 32.9 / 37.3 | 161.9 | 2.954 / 5.161 / 5.344 | 1.635 / 2.833 / 2.944 |
| 10,000 | 995.8 | 28.0 / 53.2 / 87.7 | 165.0 | 29.481 / 48.482 / 50.165 | 17.209 / 27.724 / 29.180 |

The main constraint in both original runs was downstream processing. On Windows at 10,000 buyers, the gateway admitted orders about 6.5 times as fast as the workers decided them. The HTTP p95 stayed near 25 ms while p95 time to a decision reached 23.9 seconds.

### Crash recovery

| Stack | Process killed | Orders seen before crash | New orders during pause | Outbox rows before restart | Time to decision p50 / p95 / p99 (s) | Confirmed / sold out |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Native | Payment worker | 32 | 384 | 7 | 0.126 / 12.180 / 12.674 | 500 / 500 |
| Native | Kafka broker | 27 | 382 | 401 | 19.453 / 25.261 / 25.629 | 500 / 500 |
| Compose | Payment worker | 32 | 371 | 3 | 0.131 / 12.631 / 13.371 | 500 / 500 |
| Compose | Kafka broker | 40 | 370 | 417 | 26.340 / 28.286 / 28.542 | 500 / 500 |

All four sales accepted all 1,000 requests. Each finished with 500 authorized payments, zero stock, zero queued or unprocessed events and zero dead letters. With the payment worker down, the publisher could still send commands to Kafka. The outbox count excludes messages already waiting in Kafka.

The first Kafka trial exposed a failed offset commit that stopped the payment and notification workers. The [consumer](../internal/flow/broker.go) now closes the failed session and rejoins on recoverable commit errors. The [regression test](../internal/flow/flow_test.go) rejects an inventory commit after its database writes and checks that a new member resumes without applying the reservation twice. In the measured native rerun the inventory worker logged a rejoin and the publisher retained a timed-out batch. Processing recovered without manual intervention after the broker restarted.

## How to reproduce

From a fresh checkout, use Docker Compose v2 with Linux containers, Go 1.26 or newer, PowerShell and k6 v1.3.0. Leave loopback ports 8080 and 55440 free. Run from the repository root.

```powershell
pwsh -NoProfile -File ./scripts/benchmark.ps1
```

Windows PowerShell 5.1 also works with `powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\benchmark.ps1`.

The [runner](../scripts/benchmark.ps1) builds the database checker, starts a new Compose project with its own volumes, and removes only that project on exit. The [override](../benchmarks/compose.yaml) exposes the benchmark database on loopback and disables trace export. The benchmark needs neither the existing demo stack nor a populated database.

For the original Windows workspace, the measured command was `.\run.cmd -Benchmark`. This requires the portable dependencies listed in the [README](../README.md) and k6 on PATH or at `.tools/k6-v1.3.0-windows-amd64/k6.exe`. It uses the native launcher's ports and a unique `.tools/bench-<id>/` directory. The launcher stops its processes when the suite ends. Its database and logs stay in that directory for inspection. The regular `.tools/native/` database is separate.

Both paths write k6 summaries, logs and reconciled JSON reports to `results/<run-id>/`. A failed threshold, missed fault window, reconciliation mismatch or ten-minute drain timeout fails the run. Re-run the same command for a new sample.

## Workload and measurement

- In the default suite the [k6 script](../benchmarks/orders.js) runs 20 warm-up purchases and then three successive bursts. Each sale uses one fresh SKU with one unit per two buyers. Each buyer sends a single one-unit `POST /orders` with a unique idempotency key and simulated approval. At most 32 requests run concurrently. The buyer counts are totals.
- The benchmark raises the gateway quota from 200 to 20,000 requests/s to measure processing beyond the demo quota. The standard launcher and Compose defaults are unchanged.
- HTTP latency is k6 `http_req_duration` for the POST. HTTP throughput is the k6 request count divided by its measured run duration. Every response must be a fresh `202` with an order ID and the correct SKU.
- The [audit query](../cmd/benchcheck/audit.sql) measures each order from checkout creation to the creation of its confirmation or cancellation event. Both timestamps use PostgreSQL transaction start times. This excludes client networking, waiting for a database connection and final notification delivery. Decision throughput divides the number of orders by the interval from first checkout to last decision. The percentile arrays in the JSON are ordered p50, p95, p99.
- Before accepting a run, the [checker](../cmd/benchcheck/main.go) waits for notifications and an empty outbox. It verifies every order's payment, reservation and terminal event, checks that stock reached zero, and requires no failed or unprocessed events across the isolated stack. These checks cover recorded simulated payments.
- Each crash test uses a separate 1,000-buyer sale with eight clients sleeping 80 ms after each request. After at least ten confirmations the runner kills one process, measures new checkouts during a four-second pause, then starts the process again. Startup, group rebalancing and backlog processing add time to that pause. No manual replay runs.

## Test environment

The native run used one AMD Ryzen 7 6800H Windows machine (16 logical processors), with k6 v1.3.0 and all services on loopback. Go 1.27.5 ran one process per role with up to ten database connections each. PostgreSQL 16.4 used its native defaults, Redis was 5.0.14.1, and Apache Kafka 3.9.1 ran on Java 17 with one KRaft broker, four partitions per topic and replication factor one. Trace export was disabled.

Docker Desktop on the same host reported 16 CPUs and 7.4 GiB of memory. Engine 29.10.1 and Compose 5.8.1 ran the Linux containers with PostgreSQL 16.16, Redis 7.4.12, Kafka 3.9.1 and the Dockerfile's Go 1.26 build image. k6 ran on the Windows host. Versions, storage and networking differed, so the rate difference cannot be attributed to containerization alone.

These are single-run burst measurements on a shared host. Repeat on the intended hardware before using them for capacity planning. The synchronous Go benchmark includes setup, retries and refunds, so its scenario timing cannot establish a speedup for this workload.
