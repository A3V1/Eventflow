# Flash-sale benchmark results

These historical runs used the native Windows launcher, k6 and one contested SKU. They predate webhook health monitoring. The figures describe this test environment only. The original capture lacks an exact hardware inventory and commit ID.

Each sale offered 4,096 units to 8,192 one-unit buyers. The concurrency limit controls outstanding checkouts. Values are rounded to the nearest whole unit.

| Concurrent limit | Buyers retried | Accepted/s | Checkout p95 (ms) | Decisions/s | Decision p95 (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 0 | 2,020 | 33 | 1,308 | 2,383 |
| 256 | 241 | 2,490 | 134 | 1,318 | 2,960 |
| 1,024 | 855 | 2,165 | 636 | 1,379 | 2,482 |
| 2,048 | 2,372 | 1,916 | 1,274 | 1,347 | 2,324 |

At 256 outstanding checkouts the gateway admitted buyers fastest. The database recorded the fastest completion rate at 1,024. Checkout latency includes client retries. Decision latency begins at database creation and ends at the terminal order event. These measurements use different clocks and starting points.

## Correctness and recovery

The [database audit](../cmd/benchcheck/audit.sql) found 4,096 confirmed orders, 4,096 sold-out cancellations, 4,096 payment rows and zero remaining stock in each stress run. All four had zero invalid outcomes, unprocessed events, failures or queued outbox rows at audit time.

Eight separate 1,000-buyer runs restarted Redis, the publisher, inventory, payment, order, notification, ingestion or Kafka individually. Each finished with 500 confirmations, 500 sold-out cancellations and 500 payments. The same four audit error counts were zero. These checks cover order processing. They do not measure external webhook capacity.

## Repeat the experiment

Use [the Compose benchmark instructions](../README.md#load-and-recovery-tests) on a clean machine or `.\run.cmd -Stress -Recovery` with the native Windows tool bundle installed. Compose and native runs have different resource overhead. The native tools are local and excluded from Git.

Keep the run ID, revision, CPU, RAM, deployment mode and tool versions with each result. Compare the [load generator](orders.js) summary with the per-sale SQL audit. Repeat at each concurrency and report variability before choosing an operating limit. Raw local reports stay outside the repository.
