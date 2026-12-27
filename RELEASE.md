# EventFlow v1.0.0

## Release highlights

- Submit events and flash-sale checkouts to a Go gateway backed by PostgreSQL, Kafka and Redis.
- Subscribe applications to signed webhooks and retry failed destinations independently.
- Inspect live orders, webhook health and delivery history. Replay failures from the console.
- Try the static browser simulator or [self-host the backend](SELF_HOSTING.md).

See the [architecture decisions](ARCHITECTURE.md), [historical performance measurements](benchmarks/RESULTS.md) and [recovery instructions](OPERATIONS.md).

## Installation

Check out `v1.0.0` and run `docker compose up -d --build`. Existing installations should back up PostgreSQL first. The migration job runs through `007.sql`. Webhook measurements begin after the upgrade. The SDK is a separate Go module included as source in this release.

Released under the [MIT license](LICENSE).

## Boundaries

The public site simulates delivery. Payments and notifications in the shop are simulated. The self-hosted backend sends real HTTP webhooks. The AWS template is for a single-host demonstration. A live cloud rollout and failover exercise remain unverified.
