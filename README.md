# EventFlow

[MIT license](LICENSE) · [Release notes](RELEASE.md) · [Benchmark results](benchmarks/RESULTS.md)

[**Try the interactive demo**](https://a3v1.github.io/Eventflow/) · [Run locally](#run-locally) · [Multi-tenancy](#run-two-tenants-locally) · [AWS guide](deployments/aws/README.md)

EventFlow is a Go backend for flash-sale orders and event ingestion. The gateway saves each order and its first event in PostgreSQL. Kafka workers reserve stock, simulate payment and record the outcome. Redis caches reads and shares a request limit across gateways.

## Architecture

```mermaid
flowchart LR
    A[Application] -->|HTTP| G[Go gateway]
    G -->|Save order or event| P[(PostgreSQL)]
    P -->|Outbox| R[Publisher]
    R --> K[Kafka]
    K --> W[Workers]
    W -->|Receipt and effects| P
    P -->|Matching deliveries| R
    R -->|Signed POST| D[Webhook receivers]
    W -->|Change signal| C[(Redis)]
    C --> G
    G -->|WebSocket| U[Dashboard]
```

The gateway acknowledges a saved request before the workers finish. Follow [one checkout and its failure paths](ARCHITECTURE.md) or review the [design decisions](ARCHITECTURE.md#decisions).

## Use EventFlow in your app

Suppose your booking app needs to notify a customer and update a sales report. Publish one `ticket.booked` event and subscribe both services. If reporting is offline, EventFlow retries that delivery. You can replay it later without emailing the customer again. Receivers should deduplicate each delivery ID.

Follow the [self-hosting walkthrough](SELF_HOSTING.md) to run the [developer console](http://127.0.0.1:8080/developers), issue a publisher key and verify a signed webhook with the [Go SDK](sdk/). These features run on the self-hosted backend. The public demo simulates orders and developer tools.

## Try it in your browser

The GitHub Pages demo simulates the workflow entirely in your tab. No signup or API keys are needed. Reload to reset the 100 units of stock.

1. Select **Explore live demo**, then **Flash sale** and enter 120 buyers. See how many orders succeed when stock runs out.
2. Refund the confirmed orders to restore stock.
3. Open **Dead letters**, simulate a timeout and replay the failed delivery. Inspect the order timeline.
4. Search recent events in **Event explorer**. The throughput chart shows activity observed while the dashboard is open.
5. Open **Webhooks** to try the separate developer sandbox. Choose **Analytics (fails once)**, subscribe, send the example event, refresh deliveries and replay the failure. Leaving the page clears its simulation.
6. Open [Delivery history](https://a3v1.github.io/Eventflow/developers.html#history) and choose **Load sample history**. Filter by **Failed** to find one failure behind 120 successes. Select its event ID to compare destinations, then replay Analytics. Email should stay at one attempt.
7. Scroll up to **Webhook health**. After replay, the original failure stays in the trend and the open failure warning clears. You can also start from **Webhook health → Load sample data** in a fresh tab.

For real Kafka processing, database transactions, WebSockets and monitoring, run the full stack below. The [Pages workflow](.github/workflows/pages.yml) publishes the static landing page and browser simulations. To preview it locally with Node.js and Python, run `node pages/build.mjs` and `python -m http.server 8000 --bind 127.0.0.1 --directory _site`.

## Run locally

With Docker Compose and Linux containers, run these commands from the repository root.

```sh
docker compose up -d --build
docker compose ps -a
```

Once [readiness](http://127.0.0.1:8080/readyz) returns `ready`, open the [dashboard](http://127.0.0.1:8080/). Choose **New order**, then **Place order**. Try **Decline** for automatic stock release or **Dead letters → Simulate timeout** to test retries and replay.

Open a second window alongside the first to watch the same order progress. **Live** means the gateway is sending WebSocket updates. **Polling** means the dashboard is checking over HTTP every 1.5 seconds while it reconnects. Hidden tabs disconnect and load fresh data when you return.

[Grafana](http://127.0.0.1:3000/d/eventflow) shows latency and Kafka lag. [Prometheus](http://127.0.0.1:9090/alerts) evaluates alerts. [Jaeger](http://127.0.0.1:16686/) shows distributed traces.

For signed webhook integrations, open [Webhook health](http://127.0.0.1:8080/developers#health) and load the project with both keys. Check hourly outcomes, average HTTP time, retry activity and current queue delays. [The monitoring guide](SELF_HOSTING.md#monitor-webhook-health) explains the alert thresholds and how to test receiver recovery.

## Verify and stop

To run the static demo regression test locally, install Node.js 20+ and Google Chrome. From the repository root run `node pages/build.mjs`, `npm --prefix tests/browser ci --ignore-scripts` and `npm --prefix tests/browser test`. The test mounts the built files under a project path in a headless browser and rejects unexpected network requests.

With PowerShell 7, run the checks while the stack is idle and at least one unit of `flash` is available.

```powershell
pwsh -NoProfile -File ./scripts/smoke.ps1
pwsh -NoProfile -File ./scripts/check-monitoring.ps1
docker compose down
```

Named volumes preserve database and broker data. For a local Kubernetes deployment, stop Compose first and run [the launcher](scripts/kubernetes.ps1) with Docker, k3d, kubectl and Helm installed. Use `-Action CheckScaling` to test worker scaling and `-Action Stop` to pause the cluster.

This is a local demo with simulated payments and notifications. Keep the default credentials on loopback.

## Run two tenants locally

The default setup stays single-tenant. To try isolation, put these **local demo values** in the ignored root `.env` file, then run `docker compose up -d --build`. Use a separate Compose project with `docker compose -p eventflow-tenants up -d --build` if you want fresh volumes. Stop any other demo using the same ports first.

```dotenv
TENANT_IDS=red,blue
TENANT_KEYS='{"red":{"api":"red-demo","admin":"red-admin","rate":100,"daily":50000},"blue":{"api":"blue-demo","admin":"blue-admin","rate":50,"daily":25000}}'
```

Open two dashboard tabs. In **Connection settings** enter `red-demo` and `red-admin` in one tab and `blue-demo` and `blue-admin` in the other. Place a red order and check that blue's stock and order list stay unchanged. For API calls, the gateway selects the tenant from `X-API-Key` alone. Admin requests also need that tenant's `X-Admin-Key`. The WebSocket uses the same API key in its first message. The single-tenant keys are disabled in this mode.

- All roles need the same comma-separated tenant IDs. IDs start with a lowercase letter, contain only lowercase letters, digits and hyphens, and have at most 31 characters. Only the gateway or combined `all` role needs the JSON keys. Give each tenant distinct API and admin secrets. Restart the roles after configuration changes.
- Each tenant gets an `eventflow_tenant_<id>` PostgreSQL database, independent stock, and separate Kafka topics, consumer groups, Redis keys and live feeds. The migration role needs permission to create missing databases. Removing an ID preserves its data. Reusing the ID reconnects to that data.
- `rate` sets requests per second and burst capacity. Redis shares this limit across replicas. During Redis outages each gateway enforces a local limit. `daily` caps requests across replicas until midnight UTC. Each authenticated, rate-admitted API request or WebSocket connection consumes one unit, including retries and invalid payloads. Stream updates are free. Exceeding either limit returns HTTP 429 or closes the socket.

This mode targets small deployments. The roles share infrastructure and database credentials. Each additional tenant adds worker clients and database pools. Keep operational endpoints such as `/metrics` private. The Kubernetes autoscalers still target the single-tenant topic names.

## Run a private demo on AWS

The [AWS guide](deployments/aws/README.md) covers deployment, verification and teardown. CloudFormation creates one EC2 host for the Compose stack. Access the dashboard through a Session Manager tunnel. The host generates its own keys and accepts no inbound connections.

Run `./cloud.cmd` on Windows or `pwsh -File ./scripts/aws.ps1` elsewhere to build the Linux release locally. Only `-Action Create` provisions billable infrastructure. Deleting the stack also deletes the demo data.

## Live order updates

Connect to `ws://127.0.0.1:8080/ws/orders` and send the API key as the first text message within five seconds. Use the same host as the dashboard. Keep credentials out of the URL. Each JSON message contains `dashboard`, the newest 25 `orders`, the `latest` order and its `history`. Admin operations still require the HTTP API.

After commits, each process sends a change signal through Redis Pub/Sub. A gateway with viewers reads one PostgreSQL snapshot for all of them, at most four times a second. It refreshes every 15 seconds even when idle to recover from missed signals. A burst can skip intermediate states. Use `GET /orders/{id}/events` with `X-API-Key` for the full timeline. The gateway exposes `eventflow_live_clients` and `eventflow_live_snapshots_total` at `/metrics`.

## Load and recovery tests

In a [recorded Windows benchmark](benchmarks/RESULTS.md), all four 8,192-buyer flash sales finished with 4,096 confirmations, 4,096 sold-out cancellations and zero remaining stock. See [database recovery and retention](OPERATIONS.md) for a separate backup drill.

With the demo stopped, ports 8080 and 55440 free, and Docker Compose, Go 1.26+, k6 v1.3.0 and PowerShell 7 installed, run `pwsh -NoProfile -File ./scripts/benchmark.ps1 -Stress -Recovery`. This creates a disposable stack, tests up to 2,048 concurrent checkouts and restarts one component at a time. Inspect `results/<run-id>/summary.csv` and the per-sale JSON audits. Use either switch alone for a shorter run.
