# EventFlow

EventFlow is a Go backend for flash-sale orders and event ingestion. The gateway saves each order and its first event in PostgreSQL. Kafka workers reserve stock, simulate payment and record the outcome. Redis caches reads and shares a request limit across gateways.

## Run locally

With Docker Compose and Linux containers, run these commands from the repository root.

```sh
docker compose up -d --build
docker compose ps -a
```

Once [readiness](http://127.0.0.1:8080/readyz) returns `ready`, open the [dashboard](http://127.0.0.1:8080/). Choose **New order**, then **Place order**. Try **Decline** for automatic stock release or **Dead letters → Simulate timeout** to test retries and replay.

Open a second window alongside the first to watch the same order progress. **Live** means the gateway is sending WebSocket updates. **Polling** means the dashboard is checking over HTTP every 1.5 seconds while it reconnects. Hidden tabs disconnect and load fresh data when you return.

[Grafana](http://127.0.0.1:3000/d/eventflow) shows latency and Kafka lag. [Prometheus](http://127.0.0.1:9090/alerts) evaluates alerts. [Jaeger](http://127.0.0.1:16686/) shows distributed traces.

## Verify and stop

With PowerShell 7, run the checks while the stack is idle and at least one unit of `flash` is available.

```powershell
pwsh -NoProfile -File ./scripts/smoke.ps1
pwsh -NoProfile -File ./scripts/check-monitoring.ps1
docker compose down
```

Named volumes preserve database and broker data. For a local Kubernetes deployment, stop Compose first and run [the launcher](scripts/kubernetes.ps1) with Docker, k3d, kubectl and Helm installed. Use `-Action CheckScaling` to test worker scaling and `-Action Stop` to pause the cluster.

This is a local demo with simulated payments and notifications. Keep the default credentials on loopback.

## Live order updates

Connect to `ws://127.0.0.1:8080/ws/orders` and send the API key as the first text message within five seconds. Use the same host as the dashboard. Keep credentials out of the URL. Each JSON message contains `dashboard`, the newest 25 `orders`, the `latest` order and its `history`. Admin operations still require the HTTP API.

After commits, each process sends a change signal through Redis Pub/Sub. A gateway with viewers reads one PostgreSQL snapshot for all of them, at most four times a second. It refreshes every 15 seconds even when idle to recover from missed signals. A burst can skip intermediate states. Use `GET /orders/{id}/events` with `X-API-Key` for the full timeline. The gateway exposes `eventflow_live_clients` and `eventflow_live_snapshots_total` at `/metrics`.

## Load and recovery tests

With the demo stopped, ports 8080 and 55440 free, and Docker Compose, Go 1.26+, k6 v1.3.0 and PowerShell 7 installed, run `pwsh -NoProfile -File ./scripts/benchmark.ps1 -Stress -Recovery`. This creates a disposable stack, tests up to 2,048 concurrent checkouts and restarts one component at a time. Inspect `results/<run-id>/summary.csv` and the per-sale JSON audits. Use either switch alone for a shorter run.
