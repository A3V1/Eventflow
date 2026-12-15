# EventFlow

EventFlow is a Go backend for flash-sale orders and event ingestion. The gateway saves each order and its first event in PostgreSQL. Kafka workers reserve stock, simulate payment and record the outcome. Redis caches reads and shares a request limit across gateways.

## Run locally

With Docker Compose and Linux containers, run these commands from the repository root.

```sh
docker compose up -d --build
docker compose ps -a
```

Once [readiness](http://127.0.0.1:8080/readyz) returns `ready`, open the [dashboard](http://127.0.0.1:8080/). Choose **New order**, then **Place order**. Try **Decline** for automatic stock release or **Dead letters → Simulate timeout** to test retries and replay.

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
