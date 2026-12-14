# EventFlow

A Go backend for flash-sale orders and versioned event ingestion. PostgreSQL stores orders, stock, simulated payments and delivery history. Apache Kafka carries asynchronous commands and events. Redis caches reads and enforces a shared request quota. See [the original roadmap](plan.md) for the wider project scope.

## Quick start

Install Docker with Compose v2 and Linux containers. Then run

```sh
git clone https://github.com/A3V1/Eventflow.git
cd Eventflow
docker compose up -d --build
```

Open the [dashboard](http://127.0.0.1:8080/) once the gateway is ready. Choose **New order** to follow a purchase through the pipeline. See [Try the dashboard](#try-the-dashboard) for failure and replay experiments, or [Run with Docker Compose](#run-with-docker-compose) for service checks and monitoring.

Stop the stack with `docker compose down`. The database and broker volumes persist across runs.

## Optional Windows launcher

This launcher requires the portable dependencies already in the original workspace's `.tools` directory. For a fresh clone, use Docker Compose above.

Open PowerShell and run the dashboard.

```powershell
.\run.cmd
```

Leave the terminal open. The launcher opens [the dashboard](http://127.0.0.1:8080/) in your browser. Use `.\run.cmd -NoBrowser` to skip that step. Press Ctrl+C to stop or run `.\run.cmd -Stop` from a second terminal in the project folder.

PostgreSQL and Kafka data persist under `.tools/native`. Logs are in the same folder, including `gateway.log`, `payment.log` and `kafka.log`. Local ports are 8080–8086, 55440, 56379 and 59092–59093. The launcher uses a process-scoped RemoteSigned policy for its local PowerShell scripts.

To run an automated check with the stack stopped, use `.\run.cmd -Smoke`. It starts all seven processes, simulates orders and shuts everything down. Expect a final `PASS` and restored stock. The check saves test orders in the history and needs one available unit of `flash` with no concurrent buyers.

The Windows launcher uses Go, PostgreSQL 16, Java 17, Kafka 3.9.1 and Redis 5 downloaded in this workspace's `.tools` directory. They are excluded from Git. For a fresh checkout or the monitoring UIs, use Compose.

## Try the dashboard

![EventFlow showing the inventory, order pipeline, recent orders and event stream after a test sale](docs/dashboard.png)

Open [http://127.0.0.1:8080/](http://127.0.0.1:8080/) with the gateway running. The dashboard uses the local demo keys by default. If you changed them, enter the custom keys under the gear icon. They stay in memory until you reload. The dashboard refreshes every 1.5 seconds while visible. It reads the same database and places the same orders as the API examples.

1. Choose **New order**, set a quantity and click **Place order**. Watch the latest order move through the pipeline. **Play trace** animates recorded events without resending them.
2. Select a row under **Recent orders** or search by ID in **Orders**. Inspect its event history and use **Cancel order & refund** on a confirmed order to restore stock.
3. Choose **Flash sale** for 2–150 buyers, each requesting one unit. Watch the results and choose **Refund** before finishing to return the units to inventory. Closing the dialog keeps a results banner in this tab.
4. Try **Decline** to see automatic compensation. For a recoverable failure, use **Dead letters → Simulate timeout → Place order** with stock available. Wait for all four attempts, then select **Replay**. The order should become confirmed. Refund it from **Orders** if you want the unit back.

The dashboard is embedded in the gateway binary. Restart the launcher or rebuild Compose after editing its HTML, CSS or JavaScript. No frontend build command is required.

## Run with Docker Compose

Install Docker with Compose v2 and Linux containers. From the repository root run the following command.

```powershell
docker compose up -d --build
docker compose ps -a
```

The `migrate` and `topics` containers should exit with code 0. They apply the SQL migrations and create six Kafka topics with four partitions each. The remaining services keep running. Test the running stack from PowerShell.

```powershell
powershell.exe -NoProfile -ExecutionPolicy RemoteSigned -File .\scripts\smoke.ps1
```

Use `docker compose logs -f gateway publisher payment` to follow the workflow. Stop with `docker compose down`. Named volumes preserve database and broker state across runs. Compose and the Windows launcher use independent data stores.

| Endpoint | What to inspect |
| --- | --- |
| [Readiness](http://127.0.0.1:8080/readyz) | Database connection and outbox schema |
| [Gateway metrics](http://127.0.0.1:8080/metrics) | HTTP latency and cache counters |
| [Grafana](http://127.0.0.1:3000/d/eventflow) | Provisioned EventFlow dashboard in Compose |
| [Prometheus](http://127.0.0.1:9090/targets) | All seven scrape targets in Compose |
| [Jaeger](http://127.0.0.1:16686) | Search for `eventflow-gateway` or paste the response's `X-Trace-ID` in Compose |

Readiness means the gateway can accept durable writes. Orders can remain pending while the broker or a worker is unavailable. The developer dashboard at `/` also works in Compose.

## Place an order

Both launchers use `local-demo` and `local-admin` for local development. Override `API_KEY` and `ADMIN_KEY` before starting to change them. Keep the demo on loopback.

```powershell
$url = 'http://127.0.0.1:8080'
$h = @{
    'X-API-Key' = 'local-demo'
    'Idempotency-Key' = [guid]::NewGuid().ToString()
    'Cache-Control' = 'no-cache'
}
Invoke-RestMethod "$url/readyz"
Invoke-RestMethod "$url/products/flash" -Headers $h
$body = '{"sku":"flash","quantity":2,"payment":"approve"}'
$order = Invoke-RestMethod "$url/orders" -Method Post -Headers $h -ContentType 'application/json' -Body $body
$order
```

A new order returns HTTP 202 with a pending ID. Poll the order or inspect the timeline until it reaches `confirmed` or `cancelled`.

```powershell
Invoke-RestMethod "$url/orders/$($order.id)" -Headers $h
Invoke-RestMethod "$url/orders/$($order.id)/events" -Headers $h | Format-Table
Invoke-RestMethod "$url/products/flash" -Headers $h
```

Once confirmed, request a refund. Recheck the order until it shows `cancelled`, `refunded` and `released`.

```powershell
Invoke-RestMethod "$url/orders/$($order.id)/cancel" -Method Post -Headers $h
Invoke-RestMethod "$url/orders/$($order.id)" -Headers $h
```

Use a fresh key for each purchase. Retrying the same POST with the same key and body returns the original order. Changing the body under that key returns 409. Pending orders cannot be cancelled. Repeated cancellations of a confirmed order only initiate one refund.

### Failure and replay

Replace `approve` with `decline` to simulate a rejected charge. The workflow releases the reservation and cancels the order. For a retryable timeout, run the following example. Use an available SKU.

```powershell
$h['Idempotency-Key'] = [guid]::NewGuid().ToString()
$body = '{"sku":"flash","quantity":1,"payment":"timeout"}'
$stuck = Invoke-RestMethod "$url/orders" -Method Post -Headers $h -ContentType 'application/json' -Body $body
$admin = $h.Clone()
$admin['X-Admin-Key'] = 'local-admin'
```

After four failed attempts the reservation stays held and its payment request appears in the failure list. Repeat these reads until the matching event appears.

```powershell
$history = Invoke-RestMethod "$url/orders/$($stuck.id)/events" -Headers $h
$eventId = ($history | Where-Object kind -eq 'inventory.reserved').id
$failed = Invoke-RestMethod "$url/admin/failures" -Headers $admin
$failed | Where-Object event_id -eq $eventId
```

Replaying the original payment request simulates provider recovery. The worker completes the authorization, resolves the failure and confirms the order. An already processed event keeps its ID and produces no additional business effects.

```powershell
Invoke-RestMethod "$url/admin/events/$eventId/replay" -Headers $admin -Method Post
Invoke-RestMethod "$url/orders/$($stuck.id)" -Headers $h
```

### Ingest application events

```powershell
$id = [guid]::NewGuid().ToString()
$batch = @(@{ id=$id; entity_id='flash'; type='product.viewed'; data=@{source='demo'} })
$json = ConvertTo-Json -InputObject $batch -Depth 5
Invoke-RestMethod "$url/events" -Headers $h -Method Post -ContentType 'application/json' -Body $json
Invoke-RestMethod "$url/events/$id" -Headers $h
```

The receipt gains a `processed_at` timestamp after Kafka delivery. The batch is atomic and supports 1–100 events, up to 512 KiB total and 32 KiB per data object. Supply canonical lowercase nonzero UUIDs. Event types, entity IDs, SKUs and order idempotency keys accept 1–100 ASCII letters, digits, dots, underscores or hyphens. Quantity must be 1–10000. Application events stay on `events.raw` and cannot invoke the internal order handlers.

## Architecture and limits

| Process | Responsibility | Native metrics port |
| --- | --- | --- |
| gateway | Authentication, rate limiting, orders, queries, ingestion and recovery HTTP routes | 8080 |
| publisher | Deliver committed outbox rows, including failure notices on `events.dlq` | 8081 |
| inventory | Reserve or release stock on `inventory.commands`, keyed by SKU | 8082 |
| payment | Simulate authorization, decline, timeout and refund on `payments.commands` | 8083 |
| order | Apply guarded transitions from `orders.events` | 8084 |
| notification | Record simulated deliveries from `notifications.events` | 8085 |
| ingestion | Persist processing receipts for `events.raw`, keyed by entity | 8086 |

- Order submission commits the checkout, immutable envelope and delivery in one PostgreSQL transaction. Acknowledgement means the event can survive a broker outage. The publisher sends batches of up to 64, removing them only after broker acknowledgement. A crash can cause redelivery.
- Each destination has one logical consumer group. Workers process partitions concurrently, preserving sequential processing inside a partition. The processed event ID, business effect and next event commit together before offsets advance. Conditional stock updates, unique payments and guarded releases protect against duplicate effects.
- Four delivery attempts use exponential backoff with jitter. Unresolved failures and the original payload stay in PostgreSQL. The admin API shows the newest 100 open failures. Replay requests are audited. Untrusted messages without matching history cannot be replayed.
- Redis uses a Lua token bucket with a default `RATE_LIMIT` of 200 requests per second. A Redis outage falls back to per-process limiting and database reads. Cached product and order views expire after two seconds. Use `Cache-Control: no-cache` for a fresh database view.
- This MVP runs one PostgreSQL instance, one Kafka broker and one shared API namespace. Payments and notifications are simulated. It has no multi-region failover, tenant isolation or real payment integrations. No production throughput target has been established.

## Flash-sale benchmarks

The [inventory comparison](docs/benchmarks.md#inventory-comparison) tested 60,000 orders in six local bursts. With eight products, splitting inventory requests across four partitions averaged 1,655 decisions/s, versus 1,553 on a single partition. Each trial used 32 clients and a single inventory worker.

To run just the comparison, use `.\run.cmd -Compare` in the prepared Windows workspace or `pwsh -NoProfile -File ./scripts/benchmark.ps1 -Compare` with the Compose prerequisites below. Both create an isolated stack without introducing outages. Stop the ordinary dashboard stack first.

The [benchmark report](docs/benchmarks.md) covers 100, 1,000 and 10,000 buyers, plus separate payment-worker and Kafka crashes. It tracks HTTP acceptance, time to a final order decision, payment accuracy and inventory conservation.

With Docker Compose v2, PowerShell 7, Go 1.26+ and k6 on your PATH, free ports 8080 and 55440 and run the following from the repository root.

```powershell
pwsh -NoProfile -File ./scripts/benchmark.ps1
```

This creates an isolated Compose project, kills and restarts only its own payment worker and broker, and removes the project and its volumes on exit. Reports stay in `results/<run-id>/`. The original Windows workspace also supports `.\run.cmd -Benchmark` with its portable dependencies and k6.

## Development and verification

Use Go 1.26+ and a disposable PostgreSQL instance whose test user can create a temporary database. Without `TEST_DATABASE_URL`, database-backed tests skip. The Go integration suite uses real PostgreSQL, a Kafka protocol test broker and a Redis test server. The smoke script exercises whichever stack is running.

```powershell
$env:TEST_DATABASE_URL = 'postgres://postgres:test@localhost:5432/postgres?sslmode=disable'
go vet ./...
go test -race -count=1 ./...
go test '-bench=FlashSale' '-benchtime=5x' -benchmem ./cmd/gateway
```

The original synchronous comparison remains in `cmd/gateway`. Its benchmark measures complete in-process HTTP test scenarios against PostgreSQL. The distributed executable is `cmd/eventflow`. CI runs both Go suites and a Compose smoke test. The separate Windows binary `.tools\EventFlow.exe` runs an optional lightweight demo with PostgreSQL, kfake and miniredis on port 8080 with its own data directory.
