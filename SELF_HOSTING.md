# Connect an application to EventFlow

A developer can use EventFlow to move work out of a request handler. For example, a booking service confirms a ticket in its own database, then publishes an event for email and reporting. Each subscriber gets its own delivery record. If the report service fails, the email delivery can still succeed. The booking service remains responsible for the booking itself. Use an outbox in that service if the event must survive a crash between saving the booking and publishing it.

This walkthrough runs two local applications. EventFlow receives a `cart.created` event. A separate Go receiver verifies its signature and writes the delivery ID to its log. No cloud account, public URL or third-party webhook service is required.

## 1. Start a project

Use Docker Compose with Linux containers, run the commands from the repository root and leave the ports in [compose.yaml](compose.yaml) free. The single-tenant setup gives you one project. To provision multiple projects, follow [Run two tenants locally](README.md#run-two-tenants-locally) and replace `default` below with the appropriate tenant ID.

Add this line to your local, ignored `.env` file. Preserve any other settings.

```dotenv
WEBHOOK_TARGETS='{"default":{"audit":"http://receiver:8090/receive"}}'
```

```sh
docker compose up -d --build
docker compose ps -a
```

Wait for [readiness](http://127.0.0.1:8080/readyz) to return `ready`. The migration and topic jobs should exit successfully. The receiver starts in step 3.

## 2. Issue credentials and subscribe

1. Open the [developer console](http://127.0.0.1:8080/developers). For the default loopback demo enter `local-demo` and `local-admin`, then click **Load project**. If you changed those values, use the configured project keys.
2. Create a publisher key named `checkout`. Save the returned key privately before dismissing it. It can only submit application events. Keep the project and admin keys out of client applications.
3. Under **Subscriptions**, select **Application events**, enter `cart.created`, choose `audit` and click **Subscribe**. Copy the signing secret to a new line in the same local `.env` file as `WEBHOOK_SECRET=...`. This is the receiver's secret, separate from the publisher key.
4. Each new secret appears once. If you lose one, revoke the key or disable the subscription and create a replacement.

## 3. Receive your first event

```sh
docker compose -f compose.yaml -f sdk/compose.yaml up -d --build receiver
```

In the console click **Send events**. The sample JSON already has a UUID. A 202 response means the gateway saved the batch. Click **Look up event** for the processing receipt. Then click **Refresh deliveries** until the audit row shows `delivered` and HTTP 204.

```sh
docker compose -f compose.yaml -f sdk/compose.yaml logs --tail 10 receiver
```

Look for `verified delivery=` and the event ID. Send the unchanged JSON again. There should still be one delivery. Click **New example** to create a different event.

## 4. Test failure and recovery

Stop the receiver, send a fresh example, then refresh the delivery list. The publisher makes up to four attempts with delays of 1, 2 and 4 seconds after transient failures. A request can take up to 5 seconds. Wait for the failed row before restarting.

```sh
docker compose -f compose.yaml -f sdk/compose.yaml stop receiver
# Send a new event in the console and wait for failed status.
docker compose -f compose.yaml -f sdk/compose.yaml start receiver
```

Click **Replay** beside that row and refresh. The delivery should succeed with its original delivery ID. Replaying a webhook is separate from replaying an internal Kafka failure on the order dashboard.

In [Delivery history](http://127.0.0.1:8080/developers#history), select **Failed** to search across the whole project. Narrow the results by destination or paste a full event UUID. **Older** and **Newer** move through ten matches at a time. Counts apply to the visible page. Selecting an event ID clears the other filters to show all destinations for that event. Only failed deliveries on active subscriptions can be replayed.

## 5. Publish from Go

The [SDK](sdk/client.go) is a separate Go module. Run the included publisher from PowerShell 7 with Go 1.22 or later.

```powershell
cd sdk
$env:EVENTFLOW_KEY = Read-Host 'Publisher key' -MaskInput
go run ./examples/publish
Remove-Item Env:EVENTFLOW_KEY
cd ..
```

For another Go project, point the module at your local checkout until a release is published. Run these commands in the consuming module and adjust the relative path.

```sh
go mod edit -replace github.com/A3V1/Eventflow/sdk=../Eventflow/sdk
go get github.com/A3V1/Eventflow/sdk
```

Import `eventflow "github.com/A3V1/Eventflow/sdk"`. Use the same event object for retries. Changing the contents while keeping its ID results in HTTP 409.

```go
client := eventflow.Client{BaseURL: "http://127.0.0.1:8080", APIKey: os.Getenv("EVENTFLOW_KEY")}
event, err := eventflow.NewEvent("cart-42", "cart.created", map[string]any{"items": 2})
if err != nil {
    return err
}
return client.Publish(ctx, event)
```

## API reference

Use `X-API-Key` for every route below. Admin routes also require `X-Admin-Key` for the same project. JSON request bodies use `Content-Type: application/json`.

| Request | Purpose |
| --- | --- |
| POST /events | Submit 1–100 events with a UUID `id`, `entity_id`, `type` and object `data`. Accepts publisher keys. |
| GET /events/{id} | Read a saved event and processing receipt using a project key. |
| GET /admin/targets | List approved destination names. |
| POST /admin/keys | Issue a publisher key using `{"name":"checkout"}`. |
| GET /admin/keys | Inspect key IDs and revocation dates. |
| DELETE /admin/keys/{id} | Revoke a publisher key. |
| POST /admin/subscriptions | Subscribe with `{"source":"app","type":"cart.created","target":"audit"}`. |
| GET /admin/subscriptions | List active and disabled subscriptions. |
| DELETE /admin/subscriptions/{id} | Disable future sends and cancel queued deliveries. An in-flight request can still arrive. |
| GET /admin/deliveries | Search delivery history, including attempt counts, results and whether the subscription is active. |
| POST /admin/deliveries/{id}/replay | Retry one failed delivery belonging to an active subscription. |

A type matches exactly or uses `*` for all types in its source. The `app` source matches caller-supplied types. The `system` source matches internal workflow kinds such as `order.confirmed`. Sending an application event named `order.confirmed` cannot impersonate an internal payment or order transition. Subscriptions apply at processing time. Overlapping subscriptions each receive a delivery.

### Search delivery history

`GET /admin/deliveries?status=failed&target=audit&limit=10` returns a JSON array, newest first. All parameters are optional. Combine `status` (pending, sending, delivered, failed or cancelled), `target` (exact name) and `event_id` (event UUID). The default limit is 100 and the allowed range is 1–100.

When more matches exist, the response includes an `X-Next-Cursor` header. Pass that value as `cursor` on the next request with the same filters. Stop when the header is absent. The cursor uses the last visible delivery's creation time and ID for ordering. Replay can change a delivery's status while you browse. Omit the cursor to refresh from the newest match.

## Running your own receiver

Use an HTTPS URL you control in `WEBHOOK_TARGETS` for real integrations. Restart the gateway and publisher after changing the configuration. A target name is bound to its original URL when subscribed. To change that URL, disable the old subscription and create a new one. Redirects are refused. Network errors, HTTP 408, 429 and 5xx are retryable. Other non-2xx responses fail immediately.

The POST body is the stored EventFlow envelope. Pass the exact request bytes and headers to `eventflow.Verify` before decoding. See the [receiver example](sdk/examples/receiver/main.go). The signature is hex HMAC-SHA256 over the timestamp, a dot, the delivery UUID, a dot and the raw bytes. Use the signing secret as its literal text. Headers are `X-EventFlow-Timestamp` (Unix seconds), `X-EventFlow-Delivery` and `X-EventFlow-Signature`. The helper allows five minutes of clock skew.

Delivery is at least once. Store the delivery ID with a unique constraint in the same transaction as the receiving application's business change. Return 2xx after committing. This also handles a lost acknowledgement. The sample receiver only verifies and logs.

## Operations and cleanup

Keep the demo on loopback. Replace demo credentials, protect the database and backups, and use TLS before sharing an installation. Publisher keys are stored as digests. Signing secrets must remain readable to the publisher and are stored in PostgreSQL. Protect access to it. The demo receiver supports one signing secret at a time.

If the target list is empty, check the project name in `.env` and recreate the gateway and publisher. If accepted events stall, check `docker compose logs --tail 50 ingestion publisher`. If verification fails with 401, check the signing secret and receiver clock.

```sh
docker compose -f compose.yaml -f sdk/compose.yaml down
```

This preserves the database and broker volumes. Remove the example secret from your local environment when done. For only the base stack, use `docker compose down`.
