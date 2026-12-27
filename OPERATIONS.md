# Database recovery and retention

This procedure targets the default single-project [Compose stack](compose.yaml). Use a POSIX shell from the repository root. On Windows use Git Bash with Docker Desktop. Run with the database service up. The helper uses the PostgreSQL tools inside that container.

## Make a backup and rehearse a restore

```sh
snapshot=$(sh scripts/recovery.sh backup)
echo "$snapshot"
sh scripts/recovery.sh verify "$snapshot"
```

The backup command writes a custom-format PostgreSQL dump in a unique ignored directory under `backups/` and validates its table of contents. Copy verified backups to encrypted storage outside this host. Treat the dump as sensitive because it includes event payloads and signing secrets. Keep the configuration and keys separately.

Use only trusted dumps. Verification creates an isolated database, restores the full archive, runs [read-only checks](scripts/verify-restore.sql), prints counts and removes that temporary database. It leaves the source database intact. Compare the counts to the source at the time of backup. A passing check validates a subset of business invariants. The helper covers PostgreSQL only. Kafka offsets, Redis state and deployment configuration are outside the archive.

## Recover after data loss

1. Pause producers and workers. Preserve the damaged environment for investigation. Choose the latest verified snapshot and record the interval of potential data loss.
2. Start a separate, empty Compose project on an isolated host with matching application and database versions. Start only `db`. Restore the trusted archive into the empty database.

```sh
docker compose up -d db
# Wait for db to be healthy. Set snapshot to the trusted archive path on this host.
docker compose exec -T db pg_restore -U eventflow -d eventflow --exit-on-error --single-transaction --no-owner --no-privileges < "$snapshot"
docker compose exec -T db psql -X -v ON_ERROR_STOP=1 -U eventflow -d eventflow < scripts/verify-restore.sql
```

3. Reconcile inventory and outstanding payments with the source of truth. Identify events without receipts. Some may already have left the outbox before the snapshot. A fresh broker will lack those records. Check the event history and failure list before requeueing trusted IDs via the admin replay API. Preserve event IDs and delivery IDs during reconciliation.
4. Keep external destinations disconnected until receiver-side deduplication and outstanding deliveries have been reviewed. Use fresh Redis state and isolated Kafka topics. Start the stack, check readiness and lag, then run a controlled test before redirecting clients. Avoid running two publishers against the same destinations during cutover.

## Retention

The [housekeeping script](scripts/retention.sql) is opt-in. After verifying a backup, run `sh scripts/recovery.sh retention` to remove webhook hourly aggregates older than 720 hours and daily quota entries older than 90 UTC days. Those windows are defaults for this demo. No production schedule is installed.

Event history, receipts, delivery records, failures and replay records are retained indefinitely. Deleting them independently could break replay or allow duplicate effects. Monitor database growth and agree on an archive and deduplication window before pruning those tables. Keep at least one verified off-host backup before expiring older copies.
