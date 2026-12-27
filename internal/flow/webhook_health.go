package flow

// Record an outcome only if this attempt still owns its lease. A cancelled or
// superseded send must not contribute another terminal outcome.
const finishWebhook = `WITH finished AS (
 UPDATE events.deliveries SET status=$2,last_result=$3,updated_at=now(),
 due_at=now()+make_interval(secs=>$4) WHERE id=$1 AND status='sending' AND attempts=$5
 RETURNING status
)
INSERT INTO events.webhook_hours AS h (bucket, delivered, failed, retries, timed, duration_us)
SELECT date_trunc('hour',now(),'UTC'), (status='delivered')::int, (status='failed')::int,
 (status='pending')::int, ($6::bigint IS NOT NULL)::int, coalesce($6::bigint,0)
FROM finished WHERE status <> 'cancelled'
ON CONFLICT (bucket) DO UPDATE SET
 delivered=h.delivered+excluded.delivered, failed=h.failed+excluded.failed,
 retries=h.retries+excluded.retries, timed=h.timed+excluded.timed,
 duration_us=h.duration_us+excluded.duration_us`

// Both the admin console and Prometheus see the same queue. Scheduled backoff
// and valid sending leases only become overdue once their deadline passes.
const webhookQueue = `SELECT
 (SELECT count(*) FROM events.deliveries d JOIN events.subscriptions s ON s.id=d.subscription_id
  WHERE d.status='failed' AND s.disabled_at IS NULL) AS failed,
 count(*) AS pending,
 greatest(0, floor(extract(epoch FROM now()-min(due_at)))) AS overdue_seconds
 FROM events.deliveries WHERE status IN ('pending','sending')`

const webhookHealth = `WITH queue AS (` + webhookQueue + `),
 hours AS (
 SELECT t AS bucket, coalesce(h.delivered,0) AS delivered, coalesce(h.failed,0) AS failed,
 coalesce(h.retries,0) AS retries, coalesce(h.timed,0) AS timed, coalesce(h.duration_us,0) AS duration_us
 FROM generate_series(date_trunc('hour',now(),'UTC')-interval '23 hours',
 date_trunc('hour',now(),'UTC'),interval '1 hour') t
 LEFT JOIN events.webhook_hours h ON h.bucket=t
)
SELECT jsonb_build_object('queue',(SELECT to_jsonb(q) FROM queue q),
 'hours',jsonb_agg(to_jsonb(hours) ORDER BY bucket)) FROM hours`
