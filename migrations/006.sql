BEGIN;
-- Fan-out can create many deliveries with the same transaction timestamp.
CREATE INDEX IF NOT EXISTS deliveries_page ON events.deliveries(created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS deliveries_status_page ON events.deliveries(status, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS deliveries_event ON events.deliveries(event_id);
CREATE INDEX IF NOT EXISTS deliveries_subscription_page ON events.deliveries(subscription_id, created_at DESC, id DESC);
COMMIT;
