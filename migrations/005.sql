BEGIN;
CREATE TABLE IF NOT EXISTS events.api_keys (
 id uuid PRIMARY KEY,
 name text NOT NULL,
 digest bytea NOT NULL UNIQUE,
 created_at timestamptz NOT NULL DEFAULT now(),
 revoked_at timestamptz
);
CREATE TABLE IF NOT EXISTS events.subscriptions (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 source text NOT NULL CHECK (source IN ('app','system')),
 type text NOT NULL,
 target text NOT NULL,
 destination text NOT NULL,
 secret text NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now(),
 disabled_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS active_subscriptions
 ON events.subscriptions(source,type,target) WHERE disabled_at IS NULL;
CREATE TABLE IF NOT EXISTS events.deliveries (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 subscription_id uuid NOT NULL REFERENCES events.subscriptions,
 event_id uuid NOT NULL REFERENCES events.history,
 status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','sending','delivered','failed','cancelled')),
 attempts int NOT NULL DEFAULT 0,
 replays int NOT NULL DEFAULT 0,
 last_result text,
 due_at timestamptz NOT NULL DEFAULT now(),
 created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(subscription_id,event_id)
);
CREATE INDEX IF NOT EXISTS deliveries_due ON events.deliveries(due_at) WHERE status IN ('pending','sending');
CREATE INDEX IF NOT EXISTS deliveries_recent ON events.deliveries(created_at DESC);
-- The worker's inbox insert and the complete fan-out commit together.
CREATE OR REPLACE FUNCTION events.route_processed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 INSERT INTO events.deliveries(subscription_id,event_id)
 SELECT s.id,h.id FROM events.history h JOIN events.subscriptions s
 ON s.source=CASE WHEN h.topic='events.raw' THEN 'app' ELSE 'system' END
 AND s.type IN ('*',CASE WHEN h.topic='events.raw' THEN h.envelope->>'type' ELSE h.envelope->>'kind' END)
 WHERE h.id=NEW.event_id AND s.disabled_at IS NULL
 ON CONFLICT DO NOTHING;
 RETURN NEW;
END $$;
CREATE OR REPLACE TRIGGER route_processed AFTER INSERT ON events.processed
 FOR EACH ROW EXECUTE FUNCTION events.route_processed();
COMMIT;
