BEGIN;
CREATE SCHEMA IF NOT EXISTS billing;
CREATE SCHEMA IF NOT EXISTS messaging;
CREATE SCHEMA IF NOT EXISTS events;

-- Separate from the synchronous sales.orders table for side-by-side testing.
CREATE TABLE IF NOT EXISTS sales.checkouts (
 id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
 request_key text UNIQUE NOT NULL,
 sku text NOT NULL REFERENCES inventory.products,
 quantity integer NOT NULL CHECK (quantity BETWEEN 1 AND 10000),
 simulation text NOT NULL CHECK (simulation IN ('approve','decline','timeout')),
 status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending','confirmed','refunding','cancelled')),
 reason text NOT NULL DEFAULT '',
 created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inventory.reservations (
 order_id uuid PRIMARY KEY,
 sku text NOT NULL REFERENCES inventory.products,
 quantity integer NOT NULL CHECK (quantity > 0),
 state text NOT NULL CHECK (state IN ('reserved','released','rejected'))
);
CREATE TABLE IF NOT EXISTS billing.payments (
 order_id uuid PRIMARY KEY,
 state text NOT NULL CHECK (state IN ('authorized','declined','refunded')),
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS messaging.notifications (
 order_id uuid NOT NULL,
 kind text NOT NULL,
 sent_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY(order_id,kind)
);

CREATE TABLE IF NOT EXISTS events.history (
 seq bigserial UNIQUE,
 id uuid PRIMARY KEY,
 entity text NOT NULL,
 topic text NOT NULL,
 partition_key text NOT NULL,
 envelope jsonb NOT NULL,
 created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS history_entity ON events.history(entity,seq);
CREATE TABLE IF NOT EXISTS events.outbox (
 seq bigserial PRIMARY KEY,
 event_id uuid NOT NULL REFERENCES events.history,
 traceparent text NOT NULL,
 queued_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS pending_event ON events.outbox(event_id);
CREATE TABLE IF NOT EXISTS events.processed (
 event_id uuid PRIMARY KEY REFERENCES events.history,
 processed_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS events.failures (
 id uuid PRIMARY KEY,
 event_id uuid REFERENCES events.history,
 topic text NOT NULL,
 source text UNIQUE NOT NULL,
 payload bytea NOT NULL,
 message text NOT NULL,
 attempts integer NOT NULL,
 failed_at timestamptz NOT NULL DEFAULT now(),
 resolved_at timestamptz
);
CREATE INDEX IF NOT EXISTS open_failures ON events.failures(event_id) WHERE resolved_at IS NULL;
CREATE TABLE IF NOT EXISTS events.replays (
 id bigserial PRIMARY KEY,
 event_id uuid NOT NULL REFERENCES events.history,
 requested_at timestamptz NOT NULL DEFAULT now()
);
COMMIT;
