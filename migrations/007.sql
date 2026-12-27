BEGIN;
-- One aggregate per UTC hour per project. Replays preserve earlier outcomes.
CREATE TABLE IF NOT EXISTS events.webhook_hours (
 bucket timestamptz PRIMARY KEY,
 delivered bigint NOT NULL,
 failed bigint NOT NULL,
 retries bigint NOT NULL,
 timed bigint NOT NULL,
 duration_us bigint NOT NULL
);
COMMIT;
