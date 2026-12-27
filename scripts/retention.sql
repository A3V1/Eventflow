-- Opt-in housekeeping for the default project. Preserve all replay and deduplication state.
BEGIN;
SET LOCAL lock_timeout = '3s';
DELETE FROM events.webhook_hours
 WHERE bucket < date_trunc('hour',now(),'UTC') - interval '720 hours';
DELETE FROM events.request_usage
 WHERE day < (now() AT TIME ZONE 'UTC')::date - 90;
COMMIT;
