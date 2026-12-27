BEGIN READ ONLY;
DO $$
BEGIN
 IF NOT EXISTS (SELECT FROM inventory.products WHERE sku='flash')
    OR EXISTS (SELECT FROM inventory.products WHERE stock<0)
 THEN RAISE EXCEPTION 'Missing flash SKU or negative inventory'; END IF;
 IF EXISTS (
   SELECT FROM sales.checkouts c
   LEFT JOIN inventory.reservations r ON r.order_id=c.id
   LEFT JOIN billing.payments p ON p.order_id=c.id
   WHERE c.status='confirmed' AND
     (r.state IS DISTINCT FROM 'reserved' OR p.state IS DISTINCT FROM 'authorized'
      OR c.quantity IS DISTINCT FROM r.quantity OR c.sku IS DISTINCT FROM r.sku)
 ) THEN RAISE EXCEPTION 'Confirmed checkout missing reservation or authorization'; END IF;
END $$;
SELECT (SELECT count(*) FROM sales.checkouts) AS orders,
       (SELECT count(*) FROM events.history) AS events,
       (SELECT count(*) FROM events.processed) AS receipts,
       (SELECT count(*) FROM events.outbox) AS queued,
       (SELECT count(*) FROM events.failures WHERE resolved_at IS NULL) AS open_failures,
       (SELECT count(*) FROM events.deliveries WHERE status IN ('pending','sending','failed')) AS outstanding_webhooks,
       (SELECT count(*) FROM events.webhook_hours) AS measured_hours;
COMMIT;
