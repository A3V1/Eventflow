-- Both timestamps use the PostgreSQL transaction clock. Each checkout must
-- have one terminal event and notification, even after broker redelivery.
WITH outcomes AS (
  SELECT c.id, c.created_at, c.status, c.reason, p.state AS payment,
         r.state AS reservation, c.quantity, r.quantity AS reserved_qty, r.sku=c.sku AS sku_matches,
         count(*) OVER (PARTITION BY c.sku) AS buyers,
         count(*) FILTER (WHERE c.status='confirmed') OVER (PARTITION BY c.sku) AS winners,
         h.created_at AS finished, n.kind, h.envelope->>'kind' AS event_kind,
         1000 * extract(epoch FROM h.created_at - c.created_at) AS ms
  FROM sales.checkouts c
  LEFT JOIN inventory.reservations r ON r.order_id=c.id
  LEFT JOIN billing.payments p ON p.order_id=c.id
  LEFT JOIN messaging.notifications n ON n.order_id=c.id
  LEFT JOIN events.history h ON h.entity=c.id::text AND h.topic='notifications.events'
  WHERE c.sku=ANY($1)
)
SELECT count(*),
       count(*) FILTER (WHERE status='confirmed'),
       count(*) FILTER (WHERE status='cancelled' AND reason='out_of_stock'),
       count(payment),
       (SELECT sum(stock) FROM inventory.products WHERE sku=ANY($1)),
       count(*) FILTER (WHERE (
         sku_matches AND quantity=1 AND reserved_qty=1
         AND buyers=$2::bigint AND winners=$2::bigint/2
         AND event_kind='order.'||status AND kind=event_kind AND ms>=0
         AND ((status='confirmed' AND payment='authorized' AND reservation='reserved')
           OR (status='cancelled' AND reason='out_of_stock' AND payment IS NULL AND reservation='rejected'))
       ) IS NOT TRUE),
       (SELECT count(*) FROM events.history h LEFT JOIN events.processed p ON p.event_id=h.id
        WHERE p.event_id IS NULL),
       (SELECT count(*) FROM events.failures),
       (SELECT count(*) FROM events.outbox),
       coalesce(count(*) / nullif(extract(epoch FROM max(finished)-min(created_at)),0),0)::float8,
       percentile_cont(ARRAY[0.50,0.95,0.99]) WITHIN GROUP (ORDER BY ms::float8),
       percentile_cont(ARRAY[0.50,0.95,0.99]) WITHIN GROUP (ORDER BY ms::float8)
         FILTER (WHERE status='confirmed')
FROM outcomes
