CREATE INDEX IF NOT EXISTS recent_checkouts ON sales.checkouts(created_at DESC,id DESC);
CREATE INDEX IF NOT EXISTS checkout_batch ON sales.checkouts(request_key text_pattern_ops);
