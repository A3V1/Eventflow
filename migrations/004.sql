CREATE TABLE IF NOT EXISTS events.request_usage (
    day date PRIMARY KEY,
    used bigint NOT NULL CHECK (used > 0)
);
