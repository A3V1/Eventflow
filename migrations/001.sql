BEGIN;
CREATE SCHEMA IF NOT EXISTS inventory;
CREATE SCHEMA IF NOT EXISTS sales;

CREATE TABLE IF NOT EXISTS inventory.products (
 sku text PRIMARY KEY,
 stock integer NOT NULL CHECK(stock >= 0)
);

CREATE TABLE IF NOT EXISTS sales.orders (
 id uuid PRIMARY KEY,
 request_key text UNIQUE NOT NULL,
 sku text NOT NULL REFERENCES inventory.products,
 quantity integer NOT NULL CHECK(quantity > 0),
 status text NOT NULL CHECK(status IN ('confirmed','cancelled')),
 created_at timestamptz NOT NULL DEFAULT now()
);

INSERT INTO inventory.products VALUES ('flash',100) ON CONFLICT DO NOTHING;
COMMIT;
