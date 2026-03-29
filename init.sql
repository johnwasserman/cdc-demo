-- Shipper demo schema — run by db-init on every `docker compose up`.
-- Uses CREATE TABLE IF NOT EXISTS so it is safe to re-run after outages
-- or reboots without touching existing data.
-- ShadowTraffic runs with tablePolicy: "manual" and only writes data.

CREATE TABLE IF NOT EXISTS retailers (
    retailer_id       uuid        PRIMARY KEY,
    business_name     text        NOT NULL,
    email             text,
    phone             text,
    warehouse_street  text,
    warehouse_city    text,
    warehouse_state   text,
    warehouse_zip     text,
    warehouse_country text,
    created_at        timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id     uuid        PRIMARY KEY,
    customer_number bigint,
    name            text        NOT NULL,
    email           text,
    phone           text,
    street          text,
    city            text,
    state           text,
    zip             text,
    country         text,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS packages (
    package_id  uuid        PRIMARY KEY,
    retailer_id uuid,
    weight_lbs  numeric(8, 2),
    length_in   numeric(6, 1),
    width_in    numeric(6, 1),
    height_in   numeric(6, 1),
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS orders (
    order_id     uuid        PRIMARY KEY,
    order_number bigint,
    retailer_id  uuid,
    customer_id  uuid,
    package_id   uuid,
    priority     text        NOT NULL,
    status       text        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);

-- Indexes useful for demo queries (IF NOT EXISTS makes these re-run safe)
CREATE INDEX IF NOT EXISTS orders_status_idx      ON orders (status);
CREATE INDEX IF NOT EXISTS orders_customer_idx    ON orders (customer_id);
CREATE INDEX IF NOT EXISTS orders_retailer_idx    ON orders (retailer_id);
CREATE INDEX IF NOT EXISTS orders_created_idx     ON orders (created_at DESC);
CREATE INDEX IF NOT EXISTS customers_created_idx  ON customers (created_at DESC);
CREATE INDEX IF NOT EXISTS packages_retailer_idx  ON packages (retailer_id);

-- ─────────────────────────────────────────────────────────────────────────────
-- CDC — Debezium / Confluent Cloud Postgres Source connector
--
-- Replica identity: DEFAULT means Debezium uses the primary key to identify
-- rows in UPDATE and DELETE events. All four tables have explicit PKs so this
-- is already the Postgres default, but declared here explicitly for clarity.
-- ─────────────────────────────────────────────────────────────────────────────
ALTER TABLE retailers REPLICA IDENTITY DEFAULT;
ALTER TABLE customers REPLICA IDENTITY DEFAULT;
ALTER TABLE packages  REPLICA IDENTITY DEFAULT;
ALTER TABLE orders    REPLICA IDENTITY DEFAULT;

-- Publication used by the pgoutput plugin. Debezium reads only the tables
-- listed here. DROP first so this block stays idempotent across restarts.
DROP PUBLICATION IF EXISTS shipper_pub;
CREATE PUBLICATION shipper_pub
    FOR TABLE retailers, customers, packages, orders;
