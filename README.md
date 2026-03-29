# Shipper Demo

A self-sustaining synthetic dataset for sales engineering demos, built on AWS RDS PostgreSQL with real-time CDC flowing into Confluent Cloud via Debezium, materialized in Flink SQL.

---

## What is this?

**Shipper** is a fictional parcel-shipping startup. The demo generates a continuous stream of realistic transactional data:

| Table | Volume | Notes |
|---|---|---|
| `retailers` | 500 rows (seeded once) | The businesses that ship with Shipper |
| `customers` | ~1,000 new/day | End consumers receiving packages |
| `packages` | ~1,000 new/day | Physical parcel records |
| `orders` | ~1,000 new/day | Each order moves through a status lifecycle in real-time |

Orders progress through a state machine: `label_created` → `package_collected` → `in_transit` → `out_for_delivery` → `delivered`.

All changes in Postgres are captured via Debezium CDC and published to Confluent Cloud Kafka topics, then materialized as queryable Flink SQL tables.

---

## Prerequisites

| Tool | Install |
|---|---|
| Docker Desktop | https://www.docker.com/products/docker-desktop |
| Confluent CLI | `brew install confluentinc/tap/cli` or https://docs.confluent.io/confluent-cli/current/install.html |
| AWS RDS Postgres | Instance with logical replication enabled (see below) |
| ShadowTraffic license | https://shadowtraffic.io — license key goes in `license.env` |
| Python 3 | Included with macOS; used by `deploy-cdc.sh` for credential injection |

### RDS requirements

Your RDS Postgres instance needs two parameter group settings (requires instance reboot):

```
rds.logical_replication  = 1
max_slot_wal_keep_size   = 51200    (50 GB)
```

---

## First-time setup

### 1. Clone / copy this folder to your machine

```bash
cd /path/to/Demo
```

### 2. Create your `.env` file

Copy the template and fill in your values:

```bash
cp .env.example .env
```

Open `.env` in your editor and fill in every variable. All variables are explained in `.env.example`. Alternatively, leave values blank and the scripts will prompt you interactively when you run them.

Required variables:

```
PG_HOST                 # RDS hostname
PG_PORT                 # 5432
PG_USER                 # Postgres master username
PG_PASSWORD             # Postgres master password
PG_DB                   # shipper  (database name — created automatically)

CC_ENV_ID               # Confluent Cloud environment ID  (env-XXXXXX)
CC_CLUSTER_ID           # Confluent Cloud cluster ID      (lkc-XXXXXX)
CC_API_KEY              # Cluster API key
CC_API_SECRET           # Cluster API secret

CC_SERVICE_ACCOUNT_ID   # Service account for the connector  (sa-XXXXXX)
CC_KAFKA_ENDPOINT       # Kafka bootstrap endpoint
CC_KAFKA_REGION         # AWS region of your Kafka cluster  (e.g. us-west-2)
```

### 3. Create your `license.env` file

```bash
cat > license.env <<'EOF'
SHADOWTRAFFIC_LICENSE=<your-license-key>
EOF
```

---

## Start the demo

```bash
bash start.sh
```

This starts three Docker containers:

- **db-init** — creates the `shipper` database and schema on RDS (one-shot, exits after)
- **shadowtraffic** — continuously generates data
- **trimmer** — runs every 6 hours, deletes data older than 72 hours

On the first run, the script checks for all required Postgres variables and `license.env`. Any missing values will be prompted interactively and saved to `.env` for future runs.

---

## Deploy CDC (one-time)

Run this once after starting the demo stack for the first time. It is safe to re-run — all steps are idempotent.

```bash
bash deploy-cdc.sh
```

This script:

1. Prompts for any missing credentials (saved to `.env` for next time)
2. Authenticates the Confluent CLI
3. Grants Kafka ACLs to the connector service account
4. Deploys the `shipper-postgres-cdc` Debezium connector to Confluent Cloud
5. Sets size-based retention (350 GB per topic) on all four CDC topics

After deployment, the connector begins capturing changes from the `shipper_pub` Postgres publication and publishing them to:

```
shipper.public.retailers
shipper.public.customers
shipper.public.packages
shipper.public.orders
```

---

## Flink materialization (one-time)

Run these SQL statements in Confluent Cloud Flink to create like-for-like materialized tables from the CDC topics. You can run them via the Confluent Cloud UI (Flink → SQL workspace) or the CLI.

**Before running:** substitute the three placeholders below with your own values.

| Placeholder | Where to find it |
|---|---|
| `<your-environment>` | Confluent Cloud UI → Environments → your environment name |
| `<your-database>` | The Flink database (catalog) mapped to your Kafka cluster — visible in Flink → SQL workspace |
| `<your-compute-pool>` | Confluent Cloud UI → Flink → Compute pools → your pool name |

> **CLI tip:** set your context first so you don't have to specify it on every statement:
> ```bash
> confluent flink shell --environment <your-environment> --database <your-database> --compute-pool <your-compute-pool>
> ```

### Create tables

Replace `` `<your-environment>` `` and `` `<your-database>` `` throughout.

```sql
CREATE TABLE `<your-environment>`.`<your-database>`.`retailers` (
  retailer_id       STRING,
  business_name     STRING,
  email             STRING,
  phone             STRING,
  warehouse_street  STRING,
  warehouse_city    STRING,
  warehouse_state   STRING,
  warehouse_zip     STRING,
  warehouse_country STRING,
  created_at        TIMESTAMP(6) WITH LOCAL TIME ZONE,
  PRIMARY KEY (retailer_id) NOT ENFORCED
) WITH (
  'kafka.retention.time' = '0'
);

CREATE TABLE `<your-environment>`.`<your-database>`.`customers` (
  customer_id     STRING,
  customer_number BIGINT,
  name            STRING,
  email           STRING,
  phone           STRING,
  street          STRING,
  city            STRING,
  state           STRING,
  zip             STRING,
  country         STRING,
  created_at      TIMESTAMP(6) WITH LOCAL TIME ZONE,
  PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
  'kafka.retention.time' = '0'
);

CREATE TABLE `<your-environment>`.`<your-database>`.`packages` (
  package_id  STRING,
  retailer_id STRING,
  weight_lbs  STRING,
  length_in   STRING,
  width_in    STRING,
  height_in   STRING,
  created_at  TIMESTAMP(6) WITH LOCAL TIME ZONE,
  PRIMARY KEY (package_id) NOT ENFORCED
) WITH (
  'kafka.retention.time' = '0'
);

CREATE TABLE `<your-environment>`.`<your-database>`.`orders` (
  order_id     STRING,
  order_number BIGINT,
  retailer_id  STRING,
  customer_id  STRING,
  package_id   STRING,
  priority     STRING,
  status       STRING,
  created_at   TIMESTAMP(6) WITH LOCAL TIME ZONE,
  updated_at   TIMESTAMP(6) WITH LOCAL TIME ZONE,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'kafka.retention.time' = '0'
);
```

### Start INSERT jobs

These continuously populate the materialized tables by reading CDC events from the raw Kafka topics. Replace the catalog/database placeholders as above.

```sql
INSERT INTO `<your-environment>`.`<your-database>`.`retailers`
SELECT
  JSON_VALUE(CAST(val AS STRING), '$.after.retailer_id'),
  JSON_VALUE(CAST(val AS STRING), '$.after.business_name'),
  JSON_VALUE(CAST(val AS STRING), '$.after.email'),
  JSON_VALUE(CAST(val AS STRING), '$.after.phone'),
  JSON_VALUE(CAST(val AS STRING), '$.after.warehouse_street'),
  JSON_VALUE(CAST(val AS STRING), '$.after.warehouse_city'),
  JSON_VALUE(CAST(val AS STRING), '$.after.warehouse_state'),
  JSON_VALUE(CAST(val AS STRING), '$.after.warehouse_zip'),
  JSON_VALUE(CAST(val AS STRING), '$.after.warehouse_country'),
  CAST(REPLACE(REPLACE(JSON_VALUE(CAST(val AS STRING), '$.after.created_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(6) WITH LOCAL TIME ZONE)
FROM `<your-environment>`.`<your-database>`.`shipper.public.retailers`
WHERE JSON_VALUE(CAST(val AS STRING), '$.op') IN ('c', 'u', 'r');

INSERT INTO `<your-environment>`.`<your-database>`.`customers`
SELECT
  JSON_VALUE(CAST(val AS STRING), '$.after.customer_id'),
  CAST(JSON_VALUE(CAST(val AS STRING), '$.after.customer_number') AS BIGINT),
  JSON_VALUE(CAST(val AS STRING), '$.after.name'),
  JSON_VALUE(CAST(val AS STRING), '$.after.email'),
  JSON_VALUE(CAST(val AS STRING), '$.after.phone'),
  JSON_VALUE(CAST(val AS STRING), '$.after.street'),
  JSON_VALUE(CAST(val AS STRING), '$.after.city'),
  JSON_VALUE(CAST(val AS STRING), '$.after.state'),
  JSON_VALUE(CAST(val AS STRING), '$.after.zip'),
  JSON_VALUE(CAST(val AS STRING), '$.after.country'),
  CAST(REPLACE(REPLACE(JSON_VALUE(CAST(val AS STRING), '$.after.created_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(6) WITH LOCAL TIME ZONE)
FROM `<your-environment>`.`<your-database>`.`shipper.public.customers`
WHERE JSON_VALUE(CAST(val AS STRING), '$.op') IN ('c', 'u', 'r');

INSERT INTO `<your-environment>`.`<your-database>`.`packages`
SELECT
  JSON_VALUE(CAST(val AS STRING), '$.after.package_id'),
  JSON_VALUE(CAST(val AS STRING), '$.after.retailer_id'),
  JSON_VALUE(CAST(val AS STRING), '$.after.weight_lbs'),
  JSON_VALUE(CAST(val AS STRING), '$.after.length_in'),
  JSON_VALUE(CAST(val AS STRING), '$.after.width_in'),
  JSON_VALUE(CAST(val AS STRING), '$.after.height_in'),
  CAST(REPLACE(REPLACE(JSON_VALUE(CAST(val AS STRING), '$.after.created_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(6) WITH LOCAL TIME ZONE)
FROM `<your-environment>`.`<your-database>`.`shipper.public.packages`
WHERE JSON_VALUE(CAST(val AS STRING), '$.op') IN ('c', 'u', 'r')
AND JSON_VALUE(CAST(val AS STRING), '$.after.weight_lbs') NOT LIKE '%=%';

INSERT INTO `<your-environment>`.`<your-database>`.`orders`
SELECT
  JSON_VALUE(CAST(val AS STRING), '$.after.order_id'),
  CAST(JSON_VALUE(CAST(val AS STRING), '$.after.order_number') AS BIGINT),
  JSON_VALUE(CAST(val AS STRING), '$.after.retailer_id'),
  JSON_VALUE(CAST(val AS STRING), '$.after.customer_id'),
  JSON_VALUE(CAST(val AS STRING), '$.after.package_id'),
  JSON_VALUE(CAST(val AS STRING), '$.after.priority'),
  JSON_VALUE(CAST(val AS STRING), '$.after.status'),
  CAST(REPLACE(REPLACE(JSON_VALUE(CAST(val AS STRING), '$.after.created_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(6) WITH LOCAL TIME ZONE),
  CAST(REPLACE(REPLACE(JSON_VALUE(CAST(val AS STRING), '$.after.updated_at'), 'T', ' '), 'Z', '') AS TIMESTAMP(6) WITH LOCAL TIME ZONE)
FROM `<your-environment>`.`<your-database>`.`shipper.public.orders`
WHERE JSON_VALUE(CAST(val AS STRING), '$.op') IN ('c', 'u', 'r');
```

---

## Day-to-day operations

| Action | Command |
|---|---|
| Start / resume (after any outage or reboot) | `bash start.sh` |
| Stop for maintenance | `bash stop.sh` |
| Check running services | `docker compose ps` |
| View ShadowTraffic logs | `docker compose logs -f shadowtraffic` |
| View trimmer logs | `docker compose logs -f trimmer` |

The CDC connector, Flink jobs, and Kafka topic configurations are **not affected** by `start.sh` / `stop.sh`. Only the Docker containers (data generator + trimmer) are managed locally.

---

## File reference

| File | Purpose |
|---|---|
| `.env` | Your local credentials (gitignored, never committed) |
| `.env.example` | Blank template — copy to `.env` and fill in |
| `license.env` | ShadowTraffic license key (gitignored) |
| `shipper.json` | ShadowTraffic generator configuration |
| `init.sql` | PostgreSQL schema (tables, indexes, CDC publication) |
| `docker-compose.yml` | Orchestrates db-init, shadowtraffic, trimmer |
| `connector.json` | Debezium connector config template (placeholders, no secrets) |
| `deploy-cdc.sh` | One-time CDC setup: connector + Kafka topic retention |
| `start.sh` | Start or resume the demo stack |
| `stop.sh` | Gracefully stop ShadowTraffic and trimmer |
| `trim.sh` | Runs inside the trimmer container; deletes data older than 72 hours |

---

## Storage safeguards

Total storage is kept under **1.5 TB** by design:

| Component | Limit | Notes |
|---|---|---|
| RDS WAL | 50 GB | `max_slot_wal_keep_size = 51200` in parameter group |
| Kafka CDC (4 topics) | 1,400 GB | 350 GB per topic × 4 (`retention.bytes`) |
| Postgres data | ~33 GB | 72-hour rolling window at ~11 GB/day (trimmer runs every 6 hours) |
| **Total** | **< 1,483 GB** | Under the 1.5 TB budget |

The trimmer removes `orders`, `customers`, and `packages` older than 72 hours. The `retailers` table (500-row seed) is never trimmed.
