# Restaurant Order Data Engineering Pipeline

> Data Science – University of Tehran – Department of Electrical & Computer Engineering

![Language](https://img.shields.io/badge/Language-Python-blue) ![Framework](https://img.shields.io/badge/Framework-PySpark%20%7C%20Kafka-orange) ![Tool](https://img.shields.io/badge/Tool-PostgreSQL%20%7C%20Docker-lightgrey) ![Status](https://img.shields.io/badge/Status-Completed-brightgreen)

## Overview

This repository contains **Restaurant Order Data Engineering Pipeline**, a Python data-engineering project for relational restaurant analytics, Kafka-based order validation, PySpark batch analysis, and Spark Structured Streaming fraud detection. This project was developed as the *Second Computer Assignment* for the *Data Science* course at the University of Tehran.

The system follows a complete data pipeline with three main layers: a **PostgreSQL** relational model and analytical SQL queries for restaurant data, a **Kafka** validator consumer that routes valid and invalid orders, and a **PySpark** batch/streaming layer for historical analytics, event-time fraud detection, and real-time cuisine-level operational metrics.

The repository includes the original assignment statement, the provided restaurant catalog, generated historical order stream, validation tests, reproducible reference summaries, Docker-based Kafka setup, Spark submission scripts, and a project report describing the design decisions and results.

## Project Objectives

- ✅ Design a normalized relational schema for the Zomato restaurant dataset.
- ✅ Implement SQL loading and analytical queries for business-facing restaurant metrics.
- ✅ Build a Kafka-based **stateless validation** consumer for raw order events.
- ✅ Route valid orders and structured error logs into separate Kafka topics.
- ✅ Implement PySpark batch analytics over historical order data.
- ✅ Implement Spark Structured Streaming fraud detection and cuisine analytics.
- ✅ Provide reproducible scripts, reference outputs, and dependency-light smoke tests.

## System Architecture & Phases

The project follows the three-question structure of the original computer assignment.

### 1️⃣ Q1: Relational Modeling and SQL Analytics

Q1 is implemented under `sql/`. The schema separates the flat restaurant catalog into normalized tables for **locations**, **restaurants**, **cuisines**, **menu items**, and **service listings**. The analytical queries compute delivery coverage, online-order effects, high-rating neighborhoods, and pricing-tier dashboards.

### 2️⃣ Q2: Kafka Order Validation Layer

Q2 is implemented through `src/order_validation.py` and `src/q2_validator_consumer.py`. The validator consumes raw events from `restaurant.order`, applies three deterministic validation rules, and writes accepted orders to `restaurant.valid` while sending rejected events to `restaurant.error_log` with the original payload preserved.

The validation rules are:

- phone numbers must start with `+91` or `080`,
- `request_online` and `request_table` must not both be true,
- `order_price` must match `sum(unit_price * quantity)` across all items.

### 3️⃣ Q3: Batch and Streaming Analytics

Q3 is implemented through `src/q3_batch_processing.py`, `src/q3_streaming_processing.py`, and the shared Spark utilities in `src/pyspark_order_utils.py`. The batch job reads `data/historical_data.json`, applies the same validation logic as Q2, and computes top items, restaurant revenue, order-channel behavior, hourly demand, peak/off-peak hours, city revenue, and regional favorite foods.

The streaming job reads validated Kafka events, uses event-time windows and checkpoints, emits fraud alerts for geographical-impossibility and velocity-spam behavior, and publishes cuisine-level revenue and average-order-value metrics back to Kafka.

## Repository Structure

The project is organized as follows:

```text
Restaurant-Order-Data-Engineering-Pipeline/
├── description/                  # Original assignment statement
├── data/                         # Restaurant catalog and historical order dataset
├── jars/                         # Spark Kafka connector JAR files for local streaming runs
├── outputs/                      # Committed reference summary for smoke-test comparison
├── producer/                     # Kafka order-event producer
├── reports/                      # Project report and design summary
├── scripts/                      # Setup, verification, execution, inspection, and cleanup scripts
├── sql/                          # PostgreSQL schema, loading script, and analytical queries
├── src/                          # Python validation, Kafka, and PySpark source files
├── tests/                        # Dependency-light validation and reference-check tests
├── .env.example                  # Example runtime configuration
├── .gitignore                    # Git ignore rules for local/runtime artifacts
├── docker-compose.yml            # Single-node Kafka service for local demos
├── Makefile                      # Convenience commands
├── requirements.txt              # Python runtime dependencies
└── README.md                     # Project documentation
```

## Tech Stack

- Language: Python 3.10+
- Batch and Streaming Engine: Apache Spark / PySpark 3.5
- Messaging Layer: Apache Kafka with `confluent-kafka`
- Database Layer: PostgreSQL-style SQL
- Local Infrastructure: Docker Compose
- Verification: Python smoke tests and reference batch checks

## Setup & Verification

### 1. Create a Python environment

```bash
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

Java is required for Spark. Python 3.10 or 3.11 and Java 17 are recommended for PySpark 3.5.x.

Optional local configuration can be created with:

```bash
cp .env.example .env
```

The scripts automatically load `.env` when it exists.

### 2. Run dependency-light project checks

```bash
make check
```

This command verifies the project without Kafka, Spark, Docker, or PostgreSQL. It runs the Q2 validation tests, generates a Q3 reference summary from `data/historical_data.json`, compares it against `outputs/reference_batch_summary.json`, checks the PostgreSQL loading script for psql-compatible `\copy` usage, checks Python syntax, and checks shell-script syntax.

### 3. Clean generated outputs

```bash
make clean
```

This removes generated runtime outputs, checkpoints, Spark metadata, and Python caches while preserving `outputs/reference_batch_summary.json`.

To remove the entire `outputs/` directory, including the committed reference summary, run:

```bash
make clean-all
```

### 4. Run Q1 PostgreSQL SQL files

Create or choose a PostgreSQL database, then run:

```bash
make sql DB=restaurant_orders
```

Alternatively, set `DATABASE_URL` in `.env` and run:

```bash
make sql
```

The SQL runner executes `sql/01_schema.sql`, `sql/02_load_conceptual.sql`, and `sql/03_analytics_queries.sql` with `ON_ERROR_STOP=1`.

### 5. Run Q3 PySpark batch analytics

```bash
make batch
```

Batch outputs are written under `outputs/batch/`. The generated batch directory is intentionally ignored by Git because it can be reproduced from the committed dataset and scripts.

### 6. Start Kafka and create topics

```bash
make kafka-up
```

This starts the local Kafka container from `docker-compose.yml` and creates all required topics.

### 7. Run the real-time pipeline

Use three separate terminals after `make kafka-up`.

Terminal 1 — Q2 validator:

```bash
make validator
```

Terminal 2 — Q3 streaming analytics:

```bash
make streaming
```

Terminal 3 — order producer:

```bash
make producer
```

The producer reads `data/zomato.csv` and publishes raw orders to `restaurant.order`. The validator writes accepted orders to `restaurant.valid` and rejected events to `restaurant.error_log`. The Spark streaming job consumes valid orders and publishes fraud and analytics messages to the configured output topics.

### 8. Inspect Kafka outputs

```bash
make inspect-topic TOPIC=restaurant.valid MAX_MESSAGES=5
make inspect-topic TOPIC=restaurant.error_log MAX_MESSAGES=5
make inspect-topic TOPIC=restaurant.fraud_alerts MAX_MESSAGES=5
make inspect-topic TOPIC=restaurant.analytics.cuisine_revenue MAX_MESSAGES=5
make inspect-topic TOPIC=restaurant.analytics.cuisine_aov MAX_MESSAGES=5
```

### 9. Stop Kafka

```bash
make kafka-down
```

Use the following command only when you also want Docker volumes removed:

```bash
./scripts/stop_kafka.sh --volumes
```

## SQL Usage

The Q1 SQL files are intended for PostgreSQL. The recommended execution path is:

```bash
make sql DB=restaurant_orders
```

or, after setting `DATABASE_URL` in `.env`:

```bash
make sql
```

`sql/02_load_conceptual.sql` uses a repository-relative `\copy` path for `data/zomato.csv`, so SQL execution should be launched from the project root. The script `scripts/run_sql.sh` enforces `ON_ERROR_STOP=1` so schema, loading, or query failures stop immediately instead of being hidden.

## Results

The committed reference check over `data/historical_data.json` reports:

| Metric            |  Value |
| ----------------- | -----: |
| Total orders      | 38,411 |
| Valid orders      | 36,441 |
| Invalid orders    |  1,970 |
| Most ordered item | Coffee |
| Peak UTC hour     |     21 |
| Off-peak UTC hour |      4 |

The committed reference summary is available in `outputs/reference_batch_summary.json`. Generated smoke-check logs are intentionally ignored by Git and can be regenerated with `make check`.

## Notes

- The original assignment statement is included as `description/CA2.pdf` for traceability against the Q1/Q2/Q3 requirements.
- Full Kafka and Spark streaming execution requires Docker, Java, PySpark, and the Spark Kafka connector JARs included in `jars/`.
- Runtime checkpoints are written under `checkpoints/` and are intentionally excluded from version control.

## Contributors

This project was developed as a team effort for the Data Science course at the University of Tehran.

* **[Mohammad Hossein Kardoust](https://github.com/karmooPA)**
* **[Parham Heydarian](https://github.com/parhamxlol)**
* **[Meraj Rastegar](https://github.com/mragetsars)**
