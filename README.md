# Bookstore Lakehouse

[![CI](https://github.com/AyaBouagga/bookstore-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/AyaBouagga/bookstore-lakehouse/actions/workflows/ci.yml)

A streaming lakehouse for an online bookstore: clickstream events (views, add-to-cart, purchases) flow through **Kafka** into **Delta Lake** tables built with **PySpark Structured Streaming**, in a **bronze → silver → gold** (medallion) layout. Customer personal data is **pseudonymised** before it reaches analysts. Everything runs locally with **Docker Compose**.

**Stack:** Python · PySpark 3.5 · Spark Structured Streaming · Delta Lake 3.2 · Apache Kafka · Docker · GitHub Actions

---

## Architecture

```mermaid
flowchart LR
    GEN[Event generator<br/>bookstore sessions] -->|JSON, keyed by session| K[(Kafka topic<br/>bookstore.events)]
    K -->|Structured Streaming| B[bronze.events<br/>raw JSON + Kafka offsets]
    B -->|foreachBatch + MERGE| S[silver.events<br/>validated, deduplicated,<br/>PII pseudonymised]
    S -->|batch| G1[gold.daily_category_sales]
    S -->|batch| G2[gold.book_funnel]
```

| Layer | Table | What it holds | How it is written |
|---|---|---|---|
| Bronze | `bronze/events` | Every Kafka message as received: raw JSON + topic, partition, offset, timestamps | Streaming append, checkpointed |
| Silver | `silver/events` | Parsed and typed events; invalid ones dropped; duplicates removed; email replaced by a salted key; partitioned by `event_date` | Streaming `foreachBatch` + Delta `MERGE` |
| Gold | `gold/daily_category_sales` | Orders, units sold and revenue per day and category | Batch, full recompute |
| Gold | `gold/book_funnel` | Views → add-to-carts → purchases and conversion per day and book | Batch, full recompute |

## Design decisions

- **Bronze stores raw data, untouched.** Parsing happens in silver, so if the parsing rules change, silver can be rebuilt from bronze without asking Kafka for old data. Kafka coordinates (topic, partition, offset) are kept for lineage.
- **Exactly-once results from at-least-once delivery.** The generator duplicates about 2% of events on purpose, as real producers do after retries. Silver removes duplicates inside each micro-batch and uses a Delta `MERGE` on `event_id` against the table, so re-processing the same data never creates duplicate rows. Streaming checkpoints record what has already been processed.
- **Privacy by design.** The customer's email is normalised and replaced with a salted SHA-256 key; name and email are dropped. Analysts can still count returning customers, but cannot see who they are. The salt is a secret read from the environment, with no default value.
- **Validation against an event contract.** `lakehouse/schemas.py` defines the expected schema. Events with an unknown type, missing ids, an unparseable timestamp, a negative price or a zero quantity never reach silver.
- **One code path for streaming and backfills.** The same jobs run continuously (micro-batch every 30 seconds) or with `--once`, which processes what is available and stops. That makes them easy to schedule from any orchestrator.
- **Testable transformations.** Each job's logic is a plain function from DataFrame to DataFrame (`kafka_to_bronze`, `bronze_to_silver`, `daily_category_sales`, `book_funnel`), tested with a local Spark session in CI.
- **No secrets in the repository.** Configuration comes from `.env` (git-ignored); CI runs a gitleaks secret scan over the full history.

## Run it locally

Requirements: Docker with Docker Compose.

```bash
cp .env.example .env            # then set PII_SALT, e.g. to the output of: openssl rand -hex 32
make up                         # starts Kafka and the app container
make produce SESSIONS=500       # sends simulated bookstore sessions to Kafka
make pipeline                   # bronze -> silver -> gold
make show                       # prints revenue by category and the top books
```

The first Spark run downloads the Delta Lake and Kafka connector packages; they are cached in a Docker volume afterwards.

To watch it stream continuously, run `docker compose exec app python -m lakehouse.bronze` in one terminal and `make produce` in another.

## Development

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
make lint
pytest -q                       # all tests; the Spark tests need Java 17
pytest -q -m "not spark"        # only the fast tests that do not start Spark
```

CI (GitHub Actions) runs on every push and pull request:
1. `ruff` lint and format check, then all tests, including Spark and Delta Lake tests on a local Spark session
2. a gitleaks scan of the full git history for leaked secrets

## Project structure

```
├── generator/
│   ├── events.py           simulated sessions: view -> add_to_cart -> purchase, with duplicates
│   └── producer.py         sends events to Kafka (idempotent producer, keyed by session)
├── lakehouse/
│   ├── bronze.py           Kafka -> bronze (streaming append)
│   ├── silver.py           bronze -> silver (validation, dedup, PII pseudonymisation, MERGE)
│   ├── gold.py             silver -> gold business tables
│   ├── schemas.py          the event contract
│   ├── spark.py            Spark session with Delta Lake
│   ├── config.py           settings from environment variables
│   └── show.py             prints the gold tables
├── tests/                  pytest: generator, bronze, silver and gold
├── docker/app/Dockerfile   Python 3.11 + Java 17 for PySpark
├── docker-compose.yml      Kafka (KRaft) + app container
└── Makefile
```

## Limitations and next steps

- Runs on a single machine (Spark `local[*]`, one Kafka broker). The same code runs on a cluster or on Databricks by changing the Spark master and storage paths.
- Gold tables are fully recomputed each run. At larger scale they would be updated incrementally, for example by reading only changed silver partitions with Delta Change Data Feed.
- Storage is the local file system. The next step is S3, with tables registered in a catalog and queried with SQL.
- Add data observability: row counts per layer, rejected-event counts and freshness, with alerts.
- Schedule the jobs with an orchestrator (Airflow) instead of running them by hand.

## History

This repository started in 2024 as a bookstore web application (React, Django). It was rebuilt in December 2026 as a streaming lakehouse for bookstore events; the original code remains available in the git history.
