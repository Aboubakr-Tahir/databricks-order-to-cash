# Databricks Order-to-Cash Lakehouse

An end-to-end data engineering project implementing an Order-to-Cash Lakehouse platform using Databricks, Delta Lake, PostgreSQL, Kafka and Debezium.

## Objectives

- Incremental data ingestion
- Log-based Change Data Capture (CDC)
- Medallion architecture
- Idempotent data processing
- Schema enforcement and evolution
- Historical backfills and replay
- Slowly Changing Dimensions (SCD Type 1 and 2)
- Dimensional modeling
- Data quality and business reconciliation
- Unity Catalog governance
- Spark performance optimization
- Business intelligence serving

## Technology Stack

- Databricks Free Edition
- Apache Spark / PySpark
- Delta Lake
- Unity Catalog
- PostgreSQL
- Apache Kafka
- Debezium
- Docker Compose
- Python 3.12
- uv
- Git / GitHub
- Power BI

## Prerequisites

- Docker Engine
- Docker Compose
- Git
- uv
- Databricks Free Edition account

## Local Environment Setup

```bash
git clone https://github.com/Aboubakr-Tahir/databricks-order-to-cash.git

cd databricks-order-to-cash

uv sync --locked
```

## Databricks Setup

Execute `infra/databricks/setup.sql` in a Databricks SQL notebook to initialize the project catalog, schemas and managed volume.

## Project Status

Under active development. Infrastructure initialization is in progress.

Architecture documentation, deployment instructions, data contracts and pipeline implementations will be added progressively.