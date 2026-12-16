# Databricks Order-to-Cash Lakehouse

An Order-to-Cash lakehouse using Databricks, Delta Lake, PostgreSQL and optional Debezium change capture.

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
- Debezium Server and a local Parquet buffer (optional CDC path)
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

The existing batch pipeline remains the default. The [CDC runbook](docs/cdc.md)
explains the optional PostgreSQL audit migration, local capture and replay checks,
and how to validate the new reporting path before cutover.

For the isolated Fedora stack, scheduled delivery and Power BI validation, see the [CDC pilot guide](docs/cdc-fedora.md).
