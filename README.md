# Order-to-Cash Lakehouse on Databricks

**How much do customers still owe, and which invoices should finance follow up on?** A sale starts in CRM, ships through ERP and gets invoiced in SAP. Each system uses its own customer IDs. A single invoice can receive several partial payments, so joining invoices directly to payments can double-count revenue.

This project simulates those systems in **13 PostgreSQL tables**. It matches customer identities, reconciles payment allocations against invoices and gives sales and finance a shared Power BI report. In the example below, **MAD 118.75 million** remained outstanding.

## 1. Architecture and results

![Incremental batch and the isolated Debezium pilot from PostgreSQL through Databricks](docs/images/architecture.png)

**This branch adds a CDC pilot alongside the batch pipeline.** Python takes a full snapshot, then reads changes using each table’s `updated_at` watermark. It uploads Parquet files to a Unity Catalog volume and writes the manifest last. After a successful incremental job, the pipeline checks the batch receipt before advancing the local checkpoint.

| Layer | What happens to an invoice |
| --- | --- |
| [Bronze](notebooks/01_bronze) | Delta MERGE applies newer rows by primary key so retries do not duplicate invoices. |
| [Silver](notebooks/02_silver) | PySpark quarantines invalid rows, matches customers across systems and computes the balance after payment allocations. |
| [Gold](notebooks/03_gold) | Facts join to the customer and product versions valid on the transaction date (SCD Type 2). Power BI imports the resulting tables. |

### Databricks execution

The incremental job runs seven tasks, from the Bronze merge through the Gold KPIs. The recorded run completed in **7 min 42 s**.

![Successful otc_incremental_pipeline run with seven notebook tasks](docs/images/batch-run.png)

### What happens between two extracts?

An invoice can move from MAD 10,000 outstanding to MAD 6,000 and then zero before the next batch. **Debezium Server** reads the PostgreSQL write-ahead log and sends each change over HTTP to a Python receiver. A local Parquet buffer holds the events until upload. The scheduler waits 15 minutes between passes.

Databricks stores events in `bronze.cdc_events` and replays them to a transaction boundary. The reporting job builds separate schemas for each run, then checks **16 tables, 235 columns and 18 relationships** against the Power BI model. The existing report continues to read batch Gold.

![Successful CDC reporting job from event replay to Power BI model validation](docs/images/cdc-run.png)

### Power BI results

The historical report shows synthetic data with all filters open. Amounts are in Moroccan dirhams (MAD). The figures describe the captured run and can change after simulation.

| Orders by value | Invoiced | Cash received | Outstanding |
| ---: | ---: | ---: | ---: |
| 632.16 M | 520.63 M | 401.88 M | **118.75 M** |

Finance collected **77.19%** of invoiced value. The average settlement time was **28.9 days** and gross margin was **25.32%**. In this snapshot, the entire outstanding balance was overdue.

#### 1. Executive Overview

![Executive overview of orders, invoicing, collections and margins](dashboards/screenshots/01_executive_overview.png)

#### 2. Sales Performance

![Sales by customer and product](dashboards/screenshots/02_sales_performance.png)

#### 3. Order to Cash

![Order-to-cash operations](dashboards/screenshots/03_order_to_cash.png)

#### 4. Finance & Receivables

![Finance dashboard with invoice aging, monthly collections and unpaid invoices](dashboards/screenshots/04_finance_receivables.png)

## 2. Run locally in under 20 minutes

The local demo creates a PostgreSQL database, generates synthetic transactions and exports a validated Parquet batch. **No Databricks account is needed for this part.** Allow extra time for first-time downloads, workspace permissions and Power BI setup.

### Start with a fresh checkout

Use Bash on Linux or WSL2 with Git, Docker Compose v2, [uv](https://docs.astral.sh/uv/) and port 5432 available. Both branches share the same default database. Use a fresh volume for the first load and skip the generator if you already have data.

```bash
git clone --branch feature/debezium-cdc-lakehouse https://github.com/Aboubakr-Tahir/databricks-order-to-cash.git
cd databricks-order-to-cash
uv sync --locked
cp .env.example .env
```

Set a fresh `POSTGRES_PASSWORD` in `.env` and keep the sample database and user names. Keep credentials out of Git.

```bash
docker compose config --quiet
docker compose up -d --wait postgres
uv run python -m src.data_generator.database
uv run python -m src.data_generator.historical
uv run python -m src.ingestion.extract
```

### Check the result

Look for **SUCCESS** and matching source and Parquet counts. With the default seed, the initial extract produced **49,410 rows across 13 tables**. Copy the printed batch ID for the cloud steps. The output is under `data/landing/full/<batch_id>/`, alongside `manifest.json`.

To stop after the local demo, run `docker compose stop postgres`. Resume with `docker compose start postgres`.

### Continue in Databricks and Power BI

1. Connect this branch as a Databricks Git folder. Run [setup.sql](infra/databricks/setup.sql) in a fresh workspace with catalog creation privileges. Set `DATABRICKS_HOST` and `DATABRICKS_TOKEN` in your local `.env`.
2. Upload the full batch from the repository root.

```bash
read -r -p "Full batch ID: " BATCH_ID
uv run python -m src.ingestion.upload --batch-id "$BATCH_ID"
```

3. In Databricks, run notebook **01**, then **03 → 04 → 05 → 06 → 07 → 08** in order. Use the uploaded ID for the `batch_id` parameter. Once the full load succeeds, initialize the checkpoint **once**.
4. Create a Databricks job named `otc_incremental_pipeline` with sequential notebook tasks **02 → 03 → 04 → 05 → 06 → 07 → 08**. Pass the job parameter `batch_id` to the notebooks and put the numeric job ID in `DATABRICKS_JOB_ID` in `.env`.

```bash
uv run python -m src.ingestion.checkpoint --initialize "data/landing/full/$BATCH_ID/manifest.json"
uv run python -m src.data_generator.simulator
uv run python -m src.pipelines.incremental_pipeline
```

For subsequent runs, repeat only the simulator and incremental pipeline commands. The simulator changes the demo database.

5. On Windows, open the [Power BI project](dashboards/powerbi/order_to_cash_dax.pbip) in Power BI Desktop. Change the Databricks server hostname and SQL warehouse HTTP path to your own, sign in and refresh. Check the executive totals against Finance & Receivables.

### Optional CDC pilot

Follow the [source setup and recovery guide](docs/cdc.md) and the [isolated Fedora runbook](docs/cdc-fedora.md). Use a separate test database, replication credentials and Git folder named `otc-cdc`. Once the batch job exists, `uv run python scripts/create_cdc_jobs.py` creates the ingestion and reporting jobs. Configure their IDs before starting scheduled uploads. Validate the pilot in a separate Power BI project before switching reports.
