# Order-to-Cash Lakehouse on Databricks

**How much do customers still owe, and which invoices should finance follow up on?** A sale starts in CRM, ships through ERP and gets invoiced in SAP. Each system uses its own customer IDs. A single invoice can receive several partial payments, so joining invoices directly to payments can double-count revenue.

This project simulates those systems in **13 PostgreSQL tables**. It matches customer identities, reconciles payment allocations against invoices and gives sales and finance a shared Power BI report. In the example below, **MAD 118.75 million** remained outstanding.

[Batch quickstart](#start-with-a-fresh-checkout) · [Databricks and Power BI](#continue-in-databricks-and-power-bi) · [Verify a run](docs/verification.md) · [Debezium CDC branch](https://github.com/Aboubakr-Tahir/databricks-order-to-cash/tree/feature/debezium-cdc-lakehouse)

## 1. Architecture and results

![PostgreSQL to Parquet, Databricks Bronze, Silver and Gold, then Power BI](docs/images/architecture.png)

**This branch runs the full and incremental batch pipeline.** Python takes a full snapshot, then reads changes using each table’s `updated_at` watermark. It uploads Parquet files to a Unity Catalog volume and writes the manifest last. This captures inserts and updates with newer timestamps. It misses hard deletes and intermediate changes between extracts.

| Layer | What happens to an invoice |
| --- | --- |
| [Bronze](notebooks/01_bronze) | Delta MERGE applies newer rows by primary key so retries do not duplicate invoices. |
| [Silver](notebooks/02_silver) | PySpark quarantines invalid rows, matches customers across systems and computes the balance after payment allocations. |
| [Gold](notebooks/03_gold) | Facts join to the customer and product versions valid on the transaction date (SCD Type 2). Power BI imports the resulting tables. |

### Databricks execution

The incremental job runs seven tasks, from the Bronze merge through the Gold KPIs. The recorded run completed in **7 min 42 s**. The screenshot shows an earlier deployment. Use the [verification guide](docs/verification.md) to check a new run.

![Successful otc_incremental_pipeline run with seven notebook tasks](docs/images/batch-run.png)

### Power BI results

The historical report shows synthetic data with all filters open. Amounts are in Moroccan dirhams (MAD). The figures describe the captured run and can change after simulation.

| Orders by value | Invoiced | Cash received | Outstanding |
| ---: | ---: | ---: | ---: |
| 632.16 M | 520.63 M | 401.88 M | **118.75 M** |

Payments allocated to these invoices covered **77.19%** of their value. The average settlement time was **28.9 days** and gross margin was **25.32%**. In this snapshot, the entire outstanding balance was overdue.

#### 1. Executive Overview

![Executive overview of orders, invoicing, collections and margins](dashboards/screenshots/01_executive_overview.png)

#### 2. Sales Performance

![Sales by customer and product](dashboards/screenshots/02_sales_performance.png)

#### 3. Order to Cash

![Order-to-cash operations](dashboards/screenshots/03_order_to_cash.png)

#### 4. Finance & Receivables

![Finance dashboard with invoice aging, monthly collections and unpaid invoices](dashboards/screenshots/04_finance_receivables.png)

## 2. Run locally in under 20 minutes

The 20-minute target covers local setup, synthetic data generation and a validated Parquet export. **No Databricks account is needed for this part.** Allow extra time for first-time downloads, workspace permissions and Power BI setup.

### Start with a fresh checkout

Use Bash on Linux or WSL2 with Git, Docker Compose v2, [uv](https://docs.astral.sh/uv/) and port 5432 available. Both branches share the same default database. Use a fresh volume for the first load. If you already have data, skip the historical generator and keep the existing volume.

```bash
git clone --branch main https://github.com/Aboubakr-Tahir/databricks-order-to-cash.git
cd databricks-order-to-cash
uv sync --locked
cp -n .env.example .env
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

Run `uv run --locked python -m pytest -q` to check the code locally.

To stop after the local demo, run `docker compose stop postgres`. Resume with `docker compose start postgres`.

### Continue in Databricks and Power BI

1. Connect this branch as a Databricks Git folder (for example `otc-main`). In the Git dialog, select the correct branch, pull and compare its commit with GitHub before running the notebooks. Run [setup.sql](infra/databricks/setup.sql) in a fresh workspace with catalog creation privileges. Set `DATABRICKS_HOST` and `DATABRICKS_TOKEN` in your local `.env`.
2. Upload the full batch from the repository root.

```bash
read -r -p "Full batch ID: " BATCH_ID
uv run python -m src.ingestion.upload --batch-id "$BATCH_ID"
```

3. Run [01](notebooks/01_bronze/01_initial_full_load.ipynb), then [03 → 04 → 05](notebooks/02_silver) and [06 → 07 → 08](notebooks/03_gold) in Databricks. Set `batch_id` to the same uploaded full batch ID throughout. Notebook 02 handles subsequent changes. After all seven notebooks succeed, initialize the local checkpoint once in the same terminal.

```bash
uv run python -m src.ingestion.checkpoint --initialize "data/landing/full/$BATCH_ID/manifest.json"
```

4. Set `DATABRICKS_PROJECT_ROOT` in `.env` to the absolute workspace path of your Git folder, for example `/Workspace/Users/you@example.com/otc-main`. The folder must contain `notebooks/` and `dashboards/`. Sync the branch first. Preview the notebook paths, then create the serverless jobs with a token authorized for Jobs. File uploads also require volume access.

```bash
uv run python scripts/create_jobs.py --dry-run
uv run python scripts/create_jobs.py
```

Copy the printed `DATABRICKS_JOB_ID` into `.env`. The script reuses jobs with matching notebook paths and dependencies, even if the task labels differ. If a job name conflicts with an older deployment, use `--prefix otc_v2`. A prefix separates job names only. For isolated data, use a separate workspace with its own catalog. The script never modifies existing jobs.

```bash
uv run python -m src.data_generator.simulator
uv run python -m src.pipelines.incremental_pipeline
```

The simulator changes the demo database. For a new scenario, run both commands. To retry a failed batch, run **only** the pipeline command after [checking its last run](docs/verification.md#retry-an-incremental-batch).

5. On Windows, open the [Power BI project](dashboards/powerbi/order_to_cash_dax.pbip) in Power BI Desktop. Under **Transform data → Edit parameters**, set `DatabricksHost` (hostname only), `WarehouseHttpPath` (starting with `/sql/1.0/warehouses/`) and `GoldSchema` (default `gold`). All 16 queries share these parameters. Sign in to your warehouse and refresh. Compare the four dashboards and the **Measure validation** page with [this Gold query](docs/verification.md#compare-power-bi-with-gold).

For change history and deletes, follow the [CDC deployment guide](https://github.com/Aboubakr-Tahir/databricks-order-to-cash/blob/feature/debezium-cdc-lakehouse/docs/cdc-fedora.md). Keep this batch job and use a second Git folder for the CDC notebooks. Both paths share the catalog because CDC reads the original Bronze schemas.
