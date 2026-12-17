# Local change capture and recovery

For a first run on Fedora, start with the [isolated CDC walkthrough](cdc-fedora.md). This guide explains the data flow, a separate PowerShell setup, recovery and offline tests.

The pilot adds a single HTTP receiver and Debezium Server to PostgreSQL 16. No Kafka broker or external object store is involved. Use one receiver, one connector and one uploader per source. The existing batch pipeline stays available for comparison.

## What each layer keeps

An invoice can go from 10,000 MAD outstanding to 6,000 and then zero between two extracts. A query for the latest invoice will show zero. The CDC path keeps the intermediate changes and links financial writes to the actor and reason recorded by the source. That history is the reason to run Debezium. For a report that only needs the latest balance, the batch path may be sufficient.

| Location | Stored data | Why keep it |
| --- | --- | --- |
| PostgreSQL | Mutable business rows and append-only financial audit entries | Operational state and accountability |
| Local buffer and remote Landing | Copies of each Parquet batch and its manifest | Retry delivery after an outage |
| `bronze.cdc_events` | One event per unique identity, including deletes and transaction markers | Replay the baseline and committed changes at a chosen cutoff |
| `bronze_<run>` | Materialized current rows plus the version history needed by the notebooks | Adapt replay to the existing typed inputs |
| `silver_<run>` | Standardized records, matched customers and reconciled entities | Catch invalid records and resolve cross-system identities |
| `gold_<run>` | Historical dimensions, facts and reporting aggregates | Compare candidate results without changing published reports |
| `ops_<run>` | Run-specific checks and audit records | Diagnose rejected rows before using the report |

Each run writes physical Delta tables. A table's Delta snapshot identifies the files for one version of that table. It does not make the other layers free. This pilot rebuilds the reporting tables for each new run ID, so keeping every trial indefinitely multiplies storage. Reserve new runs for validation and corrections. Track the last published run and required evidence before retiring trial outputs. No automated reporting-table deletion is enabled.

The receiver handles one ordered feed. Kafka would add a separate broker and another retained copy of events. Reconsider it if multiple independent consumers need separate replay positions or if measured throughput or outage requirements exceed this design.

For deliveries and invoice lines, Gold first looks up the product version at the document's business date. If there is no match, the CDC run uses the version recorded on the same sales order line for the same product. This covers documents dated before capture began. Without a matching sale, the key remains `UNKNOWN` for review. No product version is created retroactively.

## Start on a dedicated development database

On Fedora use [the isolated first-run command](cdc-fedora.md#first-local-run). The following PowerShell procedure is an alternative for a dedicated cluster. Do not combine these setups.

Use Docker Compose with Linux containers. Copy missing settings from `.env.example` into your untracked `.env`. Choose unique strong values for the three database passwords. Set `CDC_GENERATION` to a stable identifier such as `otc_baseline_01`. Keep both the generation and database identity fixed across restarts. Reserve a new set of volumes for an independent baseline.

The overlay shares the base project's database. Applying setup changes four financial tables and enforces audit context for future writes. Back up an existing source, stop writers and use a dedicated cluster with no pre-existing roles named `otc_app`, `otc_init`, `otc_maintenance`, `otc_capture` or `otc_audit_owner`. Never reset an existing volume. The following PowerShell example assumes the sample administrator and database names.

```powershell
$cdc = @('-f','compose.yaml','-f','compose.cdc.yaml')
docker compose @cdc config --quiet
docker compose @cdc up -d --wait postgres
docker compose @cdc exec postgres psql -U otc_user -d order_to_cash -v ON_ERROR_STOP=1 -f /opt/otc-cdc/setup.sql
docker compose @cdc exec postgres psql -U otc_user -d order_to_cash
```

At the psql prompt use the passwords matching `CDC_APP_PASSWORD` and `CDC_CAPTURE_PASSWORD`. Roles start with login disabled.

```sql
\password otc_app
\password otc_capture
ALTER ROLE otc_app LOGIN;
ALTER ROLE otc_capture LOGIN;
SELECT count(*) FROM pg_publication_tables WHERE pubname='otc_cdc';
\q
```

Expect 14 tables. On an empty database only, optionally enable the dedicated `otc_init` login with a temporary password using the same pattern and run `uv run python -m src.data_generator.historical` with that login in the process environment. This generator already guards against a second load. Skip generation for a populated source. Initialization is restricted to inserts. Stop all writers before sealing. The baseline record captures the administrator, reason and 13 table counts. Keep writers stopped until the snapshot check passes.

```powershell
docker compose @cdc exec postgres psql -U otc_user -d order_to_cash -v ON_ERROR_STOP=1 -f /opt/otc-cdc/seal.sql
docker compose @cdc up -d --build receiver debezium
docker compose @cdc logs --tail 30 debezium
```

The receiver checks the publication, database, logical slot, generation, sequence and read-only offset mount on startup. A fresh start requires an empty buffer, no offsets and no existing slot. For a connector-only restart, run `docker compose @cdc exec receiver python -m src.cdc.preflight` first. Stop on any mismatch. This checks for missing state but cannot prove that an offset file is uncorrupted or belongs to the correct server. Preserve all three volumes together.

Wait for snapshot completion and an active slot. The checker needs a read-only view of all 14 source tables. In this isolated development stack use the capture login in a short-lived container. Supply its password via the current process environment, without saving it in a script.

```powershell
$env:POSTGRES_PASSWORD = [System.Net.NetworkCredential]::new('', (Read-Host 'Capture password' -AsSecureString)).Password
try {
    docker compose @cdc run --rm --no-deps -e POSTGRES_USER=otc_capture -e POSTGRES_PASSWORD receiver python -m src.cdc.check
} finally {
    Remove-Item Env:POSTGRES_PASSWORD
}
```

This example assumes no existing POSTGRES_PASSWORD override in the shell. Use a fresh PowerShell session. A successful check includes empty tables. Run it with a quiet source after the connector catches up. It verifies the sealed snapshot counts, active slot, event order, transaction counts, matching audit records, current keys and core financial amounts and statuses. It requires the complete local history. Once cleanup starts, use retained Bronze history for full replay.

## Run the proof

```powershell
docker compose @cdc exec receiver python -m src.data_generator.lifecycle Case01 --date 2026-01-05 --exceptions
docker compose @cdc stop debezium
docker compose @cdc exec receiver python -m src.data_generator.lifecycle Case02
docker compose @cdc exec receiver python -m src.cdc.preflight
docker compose @cdc start debezium
```

Use a fresh case ID each time. The invoice balance moves from 10,000 to 6,000 to zero MAD. The first case also corrects, cancels and deletes a failed payment. A forced rollback must leave no corresponding event. Run the checker again after catch-up. For a downstream outage leave the uploader stopped and run additional cases. The connector should keep acknowledging locally persisted files.

For routine writes use the non-owner application login and the `context` helper inside each transaction. It sets transaction-local actor, reason and operation ID. Maintenance requires the dedicated maintenance login and `SET LOCAL otc.context = 'maintenance'` in addition to these values. Keep that role disabled outside authorized maintenance. The application's asserted actor is distinct from the authenticated database login. Use the administrator only for provisioning.

## Monitor the local buffer

```powershell
docker compose @cdc exec receiver df -h /app/data
docker compose @cdc exec receiver du -sh /app/data/landing/cdc
docker compose @cdc exec postgres psql -U otc_user -d order_to_cash -c "SELECT slot_name,active,pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn) AS retained_bytes FROM pg_replication_slots WHERE slot_name='otc_cdc'"
docker compose @cdc logs --tail 30 receiver debezium
```

Track pending batch count, oldest unconfirmed manifest and size growth during a representative hour. Multiply the measured byte rate by six for a six-hour estimate plus operational headroom. No outage duration is guaranteed. The receiver rejects writes below its 256 MiB reserve. Pause the simulator before either disk approaches capacity, including PostgreSQL WAL when capture stops. Leave dirty batches intact, fix the underlying failure and restart the affected service. Repeated HTTP deliveries are expected. Avoid removing the slot or offsets. If either is missing after activation, stop capture and investigate gaps before starting a separate baseline. Local storage cannot protect against host loss.

## Optional Databricks validation

Local setup leaves the cloud workspace unchanged. Complete the [batch walkthrough](../README.md#continue-in-databricks-and-power-bi) before the first CDC report. Use the same catalog and volume, the 13 original typed Bronze tables and a Git folder containing `src/`, `configs/`, `notebooks/` and `dashboards/`. Ensure PyYAML is available in the notebook environment. The [job setup](cdc-fedora.md#databricks) lists the two CDC jobs and the order of their tasks.

Retain the original product files and ingestion audit. Only successful imports processed before the initial snapshot can supply older prices for matching products. Reruns rebuild dimensions from the selected CDC history, independently of the current batch Gold tables. Check the following stages in order.

1. Use the single-writer job for `01_bronze/09_cdc_events` with a `batch_id` parameter. Supply `DATABRICKS_HOST`, `DATABRICKS_TOKEN`, `CDC_JOB_ID` and `CDC_REPORT_JOB_ID` in a separate untracked `.env.cdc-upload` file. Invoke `docker compose @cdc run --rm --no-deps --env-from-file .env.cdc-upload receiver python -m src.cdc.delivery` on Compose versions supporting that flag. Without a job ID, upload stops at the first batch waiting for a receipt. Re-running the uploader retries pending work. Never use the legacy job ID for this job.
2. Validate `ops.cdc_batches` and `bronze.cdc_events`. The receipt must match the complete manifest, including checksum and count, and account for all duplicate and newly inserted events. Only after verification, optional `--cleanup` permits local removal after 24 hours. Remote Landing cleanup is manual. Keep the two legacy extract directories intact.
3. Run `02_silver/10_cdc_state` with generation, inclusive numeric cutoff ending on a complete transaction, UTC report_date (YYYY-MM-DD), and unique batch_id such as `cdc_trial01`. For corrections, `corrects` names the earlier failed run. The bounded pilot checks the contiguous range, snapshot and audit pairs before rebuilding current state. It collects at most 200,000 events and 64 MiB of compressed inputs on the driver. Measure actual memory before scaling.
4. Run 03 through 08 sequentially with that same `cdc_` batch ID, stopping on any failure. Inspect `bronze_cdc_trial01`, `silver_cdc_trial01`, `gold_cdc_trial01` and `ops_cdc_trial01`. The CDC output is isolated. The audit, customer and product displays use the run-specific schemas. Customer history uses identities resolved at the selected cutoff. Validate remapped or deleted identities separately before relying on historical attribution.
5. Run [11](../notebooks/03_gold/11_validate_powerbi_cdc.py) with the same batch ID. It checks the Gold column types, dimension keys and fact relationships required by the Power BI project. After it passes, [export and refresh the report](cdc-fedora.md#power-bi-validation).
6. Reconcile source keys, invoice balances, confirmed payments, allocations, customer matches, historical assignments and KPI totals. Replay with the original cutoff, code and report date. A committed over-allocation should preserve failed keys and block publication. Correct the source and use a new run with a later cutoff. Do not overwrite previously published reporting tables. Switch consumers only after parity and recovery checks, retaining the old outputs for rollback.

## Local acceptance results

On 2026-12-16 the disposable PostgreSQL source reconciled with the captured history across all 14 published tables, including 45 audit entries. The offline Spark 4.0.1 and Delta 4.0.0 check reused the same nine batches and repeated the last delivery. After fixing the local schema reader, the test resumed from persisted Bronze. Gold was rerun from the same validated inputs after fixing product links for backdated documents.

| Check | Result |
| --- | --- |
| Bronze | 191 unique events after redelivery |
| Silver | 60 accepted rows, zero quarantined, all 13 key sets matched replay |
| Customer matching | 12 source identities resolved to four customers |
| Gold | Seven fact tables with zero unknown customer or product keys |
| Executive KPIs for 2026-02-05 | Four invoices and eight payments, 40,000 MAD invoiced and collected, 100% collection, zero outstanding or unallocated |

The nine local Parquet files and manifests totaled 123,339 bytes. Active Delta data files for shared Bronze and Ops totaled 165,316 bytes. One additional reporting run used 360,648 bytes across its own typed Bronze inputs (122,046), Silver (122,640), Gold (105,139) and Ops (10,823). These measurements exclude transaction logs, obsolete files, filesystem overhead, database storage and remote copies. Small-file overhead dominates this fixture. Measure a representative workload before estimating capacity.

This test used an empty baseline and four simulated cases. Existing legacy facts, live Databricks uploads, job permissions, Unity Catalog behavior and dashboard parity still require validation before cutover.

## Local tests

For an end-to-end check, use a disposable buffer that started with empty business tables and contains only completed simulator cases. Keep the entire generation, including its snapshot. Mount it read-only. In an isolated Spark 4.0.1 environment with PyYAML, the Delta 4.0.0 Python package and matching Scala 2.13 JARs, run the following command from the project root.

```sh
PYSPARK_SUBMIT_ARGS="--packages io.delta:delta-spark_2.13:4.0.0 --driver-memory 3g pyspark-shell" \
  python tests/cdc/spark_pipeline.py /path/to/landing/cdc
```

The script creates a temporary warehouse, builds empty schema templates from the PostgreSQL DDL and copies each batch into temporary Landing. It runs notebook 09 twice for the final batch, then runs 10 and 03 through 08. It checks Delta receipts, unique events, all 13 Silver key sets, invoice balances, sale prices, customer and product links, and executive totals at a fixed reporting date. It uses a local catalog and filesystem in place of Unity Catalog and the Files API. It skips display-only SQL cells. The temporary path is printed at startup for inspection. Discard the test environment after validation.

For an offline reporting check, mount an unpruned test buffer read-only in a Spark 4 environment with PyYAML. After generating Case01 with `--exceptions`, run `python tests/cdc/spark_reporting.py /path/to/landing/cdc Case01`. It reads actual Parquet events, compares duplicate replay with a single pass, checks the payment history and runs the notebook SQL for a corrected over-allocation and fixed-date aging. The test intercepts the final table write. A live Unity Catalog and Delta run is still required before switching reports.

Run `uv sync --locked` and `uv run python -m pytest`. The database test runs only with POSTGRES_DB set to `otc_test` and writes synthetic data. Use the application role in a disposable cluster. Run `tests/cdc/audit.sql` only in a disposable database as its administrator after setup. Run `tests/cdc/spark_history.py` in local Spark 4 for the SCD2 interval regression. The recorded design and implementation plan are under `docs/superpowers/`.
