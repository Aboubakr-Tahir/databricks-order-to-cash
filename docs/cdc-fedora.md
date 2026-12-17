# CDC pilot on Fedora

Run these commands from the root of `feature/debezium-cdc-lakehouse` with Bash, uv and Docker Compose v2.24.4 or later. The isolated database has no published port. It can run alongside the batch database. Local capture needs no Databricks credentials. For cloud delivery, choose either [manual reporting](#manual-delivery-and-reporting) or the [scheduler](#automated-upload-and-reporting).

## First local run

On a new checkout, run the following once.

```bash
scripts/cdc-test init
scripts/cdc-test ps
scripts/cdc-test check
```

`init` creates a private `.env.cdc-test` from [the template](../.env.cdc-test.example), with fresh passwords, a generation ID and unique Docker names. It builds the receiver, initializes CRM, ERP and SAP from the six SQL scripts, sets up the audit roles, generates 49,410 historical rows, seals the baseline and starts Debezium. It never starts the cloud uploader.

Container health can turn green while Debezium is still copying the source. The initializer waits up to three minutes for the 13 business tables and the audit log to reconcile. Wait for **CDC ready. All 14 tables match PostgreSQL.** Keep the source quiet during this check. If initialization stops, use the [recovery steps](#recover-an-interrupted-first-run).

After the first successful check, post one test order and two payments. Use a different case name for a new order.

```bash
scripts/cdc-test exec -T receiver python -m src.data_generator.lifecycle Case01 --date 2026-01-05 --exceptions
scripts/cdc-test check
```

The balance goes from 10,000 to 6,000 to 0 MAD. Wait for Debezium to catch up before comparing the 14 tables again.

## Recover an interrupted first run

The [initializer](../scripts/init_cdc.py) writes credentials before it builds the receiver. It refuses to replace that file on a second attempt.

- **Snapshot timeout** — leave the connector running. Pause all writes, check `scripts/cdc-test logs --tail 30 receiver debezium` and repeat `scripts/cdc-test check` after capture catches up.
- **First receiver build failed before PostgreSQL started** — fix the build problem. Confirm the original error occurred at `build receiver` and that `scripts/cdc-test ps -a` shows no containers. Only for this unused configuration, preserve the private file under a new ignored name and start a fresh initialization.

```bash
mv -n .env.cdc-test ".env.cdc-test.failed-$(date +%s)" &&
  scripts/cdc-test init
```

- **PostgreSQL has already started or the failure stage is unclear** — keep the settings, database, offsets and buffer together. Inspect `scripts/cdc-test ps -a` and `scripts/cdc-test logs --tail 30 postgres receiver debezium`. Resume a completed setup using the commands below. For a partial setup, check the [role and baseline requirements](cdc.md#start-on-a-dedicated-development-database) before proceeding. Never reseed a populated source.

## Existing installation

Keep the existing `.env.cdc-test`, database, offsets and event buffer together. Older settings files without the new naming variables retain the original Docker names. If the services are stopped, resume them with the same files.

```bash
scripts/cdc-test up -d --wait postgres receiver debezium
scripts/cdc-test exec -T receiver python -m src.cdc.preflight
scripts/cdc-test check
```

The SQL initialization mount is used only on a new, empty PostgreSQL volume. For an older **empty** development database that already started without CRM, ERP and SAP, load the six SQL files before applying the [role setup and sealing steps](cdc.md). Never repeat this repair against a populated source.

```bash
cat infra/postgres/*.sql | scripts/cdc-test exec -T postgres sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB"'
```

## Databricks

Complete the [full batch setup](../README.md#continue-in-databricks-and-power-bi) first. Notebook 10 reads the 13 original Bronze table schemas. Previous product prices are taken only from audited imports before the initial Debezium snapshot and only for earlier versions of the same product. Preserve these landing files and the ingestion audit. Notebook 06 rebuilds the run's dimensions without importing current Gold tables.

For a single Git folder, set `DATABRICKS_PROJECT_ROOT` in `.env` to the CDC checkout. For two folders set it to the batch checkout and set `DATABRICKS_CDC_ROOT` to the CDC checkout. Pull the matching branches first. An explicit `--root` overrides both settings. Include `src/`, `configs/`, `notebooks/` and `dashboards/` in the CDC folder. Ensure the notebook environment can import PyYAML and create schemas in `order_to_cash`.

| Setting | File | Default job | Tasks in order |
| --- | --- | --- | --- |
| `DATABRICKS_JOB_ID` | `.env` | `otc_incremental_pipeline` | 02 → 03 → 04 → 05 → 06 → 07 → 08 |
| `CDC_JOB_ID` | `.env.cdc-upload` | `otc_cdc_ingestion` | 09 |
| `CDC_REPORT_JOB_ID` | `.env.cdc-upload` | `otc_cdc_reporting` | 10 → 03 → 04 → 05 → 06 → 07 → 08 → 11 |

```bash
uv run python scripts/create_jobs.py --dry-run
uv run python scripts/create_jobs.py
cp -n .env.cdc-upload.example .env.cdc-upload
chmod 600 .env.cdc-upload
```

Use `scripts/create_cdc_jobs.py` instead if the batch job is managed separately. Fill in the host, token and both printed CDC job IDs in `.env.cdc-upload`. These IDs also work with a custom job prefix. Keep both private files out of Git.

## Manual delivery and reporting

Skip this section if the scheduler is already running. Stop writes and wait for `scripts/cdc-test check` to pass. Check that `docker compose run --help` lists `--env-from-file`. A retry skips confirmed batches.

```bash
scripts/cdc-test run --rm --no-deps --env-from-file .env.cdc-upload receiver python -m src.cdc.delivery
```

Continue only after all batches are confirmed. Check that the final sequence matches the last confirmed batch. The [reporting script](../scripts/report_cdc.py) gives exported shell variables priority over `.env.cdc-upload`. The following command clears stale IDs and credentials for this invocation only. Use distinct, positive ingestion and reporting job IDs.

```bash
CUTOFF=$(scripts/cdc-test exec -T receiver cat /app/data/landing/cdc/.sequence)
RUN=cdc_demo_01
env -u CDC_JOB_ID -u CDC_REPORT_JOB_ID -u DATABRICKS_HOST -u DATABRICKS_TOKEN \
  uv run --locked python scripts/report_cdc.py "$RUN" "$CUTOFF" 2026-12-17
```

The example uses a fixed business date for repeatable aging. Use a fresh run name when the generation, cutoff, date or code changes. Wait for all eight reporting tasks to succeed before exporting the model. The generation comes from `.env.cdc-test`. Open the printed run URL to monitor the job selected by `CDC_REPORT_JOB_ID`.

## Automated upload and reporting

Use the reporting and ingestion IDs configured above. Use one uploader
per buffer. Stop manual uploads before enabling the scheduler.

```bash
scripts/cdc-test build receiver
scripts/cdc-test up -d --no-deps scheduler
scripts/cdc-test logs --tail 30 scheduler
```

To pause automatic uploads, run `scripts/cdc-test stop scheduler`. Local capture continues.

Start the source, receiver and connector first. The scheduler checks immediately,
then waits 15 minutes after each pass. It uploads pending files, waits for their
Bronze receipts and runs reporting only at a completed snapshot or transaction
boundary. The report date is the UTC receipt date of the last batch. Each new
cutoff gets a separate schema and consumes serverless compute and storage.
A successful report advances the local `.reported` marker. No scheduled cleanup
is enabled. Keep the host and Docker running. After a host restart check the
source, receiver and connector before resuming.

If a job fails, inspect the run and repair it in Databricks with its original
parameters. A retry uses the same idempotency token for the same generation
and cutoff. Check the logs for the new run name. The process never switches
Power BI automatically.

## Power BI validation

Notebook 11 reads the project's TMDL files and checks 16 tables, 235 imported
columns, dimension keys and all 18 model relationships, including the inactive
due-date relationship. It runs after notebook 08 for newly configured jobs.
Set `RUN` to the validated report name from manual submission or scheduler logs. The offline export cannot check the remote schema.

```bash
uv run python scripts/powerbi_cdc.py "$RUN"
```

Extract `data/powerbi_<run>.zip` into a new directory. Open the PBIP file in Power BI Desktop. Set the host and warehouse path, confirm that `GoldSchema` is `gold_<run>`, then sign in and refresh. For example, `cdc_demo_01` uses `gold_cdc_demo_01`. Replace `gold` in the [verification query](verification.md#compare-power-bi-with-gold) with that schema. Check all five pages. The model stays on the selected run until you change the parameter or open another export.

## Compare the two snapshots

The README screenshots show the historical batch report. The retained CDC example adds one MAD 10,000 order paid in two installments of MAD 4,000 and MAD 6,000. Both the invoiced and allocated amounts rise by MAD 10,000, so the outstanding balance stays the same.

| Unfiltered metric | Batch snapshot | CDC after payment |
| --- | ---: | ---: |
| Orders | 2,916 | 2,917 |
| Order value (MAD) | 632,156,548.22 | 632,166,548.22 |
| Invoiced (MAD) | 520,632,094.90 | 520,642,094.90 |
| Allocated (MAD) | 401,883,455.97 | 401,893,455.97 |
| Outstanding (MAD) | 118,748,638.93 | 118,748,638.93 |
| Collection rate | 77.19% | 77.19% |

On 17 December 2026, replaying six retained batches (49,542 events) twice produced the same final state. The displayed totals in the existing Power BI import agreed at the precision shown. These figures belong to that run. For a new generation, compare your own Gold data with a refreshed report.
