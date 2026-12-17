# CDC pilot on Fedora

Run these commands from the root of `feature/debezium-cdc-lakehouse` with Bash, uv and Docker Compose v2.24.4 or later. The isolated database has no published port. It can run alongside the batch database.

## First local run

On a new checkout, run the following once.

```bash
scripts/cdc-test init
scripts/cdc-test ps
scripts/cdc-test check
```

`init` creates a private `.env.cdc-test` from [the template](../.env.cdc-test.example), with fresh passwords, a generation ID and unique Docker names. It builds the receiver, initializes CRM, ERP and SAP from the six SQL scripts, sets up the audit roles, generates 49,410 historical rows, seals the baseline and starts Debezium. It never starts the cloud uploader.

Container health can turn green while Debezium is still copying the source. The initializer waits up to three minutes for all 14 tables, including the audit log, to reconcile. If it times out, repeat **only** `scripts/cdc-test check`. Keep the source quiet during this check. If the first start fails, inspect `scripts/cdc-test ps` and `scripts/cdc-test logs --tail 30 postgres receiver debezium` before resuming. Keep the settings file with the volumes. The initializer refuses to replace an existing settings file.

After the first successful check, post one test order and two payments. Use a different case name for a new order.

```bash
scripts/cdc-test exec -T receiver python -m src.data_generator.lifecycle Case01 --date 2026-01-05 --exceptions
scripts/cdc-test check
```

The balance goes from 10,000 to 6,000 to 0 MAD. Wait for Debezium to catch up before comparing the 14 tables again.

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

For a single Git folder, set `DATABRICKS_PROJECT_ROOT` in `.env` to the CDC checkout. For two folders set it to the batch checkout and set `DATABRICKS_CDC_ROOT` to the CDC checkout. Pull the matching branches first. An explicit `--root` overrides both settings.

```bash
uv run python scripts/create_jobs.py --dry-run
uv run python scripts/create_jobs.py
cp -n .env.cdc-upload.example .env.cdc-upload
chmod 600 .env.cdc-upload
```

Use `scripts/create_cdc_jobs.py` instead if the batch job is managed separately. Fill in the host, token and both printed CDC job IDs in `.env.cdc-upload`. These IDs also work with a custom job prefix. Keep both private files out of Git.

## Manual delivery and reporting

Use a single uploader. Skip this section if the scheduler is already running. Stop writes, wait for `check` to pass and send all closed batches. A retry skips confirmed batches.

```bash
scripts/cdc-test run --rm --no-deps --env-from-file .env.cdc-upload receiver python -m src.cdc.delivery
CUTOFF=$(scripts/cdc-test exec -T receiver cat /app/data/landing/cdc/.sequence)
RUN=cdc_demo_01
uv run python scripts/report_cdc.py "$RUN" "$CUTOFF" 2026-12-17
```

The example uses a fixed business date for repeatable aging. Use a fresh run name when the generation, cutoff, date or code changes. Wait for all eight reporting tasks to succeed before exporting the model. The generation comes from `.env.cdc-test`. The reporting job uses `CDC_REPORT_JOB_ID` from `.env.cdc-upload`.

## Automated upload and reporting

Use the reporting and ingestion IDs configured above. Use one uploader
per buffer. Stop manual uploads before enabling the scheduler.

```bash
scripts/cdc-test build receiver
scripts/cdc-test up -d --no-deps scheduler
scripts/cdc-test logs --tail 30 scheduler
scripts/cdc-test stop scheduler
```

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

Extract the resulting archive from `data/` into a new directory. Open its
PBIP file in Power BI Desktop, authenticate to the Databricks SQL warehouse and
refresh. Verify the five pages and measures before publishing. The project
uses Import mode and stays on that run until another archive is generated.
