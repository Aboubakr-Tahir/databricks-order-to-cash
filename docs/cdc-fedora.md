# CDC pilot on Fedora

Use the repository root on the CDC branch. The existing batch job and the original
PostgreSQL container stay in place. The test stack has a dedicated PostgreSQL volume,
no published port and its own replication offsets and event buffer.

## Existing installation

Both local settings files are private and ignored by Git. Keep them across restarts.
The test environment reads `.env.cdc-test` (PostgreSQL settings, generation and
two role passwords). The upload container also needs `.env.cdc-upload`
(DATABRICKS_HOST, DATABRICKS_TOKEN and CDC_JOB_ID for ingestion).

```bash
scripts/cdc-test ps
scripts/cdc-test exec -T receiver python -m src.cdc.preflight
scripts/cdc-test run --rm --no-deps --env-from-file .env.cdc-upload receiver python -m src.cdc.delivery
```

Delivery processes closed batches in order. Repeat it after newly captured transactions.
It skips confirmed batches. Keep the snapshot, offsets and buffer together.

## Databricks

Sync the CDC branch in a Databricks Git folder and set its absolute workspace path in
`DATABRICKS_PROJECT_ROOT` in `.env`. Run `uv run python scripts/create_jobs.py` for all three
jobs or `uv run python scripts/create_cdc_jobs.py` for the two CDC jobs only.
Neither command depends on a previously configured job. Use `--dry-run` to inspect paths.
Copy the two CDC IDs into `.env.cdc-upload`.

After delivery, choose a cutoff ending after the snapshot or a complete transaction.
Use a fresh run name for a changed cutoff or reporting date. The command submits the
reporting job and prints the link to monitor. Example for the December 16 test only:

```bash
uv run python scripts/report_cdc.py cdc_baseline_1216 4 2026-12-07
```

The generation comes from the local test settings. Sequence numbers vary between
installations. Notebook 10 validates the range and notebooks 03–08 write to
run-specific schemas. Compare the resulting Gold tables with the original ones
before changing Power BI. Some display-only SQL cells still read the original tables.

For a new database, see [CDC setup](cdc.md). The test overlay replaces the default
initialization mount. Restore all three business schemas **and** the public trigger
function into the empty test database before setup and sealing. Do not repeat
initialization on a populated volume.

## Automated upload and reporting

Set CDC_REPORT_JOB_ID in `.env.cdc-upload` to the numeric ID of
`otc_cdc_reporting`. Keep CDC_JOB_ID for `otc_cdc_ingestion`. Use one uploader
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
To build a separate Desktop project from a validated run:

```bash
python scripts/powerbi_cdc.py cdc_trial01_1216
```

Extract the resulting archive from `data/` into a new directory. Open its
PBIP file in Power BI Desktop, authenticate to the Databricks SQL warehouse and
refresh. Verify the five pages and measures before publishing. The project
uses Import mode and stays on that run until another archive is generated.
