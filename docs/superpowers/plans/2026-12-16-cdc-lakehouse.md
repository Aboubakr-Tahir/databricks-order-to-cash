# Order-to-Cash CDC Implementation Plan

**Goal:** Preserve an auditable timeline of committed changes and replay it without counting payments twice.

**Architecture:** Debezium Server snapshots PostgreSQL and sends ordered HTTP batches to a Python receiver. An independent uploader moves durable Parquet batches into Landing. Bronze retains events while Silver and Gold consume complete, validated transactions.

**Tech Stack:** PostgreSQL 16, Compose, Python 3.12, PyArrow, psycopg, pytest, Databricks SDK, Spark and Delta.

**Spec:** [Approved design](../specs/2026-12-16-cdc-lakehouse-design.md)

## Global Constraints

- Capture the 13 configured tables and audit.business_changes. Enforce context on invoices, invoice lines, payments and payment allocations.
- No Kafka, JSONL spool, new cloud storage or production changes during tests. Isolate database, offsets, local files, slot and reporting targets.
- Keep existing batch commands and historical data intact. Disable cleanup by default, with a 24-hour minimum after verified ingestion.
- Work locally. No commits or remote deployment. Use project dependencies and isolated test volumes only.

## Review Focus

1. Reordered HTTP groupings preserve event identities, even if multiple changes share a log position.
2. A role cannot bypass audit requirements by setting its own initialization context.
3. A crash after a directory rename must never expose a partial batch or reuse a sequence.
4. A mismatched success receipt must never permit cleanup.
5. A later correction can unblock reporting without changing the failed run or prior aging date.

## Local capture

Local verification used Python 3.12 in Docker because Windows blocked the host launcher. The SQL audit checks and 21 pytest tests passed. Compose used private test projects with no exposed database ports. Debezium recovered after a connector outage and a separate receiver outage. The final reconciliation matched all 14 tables, including 45 audit entries. Preflight tests rejected missing offsets, missing slots and a changed generation. The running installation resumed with its existing state. Deliberate destruction of real offsets and slots was excluded.

Spark 4 passed offline replay, product deletion and reinsertion, over-allocation correction and fixed-date aging tests. The expanded Python suite passed all 22 tests, including a late correction with replay of the original cutoff. The local Delta check reconciled 191 events, 60 valid Silver rows and 40,000 MAD invoiced and collected. See [local evidence](../../cdc.md#local-acceptance-results). No cloud job or cutover was performed.

### Task 1. Audit and publication

- [x] Add `tests/cdc/audit.sql` for missing context, forged initialization, rollback, two updates to one key, deletion and direct audit edits. Before migration, the assertions must fail on an isolated database.
- [x] Create opt-in `infra/cdc/setup.sql` for fresh and populated databases. Define least-privilege roles, owner-protected triggers, transaction-local actor/reason/operation ID, audit ID, login, source transaction and UTC time. Limit initialization to a dedicated role before sealing the baseline. Record counts and reason on seal. Provide full before images on four tables and an explicit 14-table publication.
- [x] Run setup twice with `psql -v ON_ERROR_STOP=1`, then the audit script. Assert 14 published tables, rejected unauthorized changes, exact audit counts and preserved baseline rows.

### Task 2. Durable HTTP receiver

- [x] Add `tests/cdc/test_receiver.py` for mixed snapshot, BEGIN/END, repeated same-key updates, delete before keys, decimal fidelity, regrouped events, restart and damaged files. Run `uv run pytest tests/cdc/test_receiver.py` and verify the missing implementation fails.
- [x] Implement `src/cdc/events.py` normalization from the per-record envelope and configured key map. Generate IDs from generation/table/key for snapshot reads, source/transaction/log position/ordinal for changes, distinct keys for boundaries. Preserve raw JSON.
- [x] Implement `src/cdc/receiver.py` with a serialized POST handler and `publish(root: Path, generation: str, body: bytes) -> dict`. Persist the retry digest, sequence, events.parquet and manifest on one Linux volume. Fsync, rename, sync parent, then acknowledge. Recover abandoned writes and reject malformed data or low disk.
- [x] Rerun receiver tests. Inject failure before and after rename. Verify no premature success, no partial publication, stable event IDs and monotonic sequence after cleanup.

### Task 3. Compose and snapshot

- [x] Add `compose.cdc.yaml`, `infra/cdc/Dockerfile`, `infra/cdc/application.properties` and example settings. Validate required settings and private networking with `docker compose -f compose.yaml -f compose.cdc.yaml config --quiet`.
- [x] Pin a verified Server image with batched HTTP, transaction metadata, pgoutput, persistent offsets and initial snapshot. Keep tombstones disabled. Run receiver and source with independent durable storage. Provide a preflight and snapshot reconciliation command in `src/cdc/check.py`.
- [x] Use an isolated Compose project, override fixed names and ports, reconcile every baseline key including empty tables. Test actual HTTP payloads, mixed transactions, restarts, loss of receiver and duplicate delivery. Stop on state loss or gaps. Document the recovery and capacity checks in `docs/cdc.md`.

### Task 4. Business simulation and local proof

- [x] Create `tests/cdc/test_lifecycle.py` and `src/data_generator/lifecycle.py`. Use an isolated deterministic case with explicit IDs and a business date. Extend existing generation helpers where compatible.
- [x] Drive a CRM opportunity through order, delivery and invoice for 10,000 MAD. Apply 4,000 and 6,000 MAD in separate committed transactions. Test balances 10,000, 6,000 and 0. Exercise failed payment, cancellation, correction, physical delete and rolled-back changes.
- [x] Check captured transaction counts and pair each audit row with exactly one change, including two updates of the same key. Verify local restart and recovery with the simulator paused during snapshot.

## Delivery and reconciliation

### Task 5. Idempotent delivery

- [x] Write `tests/cdc/test_delivery.py` using a fake Files API and job runner. Exercise missing/corrupt uploads, unavailable destination, retry after commit and wrong generation or checksum in a receipt.
- [x] Add `src/cdc/delivery.py` using the existing upload and receipt conventions from `src/ingestion/upload.py` and `src/pipelines/incremental_pipeline.py`. Upload in sequence under raw_files/cdc, verify digest and publish manifest last. Confirm a matching receipt before eligibility for opt-in cleanup. Exclude legacy directories.
- [x] Run `uv run pytest tests/cdc/test_delivery.py`. Assert replay drains pending batches and only confirmed closed batches older than 24 hours qualify.

### Task 6. Bronze history

- [x] Add `notebooks/01_bronze/09_cdc_events.ipynb` for isolated CDC Bronze and Ops targets. Reject digest conflicts, deduplicate by event ID, insert only unseen events. Reconcile expected IDs and counts before writing _SUCCESS.json.
- [x] Add `src/cdc/replay.py` and `tests/cdc/test_replay.py` for complete transaction boundaries, ordinal ordering, idempotent deletes, conflicting duplicates, additive fields, audit matching and gaps. Test replays with new request boundaries.
- [x] Verify fixture and isolated Spark runs preserve both updates to one invoice, exclude rollbacks and block incomplete transactions. Do not write to live Databricks targets.

### Task 7. Reporting and cutover

- [x] Add `notebooks/02_silver/10_cdc_state.ipynb` for ordered current state and delete markers. Parameterize notebooks 03–08 for shadow inputs, reporting date and fixed cutoff, preserving default batch behavior. Reuse quality and reconciliation checks.
- [x] Extend dimension history from CDC while preserving legacy assignments, using source order for ties. Keep original sale prices. Record version, cutoff, reporting date and invalid intervals in Ops. Permit new corrected runs without changing original outcomes.
- [x] Test over-allocation followed by correction, fixed-date aging, late corrections and replay against the same balances. Check simulated keys and KPI totals in a local Delta warehouse. Document recovery, limits and manual cutover in `docs/cdc.md`.
- [ ] Before promotion, validate Files API delivery, job receipts and Unity Catalog access in an isolated workspace. Compare legacy assignments, source keys and dashboard KPIs at the same cutoff.
- [x] Run `uv run pytest`, Compose validation and isolated integration checks. Report unavailable runtime checks separately. Keep deployment and removal of legacy ingestion outside this change.
