# Order-to-Cash CDC lakehouse

Design for review · 16 December 2026

## Purpose and scope

Finance should be able to trace changes to invoices, invoice lines, payments and allocations, including who supplied a correction and why. An interrupted delivery must be recoverable without changing financial totals on retry. The first demonstration follows one invoice through partial payment, settlement and replay.

The selected design captures all 13 business tables in `configs/ingestion.yaml` and one audit table. Debezium takes the initial snapshot of the existing 2024–2025 baseline, then captures committed changes. Detailed audit history begins at cutover. A snapshot cannot recover earlier modifications. The stateful simulator and a separate failure test harness exercise the system.

Use the existing PostgreSQL 16, Docker Compose, Python, PyArrow, Databricks SDK, Unity Catalog and Delta stack. Keep the receiver local. Kafka, a second cloud storage service, a JSONL journal, live alerts, dashboard redesign and protection against loss of the entire host are out of scope. Preserve the current batch path during validation.

## Approaches and tradeoffs

| Decision | Selected approach and rationale | Alternatives considered |
| --- | --- | --- |
| Source capture | One Debezium snapshot and stream for all tables keeps a common source position and captures deletes and intermediate changes. | Watermark polling loses intermediate states. A separate Python snapshot needs a coordinated handoff. Selective CDC keeps two routine capture paths. |
| Business context | Transactional triggers enforce actor and reason with controlled initialization and maintenance. | Row columns alone lose delete context. Application-only outbox events can miss direct SQL. |
| Buffer | Direct Parquet files on persistent local storage support replay during a Databricks outage. A single uploader serves one destination. | WAL alone couples outages to source disk usage. Kafka or cloud storage adds operations. A JSONL journal duplicates storage and conversion work. |
| Simulation | Seeded lifecycle scenarios and independent fault injection make reconciliation reproducible. | Independent random updates are simpler but cannot demonstrate a complete settlement. |

## Proposed implementation

The following details are recommendations for approval. The first milestone runs locally without Databricks credentials.

```text
Historical load, then simulator → PostgreSQL + audit triggers
                                      ↓ logical replication
                                 Debezium Server
                                      ↓ batched HTTP
                                 Python receiver
                                      ↓ durable Parquet + manifest
                                 Local buffer
                                      ↓ independent SDK uploader
Databricks Landing → Bronze events → Silver current state → Gold history and KPIs
                            ↘ Ops receipts, reconciliation and failures
```

### 1. Source and audit

- Keep the 13 existing primary keys stable. Add an idempotent migration for new and existing databases. Never reset a populated volume. Provision a dedicated replication login, an explicit publication and one persistent logical slot. Limit the publication to the 14 tables. Use full replica identity on the four financial tables for old values and the existing primary keys for other deletes.
- On `sap.invoices`, `sap.invoice_lines`, `sap.payments` and `sap.payment_allocations`, use row triggers for inserts, updates and deletes. Require transaction-local actor, reason and operation ID. Record the authenticated session login separately from the asserted actor. Reject missing context and disallow primary-key changes, truncation and direct audit edits for application roles. Use a restricted trigger owner. The simulator's actor is an assertion, not proof of human identity.
- Write `audit.business_changes` in the same transaction. Store an increasing audit ID, source transaction ID, operation ID, table, row key, action, actor, session login, reason, context type and UTC timestamp. Store the detailed row values in CDC. Match within the same captured transaction by table, key and action, pairing repeated changes in audit ID and source order. Block publication of unmatched financial changes. Test two updates to the same key in one transaction.
- For a new database, run the historical generator under a dedicated initialization role before streaming. Record a baseline operation with counts, identity and reason instead of inventing per-row business actions. For a populated database, register existing data as a baseline without reloading it. Close initialization access before accepting routine writes. Maintenance requires a dedicated role, reason and row-level auditing. Never permit a caller-supplied flag alone to bypass the triggers.

### 2. Capture and durable acknowledgement

Use one pinned Debezium Server version with the PostgreSQL connector, `pgoutput`, initial snapshot, transaction metadata, persistent file offsets and the HTTP sink in batch mode. Send full JSON envelopes over the private Compose network. Keep delete events and disable redundant null tombstones. Verify the pinned image with mixed tables, transaction boundaries, retries, dates and exact decimals before integration. Derive each key from its own after or before image. A request may contain multiple tables and parts of different transactions.

Keep the simulator paused during initialization. Give each baseline run a unique generation. Confirm snapshot completion from connector state, reconcile per-table counts and keys against the stationary source, and include zero-row tables. Resume writes only after the local baseline is complete. Isolate abandoned snapshot attempts from the active generation. If offsets or the slot are lost after activation, halt and report a possible gap. Require explicit reconciliation and a new baseline before resuming. Never silently replace audit history.

1. A single ordered receiver validates each request. Write one compressed `events.parquet` per nonempty HTTP batch under `data/landing/cdc/<batch_id>/`. Use a temporary directory on the same persistent filesystem. Use a digest of generation and request body as the retry key. Store source sequence separately from the digest.
2. Preserve the JSON event value inside Parquet with envelope version, generation, event ID, kind, table, primary key, operation, source log position, transaction ID and ordinal, source and receipt timestamps, batch ID and row index. Retain transaction boundary records separately by kind. Preserve decimal precision. A read uses the after image and a delete uses the before key.
3. Validate readability, count and SHA-256. Write a manifest containing batch ID, sequence, generation, status, file name, bytes, digest and count. Flush and sync files, atomically publish the directory and sync its parent on the Linux volume before returning HTTP success. A repeated identical request verifies the existing publication. Never acknowledge a failed write. Ignore incomplete temporary directories on restart and preserve the last durable sequence across cleanup.
4. Maintain independent progress for connector offsets, local publications and remote receipts. Assume at-least-once delivery. On receiver failure, restart from saved offsets and monitor WAL retained by the slot. Alert on failed retries, disk pressure, stalled capture, oldest pending batch and backlog size. Pause the simulator before space runs out. Never discard pending data to make space.

### 3. Identity and replay

Use snapshot identities scoped to source, generation, table and primary key. For streamed rows use stable source identity, transaction ID including source position, event ordinal and log position. Verify stability across restarts and changed HTTP grouping. Keep source ordering separate from arrival time. Use ordered transaction END records and the within-transaction ordinal, preserving first-seen order on redelivery. A retry with a conflicting business payload must stop and be investigated. Exclude transient delivery timestamps from comparisons.

HTTP batches are transport units. Assemble complete committed transactions across batches using BEGIN, END and expected event counts. Check the pinned connector's transaction format. Boundary identifiers can contain different log positions for the same PostgreSQL transaction. Match within the ordered transaction window using its source and PostgreSQL transaction number, and keep the boundary positions to distinguish reused numbers. Never expose half a payment and allocation to reporting. Gate Silver on a contiguous series of completed transactions and a validated baseline. Retain a deletion marker or equivalent per-key ordering state to prevent stale replays from reviving deletes.

### 4. Delivery and lakehouse

- Adapt `src/ingestion/upload.py` for a CDC manifest and the existing volume under `raw_files/cdc/<batch_id>/`. Run one independent uploader, processing published batches in order. Verify file digests and publish the manifest last. Verify an existing remote manifest against local contents before reuse. Retry partial uploads. A remote manifest alone does not confirm ingestion.
- Write a new append-only logical history in `order_to_cash.bronze.cdc_events`. Deduplicate each input and use an insert-only Delta merge on event ID. Preserve repeated business changes with distinct IDs. Record the batch-to-event reconciliation in Ops, including duplicate counts. Write a matching `_SUCCESS.json` only after verifying every expected event is durable in Bronze. Include generation, batch ID, digest, counts and status. A missing receipt triggers safe reprocessing. Keep this progress independent of `watermarks.json`.
- Retain confirmed files locally and in CDC Landing for a proposed 24-hour safety window. Start with cleanup disabled until verification. Permit cleanup only for matched receipts and corresponding closed CDC batches. Keep unresolved files and legacy full/incremental directories. Bronze remains the durable replay source. Measure disk use and small-file counts before adding compaction.
- Build Silver from the latest valid event per key at a fixed transaction cutoff. Reuse existing validation, quarantine, customer matching and allocation checks. Keep audit links queryable. For malformed or incompatible changes, retain raw evidence, report the affected key and block advancement of the affected reporting run. Test additive and breaking changes.
- Rebuild Gold facts and KPIs using the existing models initially. Build product and customer history from ordered changes, including multiple changes between refreshes. Preserve earlier observed dimension versions, using existing Gold history and legacy product extracts up to cutover. Collapse unchanged attributes and distinguish equal timestamps with source order. Keep the baseline separate from later audit events.
- Track capture, Bronze receipt and downstream publication independently in Ops. Use shadow tables for validation. Run reporting refreshes only after the full cutoff reconciles. Keep the last successful reporting output visible on failure. Do not assume a single Delta transaction spans multiple tables.

#### Reporting and replay rules proposed for review

Record the transaction cutoff, UTC reporting date and transformation version with each run. Supply that date to Silver overdue checks and Gold aging and snapshot calculations in place of the execution date. Replay with the original parameters. A refresh for a different date is a new run, even if no rows have changed.

Retry transient failures at the same cutoff. If the source committed an invalid allocation, retain the failed check, affected keys and cutoff in Ops. Continue capture. Once a correction commits, reprocess all changes since the last successful publication through the corrected cutoff. Require complete transactions and valid final balances. Link the successful run to the failed run and correction without relabeling the invalid interval as successful. Test both the failure and recovery.

For historical facts, preserve existing dimension assignments at migration. For new sales, resolve customer and product attributes as known when the sale was recorded, using source order to distinguish same-day versions. Use the actual sale-line price for revenue. Keep the original link when later master data corrections are backdated. Record corrections in the change history. Retroactively restating previously published sales would require a separate reporting policy.

### 5. Simulation and proof

Use fixed seeds, explicit IDs and an injectable business clock distinct from capture time. Extend the existing simulator from one CRM opportunity through order, delivery, invoice, two confirmed payments and allocations. Add cancellation, failed payment, correction and an eligible physical delete. Use valid source statuses. The test harness injects faults only in isolated test data and volumes.

| Test | Required evidence |
| --- | --- |
| Baseline and restart | Snapshot matches all 14 source tables, including empty ones. A restarted snapshot cannot double the baseline. |
| Business audit | Two corrections and a deletion are individually traceable. Missing context fails. A rollback produces neither committed changes nor an audit record. |
| Receiver crash and duplicate POST | Crash before publication and after publication before acknowledgement. Retry with different batch boundaries. Each committed event appears once logically in Bronze. |
| Downstream outage | Stop the uploader, keep writing, restart and drain all pending batches. Verify digests, receipts and source counts. Measure bytes per hour and project six-hour capacity. |
| Financial replay | For a 10,000 MAD invoice, apply 4,000 then 6,000 MAD. Outstanding balances must be 10,000, 6,000 and 0. Repeat delivery and rebuild from Bronze with unchanged totals and history. |
| Invalid data and ordering | Over-allocation, missing transaction parts, corrupt files and incompatible schemas prevent false success. A stale replay cannot resurrect a deleted row. |

## Rollout and limits

1. Prove the local path through durable Parquet, including audit, restart and failure tests. Use the existing generator and one controlled lifecycle.
2. Validate upload, receipts and Bronze replay in isolated Databricks targets. Then validate Silver and Gold against a paused source at the same cutoff, comparing keys, balances, dimension history and dashboard inputs.
3. Keep the legacy jobs available until parity and recovery tests pass. Switch one writer per target at a time. On failure, stop promotion, preserve CDC and revert reporting to the last validated outputs. Resume batch ingestion only after reconciling the handoff. No automatic deletion of legacy data.

Local buffering covers process restarts and downstream outages within available capacity. It does not cover loss of the local disk, deliberate privileged tampering or a lost source log interval. Measure actual file volume, replay time and maximum safe outage before promising a service level. Leave exact image pins, retry intervals, disk thresholds, compression and test tooling to the implementation plan.

## Technical references

The [Debezium Server HTTP sink](https://debezium.io/documentation/reference/stable/operations/debezium-server.html) supports grouped JSON delivery. The [PostgreSQL connector](https://debezium.io/documentation/reference/stable/connectors/postgresql.html) describes snapshot and transaction metadata. The [engine failure model](https://debezium.io/documentation/reference/stable/development/engine.html) explains possible redelivery after a crash.
