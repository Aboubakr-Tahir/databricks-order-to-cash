# Verify an Order-to-Cash run

Use this checklist after the [setup walkthrough](../README.md#continue-in-databricks-and-power-bi). Run shell commands from the repository root. Keep the Git commit, batch ID, Databricks run ID and Power BI refresh time together so you can trace a number back to its source.

## Check the input and the job

1. Run `git rev-parse --short HEAD`. Compare it with the commit shown in the Databricks Git folder. Jobs read workspace notebooks, so pulling a branch changes what the next run executes.
2. For a full load, open `data/landing/full/<batch_id>/manifest.json`. Expect `SUCCESS`, 13 tables and equal `source_count` and `parquet_count` for every table. The seeded example produced 49,410 rows. Incremental manifests include only tables with changes.
3. Run `uv run --locked python scripts/create_jobs.py --dry-run` to preview paths. In **Jobs & Pipelines**, check the live task graph and parameters. The creation script compares paths, dependencies and job parameter names. Review fixed task parameters separately, especially any hardcoded `batch_id`.
4. For the initial load, verify notebooks 01 and 03–08 succeeded with the same ID. For an incremental load with changes, verify all seven tasks 02–08 succeeded. A run with no source changes exits locally.

## Retry an incremental batch

The [runner](../src/pipelines/incremental_pipeline.py) looks for a successful, nonempty incremental manifest under `data/landing/incremental/` whose `previous_batch_id` matches `last_batch_id` in `data/checkpoints/watermarks.json`. Keep both files. Inspect the matching folder under `/Volumes/order_to_cash/landing/raw_files/incremental/<batch_id>/`.

| Last file present | What it proves | Next step |
| --- | --- | --- |
| No `manifest.json` | Upload may be incomplete or may never have started. | Retry the pipeline. It can overwrite partial Parquet files and publishes the manifest last. |
| `manifest.json` | The uploader published the files. | Check for a running job before retrying. |
| `_SUCCESS.json` | Bronze ingestion completed. | Inspect Silver and Gold. Resolve any failed task before retrying. |
| `_PIPELINE_SUCCESS.json` | The local runner recorded a successful job. | Confirm the recorded run belongs to this job and batch and all seven tasks succeeded. |

On resume, the runner checks the batch ID, success status and presence of a run ID. It trusts an existing receipt without looking up the run in Databricks. If the receipt conflicts with the run history, stop and investigate before advancing the checkpoint. If several pending batches share the same predecessor, reconcile their source ranges first.

After fixing a failure, wait for any active run to finish. Retry the pending batch without generating more transactions.

```bash
uv run --locked python -m src.pipelines.incremental_pipeline
```

After a batch with changes succeeds, check that `last_batch_id` matches the batch. Keep the original checkpoint across restarts. Reinitializing it from the full load would lose the later watermarks.

## Compare Power BI with Gold

Run this read-only query in the Databricks SQL editor after notebook 08 succeeds. Use the same schema as `GoldSchema` in Power BI. The checked-in project uses `gold`.

```sql
SELECT snapshot_date, total_orders, order_value, total_invoiced,
       cash_received, allocated_cash, outstanding,
       ROUND(collection_rate_pct, 2) AS collection_rate_pct,
       ROUND(total_invoiced - allocated_cash - outstanding, 2) AS invoice_gap
FROM order_to_cash.gold.kpi_executive;
```

Open the [Power BI project](../dashboards/powerbi/order_to_cash_dax.pbip) in Power BI Desktop. Confirm the host, warehouse HTTP path and schema under **Transform data → Edit parameters**. Choose **Refresh**, wait for completion and clear all filters. An existing Import report can display older data.

- **Measure validation** should agree with the query on order count, invoiced value, allocated cash and outstanding balance. Expect an invoice gap of **0.00 MAD**. Investigate any sales lines with unknown customer or product keys.
- **Executive Overview** and **Sales Performance** should agree on order value. Compare the outstanding balance on **Order-to-Cash** and **Finance & Receivables**.
- **Collection Rate %** divides the amount allocated to the selected invoices by their invoiced value. **Cash Received** uses the payment date. A January payment for a December invoice contributes to December's collection rate and January's receipts.
- The aging chart uses a global snapshot. It stays unchanged when you filter by year or customer.
- The [DAX measure](../dashboards/powerbi/order_to_cash_dax.SemanticModel/definition/tables/_measures.tmdl) `Average Delivery Lead Days` weights each delivered line equally. A shipment with multiple lines therefore counts several times. The current report visuals do not use this measure.

## Scope of the last review

On 17 December 2026, the batch review at `6a21925` passed five local tests and verified the seven workspace task paths. The last recorded successful batch execution was on 7 December, before the reviewed changes. A fresh Databricks execution followed by a Power BI refresh is still needed to validate a new deployment.

The CDC review at `c74895a` passed 37 local tests and skipped the disposable database test. An independent Docker bootstrap reconciled all 14 published tables. The [CDC comparison](cdc-fedora.md#compare-the-two-snapshots) covers the retained events and an existing Power BI import. The last recorded successful CDC jobs ran on 16 December, before the reviewed changes.
