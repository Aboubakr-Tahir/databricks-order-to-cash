"""Run the CDC notebooks in a fresh local Spark 4 / Delta 4 warehouse.

Use only the financial simulator's --exceptions acceptance volume. The notebook
parameters, volume path and catalog are adapted locally. All Delta writes are real.
"""
import json
import os
import re
import shutil
import sys
import tempfile
from datetime import date
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

from pyspark.sql import SparkSession

project = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(project))
from src.cdc.events import KEYS
from src.cdc.replay import replay

source = Path(sys.argv[1]).resolve()
work = Path(tempfile.mkdtemp(prefix="otc-local-"))
print("Local warehouse", work)
os.chdir(work)
warehouse = work / "warehouse"
landing = work / "landing"
params = {}
spark = (SparkSession.builder.master("local[2]").appName("otc-offline")
         .config("spark.sql.warehouse.dir", str(warehouse))
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.shuffle.partitions", "1")
         .config("spark.databricks.delta.snapshotPartitions", "1")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .config("spark.driver.memory", "3g")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")


def put(path, content, overwrite=False):
    path = Path(path)
    assert path.resolve().is_relative_to(work) and (overwrite or not path.exists())
    path.write_text(content)
    return True


def notebook(number):
    path, = (project / "notebooks").glob(f"*/{number:02d}_*.ipynb")
    print("Running", path.name, params["batch_id"])
    widgets = SimpleNamespace(text=params.setdefault, get=params.__getitem__)
    tools = SimpleNamespace(widgets=widgets, fs=SimpleNamespace(put=put, ls=lambda path: []))
    scope = dict(spark=spark, dbutils=tools, display=lambda frame: None)
    for index, cell in enumerate(json.loads(path.read_text(encoding="utf8"))["cells"]):
        code = "".join(cell["source"])
        if cell["cell_type"] != "code" or code.lstrip().startswith("%"):
            continue
        code = code.replace('"/Volumes/order_to_cash/landing/raw_files/cdc"', f'"{landing}"')
        code = code.replace('"order_to_cash"', '"spark_catalog"').replace("order_to_cash.", "spark_catalog.")
        exec(compile(code, f"{path.name} cell {index}", "exec"), scope)


for layer in ["ops", "bronze", "gold"]:
    spark.sql(f"CREATE SCHEMA {layer}")
# Supply the typed legacy tables from the source DDL. No connection to PostgreSQL is needed.
for sql_path in (project / "infra/postgres").glob("*_tables.sql"):
    ddl = sql_path.read_text(encoding="utf8")
    for name, body in re.findall(r"CREATE TABLE IF NOT EXISTS ([\w.]+) \((.*?)\n\);", ddl, re.S):
        fields = re.findall(r"^\s*(\w+)\s+((?:VAR)?CHAR\(\d+\)|NUMERIC\(\d+,\s*\d+\)|INTEGER|DATE|TIMESTAMPTZ)", body, re.M)
        schema = ", ".join(key + " " + ("STRING" if kind.startswith(("CHAR", "VARCHAR")) else
                            kind.replace("TIMESTAMPTZ","TIMESTAMP").replace("NUMERIC","DECIMAL"))
                           for key, kind in fields)
        spark.sql(f"CREATE TABLE bronze.{name.replace('.', '_')} ({schema}) USING DELTA")

manifests = sorted([json.loads(p.read_bytes()) for p in source.glob("*/manifest.json")],
                   key=lambda item: item["sequence"])
assert manifests and len({m["generation"] for m in manifests}) == 1
for manifest in manifests + manifests[-1:]:
    params["batch_id"] = batch = manifest["batch_id"]
    folder = landing / batch
    if not folder.exists():
        folder.mkdir(parents=True)
        for file in ("events.parquet","manifest.json"):
            shutil.copyfile(source / batch / file, folder / file)
    notebook(9)
    receipt = json.loads((folder / "_SUCCESS.json").read_bytes())
    assert receipt["inserted"] + receipt["duplicates"] == manifest["count"]
    assert receipt["sha256"] == manifest["sha256"]

assert spark.table("ops.cdc_batches").count() == len(manifests)
records = [r.asDict() for r in spark.table("bronze.cdc_events").orderBy("sequence","row_index").collect()]
assert len(records) == len({r["event_id"] for r in records})
state = replay(records)
print("Bronze replay reconciled", len(records), "events")
params.update(batch_id="cdc_local",generation=manifest["generation"],cutoff=str(manifest["sequence"]),
              report_date="2026-02-05",corrects="")
for number in [10, 3, 4, 5, 6, 7, 8]:
    notebook(number)
for table, key in KEYS.items():
    if table == "audit.business_changes":
        continue
    rows = spark.table("silver_cdc_local." + table.replace(".", "_")).select(key).collect()
    assert sorted(r[key] for r in rows) == sorted(state[table]), table
print("All 13 Silver key sets match Bronze replay")
expected = sum(Decimal(row["total_amount"]) for row in state["sap.invoices"].values())
assert expected > 0
invoices = spark.table("gold_cdc_local.fact_invoices").collect()
assert len(invoices) == len(state["sap.invoices"])
assert {r.invoice_id for r in invoices} == set(state["sap.invoices"])
for row in invoices:
    assert row.total_amount == Decimal(state["sap.invoices"][row.invoice_id]["total_amount"])
    assert row.paid_amount == row.total_amount and row.outstanding_amount == 0
executive, = spark.table("gold_cdc_local.kpi_executive").collect()
assert executive.snapshot_date == date.fromisoformat(params["report_date"])
assert executive.total_invoices == len(invoices)
assert executive.total_invoiced == executive.allocated_cash == executive.cash_received == expected
assert executive.outstanding == executive.unallocated_cash == executive.overdue_amount == 0
assert executive.collection_rate_pct == 100
assert executive.order_value == sum(Decimal(r["line_amount"])
                                    for r in state["erp.sales_order_lines"].values())
assert spark.table("gold_cdc_local.kpi_receivables_aging").count() == 0
sales = spark.table("gold_cdc_local.fact_sales_order_lines").collect()
assert len(sales) == len(state["erp.sales_order_lines"])
for row in sales:
    assert row.customer_key not in (None, "UNKNOWN") and row.product_key not in (None, "UNKNOWN")
    assert row.unit_price == Decimal(state["erp.sales_order_lines"][row.order_line_id]["unit_price"])
sale_products = {row.order_line_id: row.product_key for row in sales}
for fact, link in [("fact_deliveries", "order_line_id"), ("fact_invoice_lines", "erp_order_line_id")]:
    lines = spark.table("gold_cdc_local." + fact).collect()
    assert len(lines) == len(sales)
    for row in lines:
        assert row.product_key == sale_products[row[link]], (fact, row[link], row.product_key)
print("CDC pipeline passed", len(invoices), "settled invoices", expected, "MAD")
spark.stop()
