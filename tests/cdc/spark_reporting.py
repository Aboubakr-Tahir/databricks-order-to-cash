"""Offline acceptance check. Pass the unpruned CDC root and a completed --exceptions case."""
import ast
import json
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession
from pyspark.sql.readwriter import DataFrameWriter

project = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(project))
from src.cdc.replay import replay, validate_baseline


def find_cell(path, phrase):
    notebook = json.loads((project / "notebooks" / path).read_text(encoding="utf8"))
    for cell in notebook["cells"]:
        source = "".join(cell["source"])
        if cell["cell_type"] == "code" and phrase in source:
            return source
    raise AssertionError(phrase)


def load_statement(path, phrase, kind):
    node = next(node for node in ast.parse(find_cell(path, phrase)).body
                if isinstance(node, kind) and phrase in ast.unparse(node))
    exec(compile(ast.Module([node], type_ignores=[]), path, "exec"), globals())


spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone", "UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
root, case = sys.argv[1:]
key = "CDC-" + case
files = [str(p) for p in Path(root).glob("*/events.parquet") if not p.parent.name.startswith(".")]
records = [r.asDict() for r in spark.read.parquet(*files).orderBy("sequence","row_index").collect()]
validate_baseline(records)
state = replay(records)
assert replay(records + records) == state
assert state["sap.invoices"][key]["status"] == "PAID"
assert key + "-failed" not in state["sap.payments"]
assert [r["op"] for r in records if r["source_table"] == "sap.payments"
        and r["record_id"] == key + "-failed"] == ["c", "u", "u", "d"]
assert not any(a["operation_id"] == key + "-failed-rollback"
               for a in state["audit.business_changes"].values())
amounts = sorted(Decimal(a["allocated_amount"]) for a in state["sap.payment_allocations"].values()
                 if a["invoice_id"] == key)
assert amounts == [4000, 6000]
print("Spark read and duplicate replay passed", len(records))

SILVER = GOLD = "global_temp"
CDC = True
REPORT_DATE = date(2026, 2, 5)
load_statement("02_silver/05_business_entities.ipynb", "BUSINESS_CHECKS", ast.Assign)
spark.sql("SELECT 'I' invoice_id, 10000.00 total_amount").createOrReplaceGlobalTempView("sap_invoices")
failed = []
for amount in (10001, 10000):
    spark.sql(f"SELECT 'I' invoice_id, {amount} allocated_amount").createOrReplaceGlobalTempView(
        "sap_payment_allocations")
    failed.append([r.violation_key for r in spark.sql(BUSINESS_CHECKS["invoice_allocations_exceed_invoice"]).collect()])
assert failed == [["I"], []], failed
print("Over-allocation and correction passed")

kpis = "03_gold/08_business_kpis.ipynb"
load_statement(kpis, "def save_kpi", ast.FunctionDef)
spark.sql("""SELECT 'customer' master_customer_id, 6000 outstanding_amount, DATE '2026-02-04' due_date
          """).createOrReplaceGlobalTempView("fact_invoices")
output = []
with patch.object(DataFrameWriter, "saveAsTable", lambda w, name: output.extend(w._df.collect())):
    exec(find_cell(kpis, 'save_kpi("kpi_receivables_aging"'))
assert len(output) == 1
row = output[0]
assert (row.snapshot_date, row.aging_bucket, row.outstanding_amount) == (REPORT_DATE, "1-30 days", 6000)
print("Fixed-date aging passed")
spark.stop()
