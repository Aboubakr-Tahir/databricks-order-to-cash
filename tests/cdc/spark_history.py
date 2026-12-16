"""Exercise the Gold SCD2 Spark transformations without a Databricks workspace."""
import ast
import json
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.readwriter import DataFrameWriter

spark = (SparkSession.builder.master("local[2]").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.session.timeZone","UTC").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
GOLD = "default"
CDC = True
notebook = Path(__file__).parents[2] / "notebooks/03_gold/06_dimensions.ipynb"
for cell in json.loads(notebook.read_text())["cells"]:
    source = "".join(cell["source"])
    if "def build_scd2(" in source:
        for node in ast.parse(source).body:
            if isinstance(node, ast.FunctionDef):
                exec(compile(ast.Module([node], type_ignores=[]), str(notebook), "exec"))

# The null SKU is a delete marker. Re-inserting identical attributes must reopen history.
rows = [("a","item","2026-01-01"),("a",None,"2026-01-02"),("a","item","2026-01-03"),
        ("b","item","2026-01-01"), ("b",None,"2026-01-02")]
data = spark.createDataFrame(rows, "product_id string, sku string, updated_at string")
result = []


def capture(writer, target):
    result.extend(writer._df.orderBy("product_id","valid_from").collect())


with patch.object(DataFrameWriter, "saveAsTable", capture):
    build_scd2(data,"dim_product","product_id",["sku"],"updated_at")
assert [(r.product_id,r.valid_from.day,r.valid_to.day,r.is_current) for r in result] == [
    ("a",1,2,False),("a",3,31,True),("b",1,2,False)], result
print("Spark SCD2 delete and reinsertion passed")
spark.stop()
