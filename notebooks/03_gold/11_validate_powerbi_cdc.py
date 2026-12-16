# Databricks notebook source
"""Read-only checks against the physical columns and relationships used by Power BI."""
import re
from pathlib import Path

dbutils.widgets.text("batch_id", "cdc_trial01_1216")
run = dbutils.widgets.get("batch_id")
if not re.fullmatch("cdc_[a-z0-9_]{1,40}", run):
    raise ValueError("Expected a CDC run name")
schema = f"order_to_cash.gold_{run}"
root = Path.cwd()
if root.name == "03_gold":
    root = root.parents[1]
else:
    root = root / "otc-cdc"
model = root / "dashboards/powerbi/order_to_cash_dax.SemanticModel/definition"
types = {
    "string": {"string"}, "dateTime": {"date", "timestamp", "timestamp_ntz"},
    "boolean": {"boolean"}, "int64": {"tinyint", "smallint", "int", "bigint"},
    "double": {"double", "float", "decimal", "bigint", "int"},
}
issues = []
columns = 0
tables = 0
for path in sorted((model / "tables").glob("*.tmdl")):
    if path.stem == "_measures":
        continue
    tables += 1
    physical = dict(spark.table(f"{schema}.{path.stem}").dtypes)
    for line in path.read_text().splitlines():
        if line.strip().startswith("dataType:"):
            expected = line.split(":")[1].strip()
        if line.strip().startswith("sourceColumn:"):
            col = line.split(":")[1].strip()
            columns += 1
            actual = physical.get(col, "missing").split("(")[0]
            if actual not in types[expected]:
                issues.append((path.stem, col, expected, actual))

relationships = re.findall(r"fromColumn: (\w+)\.(\w+)\s+toColumn: (\w+)\.(\w+)",
                           (model / "relationships.tmdl").read_text())
print("Tables, columns, relationships:", tables, columns, len(relationships))
if (tables, columns, len(relationships)) != (16, 235, 18):
    raise ValueError("Review changed Power BI contract")
for dim, key in sorted({(d, k) for _, _, d, k in relationships}):
    count = spark.sql(f"SELECT count(*) - count(DISTINCT {key}) FROM {schema}.{dim}").first()[0]
    if count:
        issues.append((dim, key, "duplicate or null keys", count))
for fact, fk, dim, pk in relationships:
    count = spark.sql(f"""SELECT count(*) FROM {schema}.{fact} f
        LEFT ANTI JOIN {schema}.{dim} d ON f.{fk} = d.{pk}
        WHERE f.{fk} IS NOT NULL""").first()[0]
    if count:
        issues.append((fact, fk, "unmatched keys", count))
if issues:
    raise ValueError(issues)
print("Power BI source and relationship checks passed for", schema)
