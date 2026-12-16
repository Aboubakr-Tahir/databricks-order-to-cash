"""Compare a complete local CDC generation against a quiescent PostgreSQL source."""
import os
from pathlib import Path

import pyarrow.parquet as pq
from psycopg import sql

from src.data_generator.database import get_connection
from .delivery import batches
from .events import KEYS
from .receiver import verified
from .replay import replay, validate_baseline


def records(root):
    for folder in batches(root):
        manifest = verified(folder)
        if manifest["generation"] != os.environ["CDC_GENERATION"]:
            raise ValueError("Unexpected generation")
        yield from pq.read_table(folder / "events.parquet").to_pylist()


def check(conn, root):
    validate_baseline(records(root))
    state = replay(records(root))
    slot = conn.execute("SELECT active FROM pg_replication_slots WHERE slot_name='otc_cdc'").fetchone()
    if not slot or not slot[0]:
        raise ValueError("Capture is inactive")
    for table, key in KEYS.items():
        query = sql.SQL("SELECT {} FROM {}").format(sql.Identifier(key), sql.Identifier(*table.split(".")))
        actual = {str(row[0]) for row in conn.execute(query)}
        if actual != set(state[table]):
            raise ValueError(f"{table} differs by {len(actual ^ set(state[table]))} keys")
        fields = {"sap.invoices": ["total_amount", "status"],
                  "sap.invoice_lines": ["line_amount"],
                  "sap.payments": ["amount", "status"],
                  "sap.payment_allocations": ["allocated_amount"]}.get(table, [])
        if fields:
            query = sql.SQL("SELECT {} FROM {}").format(
                sql.SQL(",").join(map(sql.Identifier, [key] + fields)), sql.Identifier(*table.split(".")))
            for pk, *values in conn.execute(query):
                if list(map(str, values)) != [str(state[table][pk][f]) for f in fields]:
                    raise ValueError(f"Financial state mismatch for {table} {pk}")
        print(f"{table}: {len(actual)} keys")
    return state


if __name__ == "__main__":
    with get_connection() as connection:
        connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        check(connection, Path(os.environ["CDC_ROOT"]))
