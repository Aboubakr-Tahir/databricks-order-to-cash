"""Normalize Debezium JSON values, independent of batch boundaries."""

import hashlib
import json
from pathlib import Path

import yaml


CONFIG = yaml.safe_load((Path(__file__).parents[2] / "configs/ingestion.yaml").read_text())
KEYS = {f"{t['schema']}.{t['table']}": t["primary_key"] for t in CONFIG["tables"]}
KEYS["audit.business_changes"] = "audit_id"
FINANCIAL = {"sap.invoices", "sap.invoice_lines", "sap.payments", "sap.payment_allocations"}


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def normalize(event, generation):
    if not isinstance(event, dict):
        raise ValueError("Expected a JSON object")
    op = event.get("op") or event.get("status")
    source = event.get("source") or {}
    table = key = tx = ordinal = None
    if op in ("BEGIN", "END"):
        tx = event.get("id")
        if not tx or (op == "END" and not isinstance(event.get("event_count"), int)):
            raise ValueError("Missing transaction boundary fields")
        identity = [generation, op, tx]
    elif op in ("r", "c", "u", "d"):
        table = f"{source.get('schema')}.{source.get('table')}"
        row = event.get("before" if op == "d" else "after") or {}
        if table not in KEYS or row.get(KEYS[table]) is None:
            raise ValueError("Unknown table or missing record key")
        key = str(row[KEYS[table]])
        if op == "r":
            identity = [generation, "snapshot", table, key]
        else:
            meta = event.get("transaction") or {}
            tx, ordinal = meta.get("id"), meta.get("total_order")
            if not tx or not ordinal or source.get("lsn") is None:
                raise ValueError("Missing transaction metadata")
            identity = [generation, source.get("name"), tx, ordinal, source["lsn"]]
    else:
        raise ValueError("Unexpected operation")
    return {
        "generation": generation, "event_id": digest(identity), "op": op,
        "source_table": table, "record_id": key, "transaction_id": tx,
        "ordinal": int(ordinal) if ordinal else None, "lsn": source.get("lsn"),
        "source_ms": source.get("ts_ms", event.get("ts_ms")),
        "payload": json.dumps(event, separators=(",", ":"), ensure_ascii=False),
        "payload_hash": digest([op, table, key, event.get("before"), event.get("after"),
                                event.get("event_count")]),
    }
