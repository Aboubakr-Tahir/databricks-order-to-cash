"""Reference replay for a single generation, in first-delivery order."""

import json
import re
from collections import Counter

from .events import FINANCIAL, KEYS


def prior_product_paths(records, audit, landing):
    """Use only completed product imports that predate this generation's snapshot."""
    start = min(r["source_ms"] for r in records if r["op"] == "r")
    paths = []
    for row in audit:
        if (row["source_table"] != "erp.products" or row["status"] != "SUCCESS"
                or row["processed_ms"] is None or row["processed_ms"] >= start):
            continue
        batch, mode = row["batch_id"], row["load_type"].lower()
        if mode not in ("full", "incremental") or not re.fullmatch(r"\d{8}T\d{6}Z_[0-9a-f]{8}", batch):
            raise ValueError("Unexpected product batch in ingestion audit")
        paths.append(f"{landing}/{mode}/{batch}/erp_products.parquet")
    return paths


def validate_baseline(records):
    keys = {table: set() for table in KEYS if table != "audit.business_changes"}
    sealed = None
    complete = False
    for row in records:
        if row["op"] != "r":
            continue
        event = json.loads(row["payload"])
        complete |= event["source"].get("snapshot") == "last"
        if row["source_table"] in keys:
            keys[row["source_table"]].add(row["record_id"])
        elif event["after"].get("action") == "BASELINE":
            counts = event["after"]["baseline_counts"]
            sealed = json.loads(counts) if isinstance(counts, str) else counts
    if not complete or sealed != {name: len(ids) for name, ids in keys.items()}:
        raise ValueError("Incomplete snapshot or counts differ from the sealed baseline")


def validate_correction(prior, generation, cutoff, failed):
    if not failed or prior["generation"] != generation or prior["cutoff"] >= cutoff:
        raise ValueError("A correction requires an earlier failed cutoff in this generation")


def require_clean(results):
    rejected = [row["source_table"] for row in results if row["rejected_count"]]
    if rejected:
        raise ValueError(f"Quarantine blocks CDC reporting for {rejected}")


def check_transaction(rows):
    changes, audits = Counter(), Counter()
    for row in rows:
        table = row["source_table"]
        if table in FINANCIAL:
            action = {"c":"INSERT", "u":"UPDATE", "d":"DELETE"}[row["op"]]
            changes[table, row["record_id"], action] += 1
        if table == "audit.business_changes":
            if row["op"] != "c":
                raise ValueError("Unexpected audit mutation")
            a = json.loads(row["payload"])["after"]
            if int(a["source_tx"]) % (2**32) != int(row["transaction_id"].split(":")[0]):
                raise ValueError("Wrong audit transaction")
            audits[a["source_table"], a["record_id"], a["action"]] += 1
    if changes != audits:
        raise ValueError("Missing or unmatched audit entry")


def replay(records):
    state = {table: {} for table in KEYS}
    seen, pending = {}, []
    tx = generation = None
    streaming = False
    for row in records:
        generation = generation or row["generation"]
        if row["generation"] != generation:
            raise ValueError("Mixed generations")
        key = row["event_id"]
        if key in seen:
            if seen[key] != row["payload_hash"]:
                raise ValueError("Conflicting event payload")
            continue
        seen[key] = row["payload_hash"]
        op = row["op"]
        if op == "r":
            if streaming:
                raise ValueError("Unexpected snapshot after streaming")
            pending = [row]
        elif op == "BEGIN":
            if tx:
                raise ValueError("Missing transaction end")
            streaming = True
            tx = row["transaction_id"].split(":")[0]
            continue
        elif tx is None or tx != row["transaction_id"].split(":")[0]:
            raise ValueError("Unexpected transaction ID")
        elif op == "END":
            if len(pending) != json.loads(row["payload"])["event_count"]:
                raise ValueError("Incomplete transaction")
            check_transaction(pending)
            tx = None
        else:
            if row["ordinal"] != len(pending) + 1:
                raise ValueError("Out of order change")
            pending.append(row)
            continue
        for event in pending:
            table = state[event["source_table"]]
            if event["op"] == "d":
                table.pop(event["record_id"], None)
            else:
                table[event["record_id"]] = json.loads(event["payload"])["after"]
        pending = []
    if tx:
        raise ValueError("Incomplete transaction")
    return state
