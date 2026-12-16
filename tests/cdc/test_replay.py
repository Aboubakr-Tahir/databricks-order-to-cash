import pytest
from src.cdc.events import normalize
from src.cdc.replay import replay


def transaction():
    begin = {"status": "BEGIN", "id": "7:5"}
    end = {"status": "END", "id": "7:9", "event_count": 2}
    def insert(table, value, n):
        return {"op":"c", "source":{"schema":table.split(".")[0], "table":table.split(".")[1],
                "lsn": 6, "txId":7}, "after":value, "transaction":{"id":"7:5", "total_order":n}}
    events = [begin, insert("sap.invoices", {"invoice_id":"A", "total_amount":"10000.00"},1),
              insert("audit.business_changes", {"audit_id":1, "source_table":"sap.invoices",
                "record_id":"A","action":"INSERT","source_tx":7},2), end]
    return [normalize(e,"g") for e in events]


def test_replay_keeps_one_invoice():
    data = transaction()
    state = replay(data + data)
    assert list(state["sap.invoices"]) == ["A"]


def test_late_allocation_correction_preserves_prior_cutoff():
    from decimal import Decimal

    def allocation(tx, amount, previous=None):
        change = "INSERT" if previous is None else "UPDATE"
        meta = {"id": f"{tx}:1", "total_order": 1}
        row = {"invoice_id": "A", "allocation_id": "P", "allocated_amount": amount,
               "allocation_date": "2026-01-06"}
        events = [
            {"status": "BEGIN", "id": meta["id"]},
            {"op": "c" if previous is None else "u", "transaction": meta,
             "source": {"schema": "sap", "table": "payment_allocations", "lsn": tx * 10},
             "before": None if previous is None else dict(row, allocated_amount=previous),
             "after": row},
            {"op": "c", "transaction": dict(meta, total_order=2),
             "source": {"schema": "audit", "table": "business_changes", "lsn": tx * 10 + 1},
             "after": {"audit_id": tx, "source_table": "sap.payment_allocations",
                       "record_id": "P", "action": change, "source_tx": tx}},
            {"status": "END", "id": f"{tx}:4", "event_count": 2},
        ]
        return [normalize(e, "g") for e in events]

    def balance(records):
        state = replay(records)
        return (Decimal(state["sap.invoices"]["A"]["total_amount"])
                - Decimal(state["sap.payment_allocations"]["P"]["allocated_amount"]))

    original = transaction() + allocation(8, "4000")
    invalid = original + allocation(9, "10001", "4000")
    corrected = invalid + allocation(10, "10000", "10001")
    assert balance(invalid) == -1
    assert balance(corrected + corrected) == 0
    assert balance(corrected[:len(original)]) == 6000


def test_gap_and_mismatch_stop_replay():
    records = transaction()
    with pytest.raises(ValueError):
        replay(records[:-1])
    with pytest.raises(ValueError):
        replay(records[:2]+records[3:])
    with pytest.raises(ValueError):
        replay(records + [dict(records[1], payload_hash="different")])


def test_audit_is_mandatory():
    records = transaction()
    with pytest.raises(ValueError, match="audit"):
        replay(records[:2]+[normalize({"status":"END","id":"7:9","event_count":1},"g")])


def test_sealed_baseline_and_reporting_gates():
    from src.cdc.replay import validate_baseline, validate_correction, require_clean
    from src.cdc.events import KEYS
    counts = {k:0 for k in KEYS if k != "audit.business_changes"}
    marker = normalize({"op":"r","source":{"schema":"audit","table":"business_changes","snapshot":"last"},
        "after":{"audit_id":1,"action":"BASELINE","baseline_counts":counts}}, "g")
    validate_baseline([marker])
    with pytest.raises(ValueError):
        validate_baseline([normalize({"op":"r","source":{"schema":"crm","table":"accounts"},
            "after":{"account_id":"unexpected"}}, "g"),marker])
    with pytest.raises(ValueError):
        require_clean([{"source_table":"sap_payment_allocations","rejected_count":1}])
    prior = dict(generation="g",cutoff=3)
    validate_correction(prior, "g", 4, True)
    for args in [("g",3,True), ("other",4,True), ("g",4,False)]:
        with pytest.raises(ValueError):
            validate_correction(prior,*args)


def test_additive_fields_and_repeated_delete():
    begin = normalize({"status":"BEGIN", "id":"33:1"}, "g")
    end = normalize({"status":"END", "id":"33:5", "event_count":2}, "g")
    source = {"schema":"crm", "table":"accounts", "lsn":2}
    row = {"account_id":"X", "new_attribute":"kept"}
    snapshot = normalize({"op":"r", "source":source, "after":row}, "g")
    assert replay([snapshot])["crm.accounts"]["X"] == row
    update = normalize({"op":"u", "source":source, "after":row,
                        "transaction":{"id":"33:1","total_order":1}}, "g")
    delete = normalize({"op":"d", "source":source, "before":row,
                        "transaction":{"id":"33:1","total_order":2}}, "g")
    records = [snapshot, begin, update, delete, end]
    assert replay(records + records)["crm.accounts"] == {}
