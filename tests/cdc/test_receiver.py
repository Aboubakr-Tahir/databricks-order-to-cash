import json

import pyarrow.parquet as pq
import pytest

from src.cdc.receiver import publish


def change(op="u", order=1):
    row = {"invoice_id": "i", "total_amount": "10000.00"}
    return {"op": op, "source": {"schema": "sap", "table": "invoices", "lsn": 41,
            "name": "otc", "txId": 8, "ts_ms": 1000},
            "transaction": None if op == "r" else {"id": "8:41", "total_order": order},
            "before": row if op in ("u", "d") else None, "after": None if op == "d" else row}


def send(root, *events):
    return publish(root, "baseline1", json.dumps(events).encode())


def rows(root, manifest):
    return pq.read_table(root / manifest["batch_id"] / "events.parquet").to_pylist()


def test_identity_survives_regrouping(tmp_path):
    first = send(tmp_path, change("r"), change(), change(order=2), change("d", 3))
    items = rows(tmp_path, first)
    assert len({r["event_id"] for r in items}) == 4
    assert items[-1]["record_id"] == "i"
    assert json.loads(items[0]["payload"])["after"]["total_amount"] == "10000.00"
    assert items[1]["event_id"] == rows(tmp_path, send(tmp_path, change()))[0]["event_id"]


def test_retry_and_corruption(tmp_path):
    batch = send(tmp_path, change())
    assert batch == send(tmp_path, change())
    (tmp_path / batch["batch_id"] / "events.parquet").write_bytes(b"bad")
    with pytest.raises(ValueError):
        send(tmp_path, change())


def test_failed_publish_is_invisible(tmp_path, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("disk full")
    with monkeypatch.context() as patch:
        patch.setattr(pq, "write_table", fail)
        with pytest.raises(OSError):
            send(tmp_path, change())
    assert not list(tmp_path.glob("*/manifest.json"))
    assert send(tmp_path, change())["sequence"] == 1


def test_bad_data_not_acknowledged(tmp_path):
    for bad in [{}, dict(change(), after=None), dict(change(), transaction=None)]:
        with pytest.raises(ValueError):
            send(tmp_path, bad)
    assert not list(tmp_path.glob("*/manifest.json"))


def test_sequence_survives_cleanup(tmp_path):
    first = send(tmp_path, change("r"))
    folder = tmp_path / first["batch_id"]
    for name in ["manifest.json", "events.parquet"]:
        (folder / name).unlink()
    folder.rmdir()
    assert send(tmp_path, change())["sequence"] == 2


def test_boundaries(tmp_path):
    batch = send(tmp_path, {"status":"BEGIN","id":"8:40"}, change(),
                 {"status":"END","id":"8:42","event_count":1})
    assert [r["op"] for r in rows(tmp_path, batch)] == ["BEGIN","u","END"]


def test_generation_must_not_change_in_place(tmp_path):
    send(tmp_path, change("r"))
    with pytest.raises(ValueError):
        publish(tmp_path, "another", json.dumps([change("r")]).encode())


def test_crash_after_rename(tmp_path, monkeypatch):
    from src.cdc import receiver
    from src.cdc.delivery import batches

    def crash(root):
        if (root / ".publishing").exists():
            raise OSError("crash after rename")

    with monkeypatch.context() as patch:
        patch.setattr(receiver, "finish", crash)
        with pytest.raises(OSError):
            send(tmp_path, change("r"))
    assert batches(tmp_path) == []
    assert send(tmp_path, change())["sequence"] == 2
    assert len(batches(tmp_path)) == 2
