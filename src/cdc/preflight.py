"""Refuse to treat a partial CDC installation as a fresh baseline."""
import os
from pathlib import Path

from src.data_generator.database import get_connection
from .events import KEYS


def check_storage(root: Path, generation: str, offsets: Path, has_slot: bool):
    fresh = not root.exists() or not any(root.iterdir())
    if fresh and not offsets.exists() and not has_slot:
        return
    marker = root / ".generation"
    counter = root / ".sequence"
    if not (marker.is_file() and marker.read_text() == generation
            and counter.is_file() and counter.read_text().isdigit()
            and int(counter.read_text()) > 0 and offsets.is_file()
            and offsets.stat().st_size > 0 and has_slot):
        raise RuntimeError(
            "Incomplete or mismatched CDC state. Preserve the buffer and offsets, "
            "check source WAL continuity and reconcile before establishing a new baseline."
        )


def preflight():
    with get_connection() as conn:
        tables = conn.execute("""
            SELECT schemaname || '.' || tablename FROM pg_publication_tables
            WHERE pubname = 'otc_cdc'
        """).fetchall()
        if {row[0] for row in tables} != set(KEYS):
            raise RuntimeError("Source publication differs from the expected 14 tables")
        slot = conn.execute("""
            SELECT plugin, database = current_database(), wal_status
            FROM pg_replication_slots WHERE slot_name='otc_cdc'
        """).fetchone()
        if slot and (slot[0] != "pgoutput" or not slot[1] or slot[2] not in ("reserved", "extended")):
            raise RuntimeError("Unexpected or unavailable source replication slot")
        check_storage(Path(os.environ["CDC_ROOT"]), os.environ["CDC_GENERATION"],
                      Path(os.environ["CDC_OFFSETS"]), slot is not None)


if __name__ == "__main__":
    preflight()
    print("CDC preflight passed")
