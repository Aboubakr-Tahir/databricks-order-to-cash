"""Single HTTP writer. The buffer and offset store must outlive container restarts."""

import hashlib
import json
import logging
import os
import shutil
import tempfile
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from .events import normalize


SCHEMA = pa.schema([
    ("generation", pa.string()), ("batch_id", pa.string()), ("sequence", pa.int64()),
    ("row_index", pa.int32()), ("received_at", pa.string()), ("event_id", pa.string()),
    ("op", pa.string()), ("source_table", pa.string()), ("record_id", pa.string()),
    ("transaction_id", pa.string()), ("ordinal", pa.int64()), ("lsn", pa.int64()),
    ("source_ms", pa.int64()), ("payload", pa.string()), ("payload_hash", pa.string()),
])


def sync(path):
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def checksum(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verified(folder):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    path = folder / "events.parquet"
    if (manifest["batch_id"] != folder.name or manifest["status"] != "SUCCESS"
            or checksum(path) != manifest["sha256"]
            or path.stat().st_size != manifest["bytes"]
            or pq.ParquetFile(path).metadata.num_rows != manifest["count"]):
        raise ValueError("Invalid CDC publication")
    return manifest


def finish(root):
    intent = root / ".publishing"
    if intent.exists():
        batch = intent.read_text()
        if len(batch) == 64 and (root / batch).is_dir():
            sequence = verified(root / batch)["sequence"]
            temp = root / ".next"
            temp.write_text(str(sequence))
            sync(temp)
            temp.replace(root / ".sequence")
            sync(root)
        intent.unlink()
        sync(root)


def publish(root: Path, generation: str, body: bytes) -> dict:
    events = json.loads(body)
    if not isinstance(events, list) or not events or not generation:
        raise ValueError("Expected a nonempty batch and generation")
    batch = hashlib.sha256(generation.encode() + b"\\0" + body).hexdigest()
    root.mkdir(parents=True, exist_ok=True)
    marker = root / ".generation"
    if not marker.exists():
        if (root / ".sequence").exists():
            raise ValueError("Missing generation marker")
        with marker.open("x") as stream:
            stream.write(generation)
        sync(marker)
        sync(root)
    if marker.read_text() != generation:
        raise ValueError("Use a new isolated volume for a new generation")
    final = root / batch
    finish(root)
    if final.exists():
        sync(root)
        return verified(final)
    rows = [normalize(e, generation) for e in events]
    if shutil.disk_usage(root).free < int(os.getenv("CDC_FREE_BYTES", 268435456)) + len(body):
        raise OSError("CDC volume below free-space threshold")
    counter = root / ".sequence"
    sequence = int(counter.read_text()) + 1 if counter.exists() else 1
    now = datetime.now(timezone.utc).isoformat()
    for index, row in enumerate(rows):
        row.update(batch_id=batch, sequence=sequence, row_index=index, received_at=now)
    # A durable intent lets the next request repair a counter interrupted at rename.
    with tempfile.TemporaryDirectory(dir=root, prefix=".writing-") as temp:
        stage = Path(temp) / "batch"
        stage.mkdir()
        path = stage / "events.parquet"
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), path, compression="snappy")
        sync(path)
        if pq.ParquetFile(path).metadata.num_rows != len(rows):
            raise ValueError("Parquet count mismatch")
        manifest = dict(version=1, batch_id=batch, generation=generation, sequence=sequence,
                        status="SUCCESS", count=len(rows), file_name=path.name, received_at=now,
                        sha256=checksum(path), bytes=path.stat().st_size)
        marker = stage / "manifest.json"
        marker.write_text(json.dumps(manifest, sort_keys=True))
        sync(marker)
        sync(stage)
        intent = root / ".publishing"
        intent.write_text(batch)
        sync(intent)
        sync(root)
        stage.rename(final)
        sync(root)
        finish(root)
    return manifest


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        if self.path != "/events":
            return self.send_error(404)
        try:
            size = int(self.headers.get("Content-Length", 0))
            if not 0 < size <= 64 * 1024 * 1024:
                return self.send_error(413)
            self.connection.settimeout(30)
            body = self.rfile.read(size)
            if len(body) != size:
                return self.send_error(400)
            publish(Path(os.environ["CDC_ROOT"]), os.environ["CDC_GENERATION"], body)
        except (ValueError, KeyError, TypeError, AttributeError):
            logging.exception("Rejected CDC request")
            return self.send_error(400)
        except OSError:
            logging.exception("Could not persist CDC request")
            return self.send_error(503)
        self.send_response(200)
        self.end_headers()


if __name__ == "__main__":
    if os.getenv("CDC_OFFSETS"):
        from .preflight import preflight
        preflight()
    HTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
