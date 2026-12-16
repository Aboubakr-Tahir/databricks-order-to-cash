"""Publish closed batches in sequence. Never remove data on an upload alone."""
import argparse
import hashlib
import io
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .events import CONFIG
from .receiver import verified


def batches(root):
    counter = root / ".sequence"
    limit = int(counter.read_text()) if counter.exists() else 0
    items = [(json.loads(m.read_bytes())["sequence"], m.parent)
             for m in root.glob("*/manifest.json") if not m.parent.name.startswith(".")]
    return [path for seq, path in sorted(items) if seq <= limit]


def deliver(folder, files, volume):
    manifest = verified(folder)
    base = f"{volume}/cdc/{folder.name}"
    files.create_directory(base)
    names = {f.name for f in files.list_directory_contents(base)}
    remote = base + "/events.parquet"
    marker = base + "/manifest.json"
    if "manifest.json" in names:
        if json.load(files.download(marker).contents) != manifest:
            raise ValueError("Remote manifest conflict")
    else:
        with (folder / "events.parquet").open("rb") as stream:
            files.upload(remote, stream, overwrite=True)
    with files.download(remote).contents as stream:
        sha = hashlib.sha256()
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(chunk)
        if sha.hexdigest() != manifest["sha256"]:
            raise ValueError("Remote digest mismatch")
    if "manifest.json" not in names:
        files.upload(marker, io.BytesIO((folder / "manifest.json").read_bytes()), overwrite=False)
    if "_SUCCESS.json" not in names:
        return False
    receipt = json.load(files.download(base + "/_SUCCESS.json").contents)
    totals = [receipt.get(k) for k in ("inserted", "duplicates")]
    if (any(receipt.get(k) != value for k, value in manifest.items())
            or any(type(n) is not int or n < 0 for n in totals)
            or sum(totals) != manifest["count"]):
        raise ValueError("Bronze receipt mismatch")
    return True


def run(root, client, job_id=None, cleanup=False):
    volume = CONFIG["landing"]["volume_path"]
    for folder in batches(root):
        confirmed = folder / ".confirmed"
        now = datetime.now(timezone.utc)
        if confirmed.exists():
            if not cleanup or now - datetime.fromisoformat(confirmed.read_text()) < timedelta(hours=24):
                continue
            if not deliver(folder, client.files, volume):
                raise ValueError("Receipt disappeared")
            # Only discard already-reconciled local files. Remote retention is independent.
            for name in ("manifest.json", "events.parquet", ".confirmed"):
                (folder / name).unlink()
            folder.rmdir()
            continue
        if not deliver(folder, client.files, volume):
            if not job_id:
                print("Waiting for Bronze receipt", folder.name)
                return
            client.jobs.run_now_and_wait(job_id=int(job_id), job_parameters={"batch_id":folder.name})
            if not deliver(folder, client.files, volume):
                raise RuntimeError("Missing Bronze receipt")
        temp = folder / ".confirmed.tmp"
        temp.write_text(datetime.now(timezone.utc).isoformat())
        temp.replace(confirmed)
        print("Confirmed", folder.name)


if __name__ == "__main__":
    from databricks.sdk import WorkspaceClient
    from dotenv import load_dotenv

    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--cleanup", action="store_true")
    args = parser.parse_args()
    run(Path(os.environ["CDC_ROOT"]), WorkspaceClient(), os.getenv("CDC_JOB_ID"), args.cleanup)
