"""One scheduled pass. Publish closed batches, then report a complete transaction."""
import hashlib
import json
import os
import time
import logging
from pathlib import Path

import pyarrow.parquet as pq
from databricks.sdk import WorkspaceClient

from .delivery import batches, run
from .receiver import verified


def complete(folder):
    events = pq.read_table(folder / "events.parquet", columns=["op", "payload"])
    op = events["op"][-1].as_py()
    if op == "r":
        return json.loads(events["payload"][-1].as_py())["source"]["snapshot"] == "last"
    return op == "END"


def tick(root, client, generation, ingestion, reporting):
    if ingestion == reporting:
        raise ValueError("Use separate CDC ingestion and reporting jobs")
    if not (root / ".sequence").exists():
        print("Waiting for the initial snapshot")
        return
    if (root / ".generation").read_text() != generation:
        raise ValueError("Generation mismatch")
    run(root, client, ingestion)
    folders = batches(root)
    if not folders or not all((p / ".confirmed").exists() for p in folders):
        print("Waiting for confirmed batches")
        return
    latest = folders[-1]
    marker = root / ".reported"
    cutoff = json.loads((latest / "manifest.json").read_text())["sequence"]
    if marker.exists() and int(marker.read_text()) >= cutoff:
        print("Already reported through sequence", cutoff)
        return
    manifest = verified(latest)
    if not complete(latest):
        print("Waiting for the end of a transaction or snapshot")
        return

    # A retry after a lost response must refer to the same Databricks run.
    token = hashlib.sha256(f"{generation}:{cutoff}".encode()).hexdigest()
    params = {
        "batch_id": f"cdc_auto_{token[:16]}",
        "generation": generation,
        "cutoff": str(cutoff),
        "report_date": manifest["received_at"][:10],
    }
    print("Reporting", params["batch_id"], "through sequence", cutoff)
    result = client.jobs.run_now_and_wait(
        job_id=int(reporting), job_parameters=params, idempotency_token=token
    )
    if result.state.result_state.value != "SUCCESS":
        raise RuntimeError(f"Reporting failed: {result.run_page_url}")
    temp = marker.with_suffix(".tmp")
    temp.write_text(str(cutoff))
    temp.replace(marker)
    print("Published", params["batch_id"], result.run_page_url)


if __name__ == "__main__":
    client = WorkspaceClient()
    while True:
        try:
            tick(Path(os.environ["CDC_ROOT"]), client, os.environ["CDC_GENERATION"],
                 os.environ["CDC_JOB_ID"], os.environ["CDC_REPORT_JOB_ID"])
        except Exception:
            logging.exception("CDC cycle failed. Check the job before retrying.")
        time.sleep(900)
