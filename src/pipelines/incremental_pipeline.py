import fcntl
import io
import json
import logging
import os
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.jobs import RunResultState
from dotenv import load_dotenv

from src.ingestion.checkpoint import (
    CHECKPOINT_PATH,
    advance_checkpoint,
    load_checkpoint,
)
from src.ingestion.extract import LANDING_DIR
from src.ingestion.incremental import main as extract_incremental
from src.ingestion.upload import CONFIG, upload_batch


ROOT_DIR = Path(__file__).resolve().parents[2]
load_dotenv(ROOT_DIR / ".env")

VOLUME_PATH = CONFIG["landing"]["volume_path"]
LOCK_PATH = CHECKPOINT_PATH.parent / "pipeline.lock"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)


def read_manifest(batch_id):
    manifest_path = LANDING_DIR / "incremental" / batch_id / "manifest.json"
    with open(manifest_path) as file:
        manifest = json.load(file)

    if manifest["batch_id"] != batch_id:
        raise RuntimeError("Batch ID mismatch")
    return manifest


def find_pending_batch(checkpoint):
    incremental_dir = LANDING_DIR / "incremental"
    if not incremental_dir.exists():
        return None

    pending = []
    for manifest_path in incremental_dir.glob("*/manifest.json"):
        manifest = read_manifest(manifest_path.parent.name)

        if (
            manifest.get("status") == "SUCCESS"
            and manifest.get("load_type") == "INCREMENTAL"
            and manifest.get("previous_batch_id") == checkpoint["last_batch_id"]
            and manifest.get("tables")
        ):
            if manifest.get("batch_id") != manifest_path.parent.name:
                raise RuntimeError(f"Batch ID mismatch: {manifest_path.parent}")
            pending.append(manifest)

    if len(pending) > 1:
        batch_ids = ", ".join(manifest["batch_id"] for manifest in pending)
        raise RuntimeError(f"Multiple pending batches use this checkpoint: {batch_ids}")

    return pending[0] if pending else None


def read_success_receipt(client, batch_id):
    remote_dir = f"{VOLUME_PATH}/incremental/{batch_id}"
    files = client.files.list_directory_contents(remote_dir)
    if not any(item.name == "_PIPELINE_SUCCESS.json" for item in files):
        return None

    response = client.files.download(f"{remote_dir}/_PIPELINE_SUCCESS.json")
    return json.loads(response.contents.read())


def run_job(client, batch_id):
    job_id = os.getenv("DATABRICKS_JOB_ID")
    if not job_id:
        raise RuntimeError("DATABRICKS_JOB_ID is required to run the incremental job")

    run = client.jobs.run_now_and_wait(
        job_id=int(job_id),
        job_parameters={"batch_id": batch_id},
    )
    if not run.state or run.state.result_state != RunResultState.SUCCESS:
        state = run.state.result_state if run.state else "unknown"
        raise RuntimeError(f"Databricks job failed: {state}")

    # A successful Bronze task alone must never release the checkpoint.
    completed = set()
    for task in run.tasks or []:
        if task.notebook_task and task.state and task.state.result_state == RunResultState.SUCCESS:
            name = Path(task.notebook_task.notebook_path).stem
            completed.add(name.split("_")[0])
    if not {"02", "03", "04", "05", "06", "07", "08"} <= completed:
        raise RuntimeError("Expected successful notebook tasks 02 through 08")
    receipt = {"batch_id": batch_id, "status": "SUCCESS", "run_id": run.run_id}
    client.files.upload(
        f"{VOLUME_PATH}/incremental/{batch_id}/_PIPELINE_SUCCESS.json",
        io.BytesIO(json.dumps(receipt).encode()),
        overwrite=True,
    )


def process_batch(manifest):
    batch_id = manifest["batch_id"]
    if manifest["status"] != "SUCCESS":
        raise RuntimeError("Cannot process a failed extraction batch")
    if not manifest["tables"]:
        print("No source changes. Pipeline completed.")
        return

    upload_batch(batch_id, "incremental")
    client = WorkspaceClient()
    receipt = read_success_receipt(client, batch_id)

    if receipt is None:
        run_job(client, batch_id)
        receipt = read_success_receipt(client, batch_id)

    if (
        receipt is None
        or receipt.get("batch_id") != batch_id
        or receipt.get("status") != "SUCCESS"
        or not receipt.get("run_id")
    ):
        raise RuntimeError(f"Missing or invalid pipeline success receipt for {batch_id}")

    advance_checkpoint(manifest)
    print(f"Pipeline completed successfully for batch {batch_id}")


def main():
    LOCK_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(LOCK_PATH, "w") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise RuntimeError("Another incremental pipeline run is active") from error

        checkpoint = load_checkpoint()
        manifest = find_pending_batch(checkpoint)
        if manifest is None:
            manifest = extract_incremental()
        process_batch(manifest)


if __name__ == "__main__":
    main()
