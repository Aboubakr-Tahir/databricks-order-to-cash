
import argparse
import json
import logging
from pathlib import Path

import yaml
from databricks.sdk import WorkspaceClient
from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parents[2]

load_dotenv(ROOT_DIR / ".env")

with open(ROOT_DIR / "configs/ingestion.yaml") as file:
    CONFIG = yaml.safe_load(file)

LOCAL_PATH = ROOT_DIR / CONFIG["landing"]["local_path"]
VOLUME_PATH = CONFIG["landing"]["volume_path"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def upload_batch(batch_id, load_type="full"):

    batch_dir = LOCAL_PATH / load_type / batch_id
    manifest_path = batch_dir / "manifest.json"

    with open(manifest_path) as file:
        manifest = json.load(file)

    if manifest["status"] != "SUCCESS":
        raise RuntimeError("Cannot upload a failed batch")

    if manifest["batch_id"] != batch_id:
        raise RuntimeError("Batch ID mismatch")

    # Validate local files before uploading
    for table in manifest["tables"]:

        local_file = batch_dir / table["file_name"]

        if not local_file.is_file():
            raise FileNotFoundError(local_file)

        if local_file.stat().st_size != table["file_size_bytes"]:
            raise RuntimeError(f"File size mismatch: {local_file}")

    client = WorkspaceClient()

    remote_dir = f"{VOLUME_PATH}/{load_type}/{batch_id}"

    client.files.create_directory(remote_dir)

    existing_files = {
        item.name
        for item in client.files.list_directory_contents(
            remote_dir
        )
    }

    if "manifest.json" in existing_files:
        logger.info("Batch already published: %s", batch_id)
        return

    # Upload Parquet files
    for table in manifest["tables"]:

        local_file = batch_dir / table["file_name"]

        remote_file = f"{remote_dir}/{local_file.name}"

        client.files.upload_from(
            remote_file,
            str(local_file),
            overwrite=True,
        )

        logger.info("Uploaded %s", local_file.name)

    # Publish manifest last
    client.files.upload_from(
        f"{remote_dir}/manifest.json",
        str(manifest_path),
        overwrite=False,
    )

    logger.info("Manifest published")

    print("\nUPLOAD COMPLETE")
    print(f"Batch: {batch_id}")
    print(f"Tables: {len(manifest['tables'])}")
    print(f"Rows: {manifest['total_parquet_rows']:,}")
    print(f"Destination: {remote_dir}")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--batch-id", required=True)
    parser.add_argument(
        "--load-type",
        choices=["full", "incremental"],
        default="full",
    )

    args = parser.parse_args()

    upload_batch(args.batch_id, args.load_type)


if __name__ == "__main__":
    main()
