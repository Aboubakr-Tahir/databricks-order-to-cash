import argparse
import json
from datetime import datetime
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[2]
CHECKPOINT_PATH = ROOT_DIR / "data/checkpoints/watermarks.json"


def load_checkpoint():
    with open(CHECKPOINT_PATH) as file:
        return json.load(file)


def save_checkpoint(checkpoint):
    CHECKPOINT_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = CHECKPOINT_PATH.with_suffix(".tmp")

    with open(temporary_path, "w") as file:
        json.dump(checkpoint, file, indent=2)

    temporary_path.replace(CHECKPOINT_PATH)


def initialize_checkpoint(manifest_path):
    if CHECKPOINT_PATH.exists():
        raise RuntimeError("Checkpoint already exists")

    with open(manifest_path) as file:
        manifest = json.load(file)

    if manifest["status"] != "SUCCESS" or manifest.get("load_type") != "FULL":
        raise RuntimeError("Invalid full-load manifest")

    save_checkpoint(
        {
            "last_batch_id": manifest["batch_id"],
            "watermarks": {
                table["source_table"]: table["max_watermark"]
                for table in manifest["tables"]
            },
        }
    )
    print("Checkpoint initialized successfully")


def advance_checkpoint(manifest):
    if manifest["status"] != "SUCCESS":
        raise RuntimeError("Invalid manifest")

    checkpoint = load_checkpoint()
    if checkpoint["last_batch_id"] == manifest["batch_id"]:
        return

    if checkpoint["last_batch_id"] != manifest["previous_batch_id"]:
        raise RuntimeError("Checkpoint batch mismatch")

    watermarks = checkpoint["watermarks"]
    for table in manifest["tables"]:
        source = table["source_table"]
        previous = watermarks.get(source)
        current = table["max_watermark"]

        if previous != table["previous_watermark"]:
            raise RuntimeError(f"Watermark mismatch: {source}")

        if previous and current:
            if datetime.fromisoformat(current) < datetime.fromisoformat(previous):
                raise RuntimeError(f"Watermark regression: {source}")

        watermarks[source] = current

    checkpoint["last_batch_id"] = manifest["batch_id"]
    save_checkpoint(checkpoint)
    print("Checkpoint advanced successfully")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--initialize", type=Path, required=True)
    args = parser.parse_args()
    initialize_checkpoint(args.initialize)
