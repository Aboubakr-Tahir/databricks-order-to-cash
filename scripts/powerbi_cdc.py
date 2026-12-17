"""Produce a local Power BI project archive for one validated CDC run."""
import argparse
import re
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile


def export(batch_id):
    if not re.fullmatch(r"cdc_[a-z0-9_]{1,40}", batch_id):
        raise ValueError("Expected a CDC run name")
    root = Path("dashboards/powerbi")
    output = Path("data") / f"powerbi_{batch_id}.zip"
    output.parent.mkdir(exist_ok=True)
    original = b'expression GoldSchema = "gold"'
    target = f'expression GoldSchema = "gold_{batch_id}"'.encode()
    files = {}
    for path in root.rglob("*"):
        if not path.is_file() or ".pbi" in path.parts or path.name == ".platform":
            continue
        name = path.relative_to(root).as_posix()
        if path.suffix not in {".json", ".tmdl", ".pbip", ".pbir", ".pbism"}:
            continue
        content = path.read_bytes()
        if path.name == "expressions.tmdl":
            content = content.replace(original, target)
        files[name] = content
    if sum(data.count(target) for data in files.values()) != 1:
        raise ValueError("Missing GoldSchema parameter")
    if sum(data.count(b'Name = GoldSchema, Kind = "Schema"') for data in files.values()) != 16:
        raise ValueError("Expected 16 Gold table connections")
    with ZipFile(output, "w", ZIP_DEFLATED) as archive:
        for name, data in files.items():
            archive.writestr(name, data)
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("batch_id")
    print(export(parser.parse_args().batch_id))
