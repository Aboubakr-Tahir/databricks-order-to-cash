import json
from pathlib import Path


def test_pipeline_notebooks_compile():
    for path in Path("notebooks").rglob("*.ipynb"):
        for cell in json.loads(path.read_text(encoding="utf8"))["cells"]:
            source = "".join(cell["source"])
            if cell["cell_type"] == "code" and not source.lstrip().startswith("%"):
                compile(source, str(path), "exec")


def test_cdc_notebooks_are_importable():
    for path in ["01_bronze/09_cdc_events", "02_silver/10_cdc_state"]:
        assert json.loads(Path("notebooks", path+".ipynb").read_text())["cells"]
