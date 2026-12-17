from pathlib import Path
from zipfile import ZipFile
import shutil

import pytest

from scripts.powerbi_cdc import export


def test_export_keeps_batch_project_and_changes_only_schema(tmp_path, monkeypatch):
    root = Path("dashboards/powerbi")
    shutil.copytree(root, tmp_path / root)
    monkeypatch.chdir(tmp_path)
    expressions = next(root.rglob("expressions.tmdl"))
    before = expressions.read_bytes()
    with ZipFile(export("cdc_demo")) as archive:
        assert archive.testzip() is None
        assert archive.read(expressions.relative_to(root).as_posix()) == before.replace(
            b'expression GoldSchema = "gold"', b'expression GoldSchema = "gold_cdc_demo"'
        )
        assert sum(name.endswith("/page.json") for name in archive.namelist()) == 5
    assert expressions.read_bytes() == before
    with pytest.raises(ValueError):
        export("../invalid")
