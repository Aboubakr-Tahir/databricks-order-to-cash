"""Run without credentials, PostgreSQL or a live Spark session."""
import io
import json
from pathlib import Path
from types import SimpleNamespace as Obj
from unittest.mock import Mock

import pytest
from databricks.sdk.service.jobs import RunResultState
from scripts import create_jobs
from src.pipelines import incremental_pipeline as pipeline


def result(status=RunResultState.SUCCESS, last=8):
    state = Obj(result_state=status)
    tasks = [Obj(notebook_task=Obj(notebook_path=f"/test/{n:02}_task"), state=state)
             for n in range(2, last + 1)]
    return Obj(state=state, tasks=tasks, run_id=42)


def test_retry_after_bronze_and_resume_after_gold(monkeypatch):
    monkeypatch.setenv("DATABRICKS_JOB_ID", "10")
    client = Mock()
    monkeypatch.setattr(pipeline, "WorkspaceClient", lambda: client)
    monkeypatch.setattr(pipeline, "upload_batch", Mock())
    checkpoint = Mock()
    monkeypatch.setattr(pipeline, "advance_checkpoint", checkpoint)
    manifest = {"batch_id": "demo", "status": "SUCCESS", "tables": [{}]}
    files = {"_SUCCESS.json": b'{"batch_id":"demo","status":"SUCCESS"}'}
    client.files.list_directory_contents.side_effect = lambda path: [Obj(name=k) for k in files]
    client.files.upload.side_effect = lambda path, data, overwrite: files.update({Path(path).name: data.read()})
    client.files.download.side_effect = lambda path: Obj(contents=io.BytesIO(files[Path(path).name]))
    run = client.jobs.run_now_and_wait
    run.side_effect = [result(RunResultState.FAILED), result(last=2), result()]
    for _ in range(2):
        with pytest.raises(RuntimeError):
            pipeline.process_batch(manifest)
        checkpoint.assert_not_called()
        client.files.upload.assert_not_called()
    checkpoint.side_effect = [OSError("checkpoint interrupted"), None]
    with pytest.raises(OSError):
        pipeline.process_batch(manifest)
    pipeline.process_batch(manifest)
    assert run.call_count == 3
    assert "_PIPELINE_SUCCESS.json" in files
    checkpoint.assert_called_with(manifest)


def test_provision_without_an_existing_job():
    client = Mock()
    client.jobs.list.return_value = []
    create_jobs.provision(client, "/Shared/example", "test")
    created = [call.kwargs for call in client.jobs.create.call_args_list]
    cdc = Path("scripts/powerbi_cdc.py").exists()
    assert [len(j["tasks"]) for j in created] == ([7, 1, 8] if cdc else [7])
    for job in created:
        previous = None
        for task in job["tasks"]:
            path = task.notebook_task.notebook_path.removeprefix("/Shared/example/")
            assert any(Path(path + ext).exists() for ext in [".ipynb", ".py"])
            assert [d.task_key for d in task.depends_on] == ([previous] if previous else [])
            previous = task.task_key
    client.jobs.list.side_effect = [[Obj(job_id=i)] for i in range(len(created))]
    client.jobs.get.side_effect = lambda i: Obj(settings=Obj(**created[i]))
    create_jobs.provision(client, "/Shared/example", "test")
    assert client.jobs.create.call_count == len(created)


def test_initial_load_and_powerbi():
    path = next(Path("notebooks").glob("*/01_*.ipynb"))
    assert "20261207T135458Z" not in path.read_text()
    for path in Path("notebooks").rglob("*.ipynb"):
        for cell in json.loads(path.read_text())["cells"]:
            code = "".join(cell["source"])
            if cell["cell_type"] == "code" and not code.lstrip().startswith("%"):
                compile(code, str(path), "exec")
    model = next(Path("dashboards/powerbi").glob("*.SemanticModel/definition"))
    expressions = (model / "expressions.tmdl").read_text()
    for name in ["DatabricksHost", "WarehouseHttpPath", "GoldSchema"]:
        assert expressions.count(f"expression {name} = ") == 1
    tables = [p.read_text() for p in (model / "tables").glob("*.tmdl") if p.stem != "_measures"]
    assert len(tables) == 16
    for source in tables:
        assert "DatabricksMultiCloud.Catalogs(DatabricksHost, WarehouseHttpPath," in source
        assert 'Name = GoldSchema, Kind = "Schema"' in source


def test_mismatched_receipt_does_not_advance(monkeypatch):
    monkeypatch.setattr(pipeline, "WorkspaceClient", Mock())
    monkeypatch.setattr(pipeline, "upload_batch", Mock())
    monkeypatch.setattr(pipeline, "read_success_receipt", lambda *_: {
        "batch_id": "different", "status": "SUCCESS", "run_id": 123,
    })
    checkpoint = Mock()
    monkeypatch.setattr(pipeline, "advance_checkpoint", checkpoint)
    with pytest.raises(RuntimeError, match="receipt"):
        pipeline.process_batch({"batch_id": "demo", "status": "SUCCESS", "tables": [{}]})
    checkpoint.assert_not_called()


def test_job_identity_uses_notebook_paths_and_dependency_order():
    paths = ["01_bronze/02_incremental_load", "02_silver/03_data_quality"]
    planned = create_jobs.job_spec("/Workspace/project", "job", paths, [])["tasks"]
    existing = create_jobs.job_spec("/Workspace/project", "job", paths, [])["tasks"]
    existing[0].task_key = "bronze_incremental"
    existing[1].depends_on[0].task_key = "bronze_incremental"
    existing[1].task_key = "silver_data_quality"
    assert create_jobs.task_layout(list(reversed(existing))) == create_jobs.task_layout(planned)
    existing[1].depends_on = []
    assert create_jobs.task_layout(existing) != create_jobs.task_layout(planned)
    existing[1].depends_on = planned[1].depends_on
    existing[0].task_key = planned[0].task_key
    existing[0].notebook_task.notebook_path = "/Workspace/other/02_incremental_load"
    assert create_jobs.task_layout(existing) != create_jobs.task_layout(planned)
