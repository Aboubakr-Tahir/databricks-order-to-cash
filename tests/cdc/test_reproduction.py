import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from scripts import report_cdc
from src.cdc import replay


def test_manual_report_targets_configured_job(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["report_cdc.py", "cdc_demo", "4", "2026-12-07"])
    for key in ("CDC_GENERATION", "CDC_JOB_ID", "CDC_REPORT_JOB_ID"):
        monkeypatch.delenv(key, raising=False)
    (tmp_path / ".env.cdc-test").write_text("CDC_GENERATION=sample01\n")
    (tmp_path / ".env.cdc-upload").write_text("CDC_JOB_ID=123\nCDC_REPORT_JOB_ID=987\n")
    client = Mock()
    client.jobs.list.return_value = [SimpleNamespace(job_id=222)]
    monkeypatch.setattr(report_cdc, "WorkspaceClient", lambda: client)
    report_cdc.main()
    params = client.jobs.run_now.call_args.kwargs
    assert params["job_id"] == 987
    assert params["job_parameters"] == {
        "batch_id": "cdc_demo", "generation": "sample01", "cutoff": "4",
        "report_date": "2026-12-07",
    }


@pytest.mark.parametrize("report_id", ["", "not_a_number", "0", "123"])
def test_bad_report_configuration_stops_before_api(tmp_path, monkeypatch, report_id):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "argv", ["report_cdc.py", "cdc_demo", "1", "2026-12-01"])
    monkeypatch.setenv("CDC_JOB_ID", "123")
    monkeypatch.setenv("CDC_REPORT_JOB_ID", report_id)
    (tmp_path / ".env.cdc-test").write_text("CDC_GENERATION=sample01\n")
    monkeypatch.setattr(report_cdc, "WorkspaceClient", lambda: pytest.fail("Unexpected API call"))
    with pytest.raises(SystemExit) as error:
        report_cdc.main()
    assert error.value.code == 2


def test_only_successful_product_batches_before_snapshot_are_replayed():
    events = [{"op": "r", "source_ms": 2000}, {"op": "c", "source_ms": 5000}]
    row = dict(load_type="FULL", source_table="erp.products", status="SUCCESS",
               batch_id="20260101T000000Z_012abcde", processed_ms=1000)
    audit = [
        row,
        dict(row, source_table="crm.accounts"),
        dict(row, status="FAILED"),
        dict(row, processed_ms=2001),
        dict(row, processed_ms=6000),
        dict(row, load_type="INCREMENTAL", batch_id="20260102T000000Z_aaaaaaaa", processed_ms=1500),
    ]
    paths = replay.prior_product_paths(events, audit, "/landing")
    assert sorted(paths) == [
        "/landing/full/20260101T000000Z_012abcde/erp_products.parquet",
        "/landing/incremental/20260102T000000Z_aaaaaaaa/erp_products.parquet",
    ]


def test_split_workspace_uses_main_for_batch_and_feature_for_cdc(monkeypatch, capsys):
    from scripts import create_jobs

    monkeypatch.setenv("DATABRICKS_PROJECT_ROOT", "/Workspace/demo/otc-main")
    monkeypatch.setenv("DATABRICKS_CDC_ROOT", "/Workspace/demo/otc-cdc")
    monkeypatch.setattr(sys, "argv", ["create_jobs.py", "--dry-run"])
    create_jobs.main()
    paths = capsys.readouterr().out.split("otc_cdc_ingestion")
    assert paths[0].count("/otc-main/notebooks/") == 7
    assert paths[1].count("/otc-cdc/notebooks/") == 9

    monkeypatch.setattr(sys, "argv", ["create_jobs.py", "--dry-run", "--root", "/Workspace/separate"])
    create_jobs.main()
    assert capsys.readouterr().out.count("/Workspace/separate/notebooks/") == 16


def test_init_waits_for_verified_snapshot_and_preserves_credentials(tmp_path, monkeypatch):
    import shutil
    import time
    from scripts import init_cdc

    shutil.copy(".env.cdc-test.example", tmp_path)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(time, "sleep", lambda _: None)
    # The local command represents Docker. The first reconciliation is too early.
    command = tmp_path / "scripts/cdc-test"
    command.parent.mkdir()
    command.write_text("""#!/bin/sh
if [ "$1" = check ]; then
    if [ ! -f pending ]; then touch pending; exit 1; fi
    touch reconciled
fi
""")
    command.chmod(0o700)
    init_cdc.main()
    assert (tmp_path / "reconciled").exists()
    settings = tmp_path / ".env.cdc-test"
    assert settings.stat().st_mode & 0o077 == 0
    before = settings.read_bytes()
    with pytest.raises(SystemExit):
        init_cdc.main()
    assert settings.read_bytes() == before
