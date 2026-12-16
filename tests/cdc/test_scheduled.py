import json
from unittest.mock import Mock

import pytest

from src.cdc.receiver import publish
from src.cdc.scheduled import tick


def confirmed(root, event):
    batch = publish(root, "g", json.dumps([event]).encode())
    (root / batch["batch_id"] / ".confirmed").touch()


def test_wait_for_end_then_report_once(tmp_path):
    client = Mock()
    report = client.jobs.run_now_and_wait
    report.return_value.state.result_state.value = "SUCCESS"
    confirmed(tmp_path, {"status": "BEGIN", "id": "1"})
    tick(tmp_path, client, "g", "10", "20")
    report.assert_not_called()
    confirmed(tmp_path, {"status": "END", "id": "1", "event_count": 0})
    tick(tmp_path, client, "g", "10", "20")
    tick(tmp_path, client, "g", "10", "20")
    report.assert_called_once()
    assert report.call_args.kwargs["job_parameters"]["cutoff"] == "2"
    assert report.call_args.kwargs["job_id"] == 20


def test_failure_preserves_cutoff_and_retry_token(tmp_path):
    client = Mock()
    report = client.jobs.run_now_and_wait
    report.side_effect = TimeoutError
    confirmed(tmp_path, {"op": "r", "source": {"schema": "crm", "table": "accounts",
               "snapshot": "last"}, "after": {"account_id": "A"}})
    for _ in range(2):
        with pytest.raises(TimeoutError):
            tick(tmp_path, client, "g", "10", "20")
    assert not (tmp_path / ".reported").exists()
    assert report.call_args_list[0] == report.call_args_list[1]
    with pytest.raises(ValueError, match="Generation"):
        tick(tmp_path, client, "different", "10", "20")
