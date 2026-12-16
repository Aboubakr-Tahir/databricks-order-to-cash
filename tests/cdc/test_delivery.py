from io import BytesIO
from types import SimpleNamespace
import json

import pytest
from src.cdc.delivery import deliver
from src.cdc.receiver import publish


class Volume:
    def __init__(self):
        self.content = {}

    def create_directory(self, path):
        pass

    def list_directory_contents(self, path):
        return [SimpleNamespace(name=k.split("/")[-1]) for k in self.content
                if k.startswith(path + "/")]

    def download(self, path):
        return SimpleNamespace(contents=BytesIO(self.content[path]))

    def upload(self, path, payload, overwrite=False):
        if path in self.content and not overwrite:
            raise FileExistsError(path)
        self.content[path] = payload.read()


def test_upload_and_receipt(tmp_path):
    batch = publish(tmp_path, "g", b'[{"op":"r","source":{"schema":"crm","table":"accounts"},"after":{"account_id":"C"}}]')
    folder = tmp_path / batch["batch_id"]
    files = Volume()
    path = "/test/cdc/" + folder.name
    assert not deliver(folder, files, "/test")
    assert list(files.content)[-1] == path + "/manifest.json"
    receipt = dict(batch, generation="wrong")
    files.content[path + "/_SUCCESS.json"] = json.dumps(receipt).encode()
    with pytest.raises(ValueError):
        deliver(folder, files, "/test")
    files.content[path + "/_SUCCESS.json"] = json.dumps(batch).encode()
    with pytest.raises(ValueError):
        deliver(folder, files, "/test")
    for inserted, duplicates in [(1,1), (-1,2), (True,0)]:
        files.content[path + "/_SUCCESS.json"] = json.dumps(dict(batch, inserted=inserted, duplicates=duplicates)).encode()
        with pytest.raises(ValueError):
            deliver(folder, files, "/test")
    files.content[path + "/_SUCCESS.json"] = json.dumps(dict(batch, inserted=1, duplicates=0)).encode()
    assert deliver(folder, files, "/test")
    files.content[path + "/events.parquet"] = b"torn"
    with pytest.raises(ValueError):
        deliver(folder, files, "/test")


def test_cleanup_waits_for_safety_window(tmp_path):
    from src.cdc.delivery import run
    from src.cdc.events import CONFIG
    volume = CONFIG["landing"]["volume_path"]
    batch = publish(tmp_path, "g", b'[{"op":"r","source":{"schema":"crm","table":"accounts"},"after":{"account_id":"C"}}]')
    folder = tmp_path / batch["batch_id"]
    files = Volume()
    client = SimpleNamespace(files=files)
    run(tmp_path, client, cleanup=True)
    assert not (folder / ".confirmed").exists()
    receipt = volume + "/cdc/" + folder.name + "/_SUCCESS.json"
    files.content[receipt] = json.dumps(dict(batch, inserted=1, duplicates=0)).encode()
    run(tmp_path, client, cleanup=True)
    run(tmp_path, client, cleanup=True)
    assert folder.exists()
    (folder / ".confirmed").write_text("2025-01-01T00:00:00+00:00")
    files.content[receipt] = json.dumps(batch).encode()
    with pytest.raises(ValueError):
        run(tmp_path, client, cleanup=True)
    assert folder.exists()
    files.content[receipt] = json.dumps(dict(batch, inserted=1, duplicates=0)).encode()
    run(tmp_path, client, cleanup=True)
    assert not folder.exists()


def test_uploader_recovers_after_job_commits_before_timeout(tmp_path):
    from src.cdc.delivery import run
    from src.cdc.events import CONFIG

    batches = [publish(tmp_path, "g", json.dumps([{
        "op": "r", "source": {"schema": "crm", "table": "accounts"},
        "after": {"account_id": key},
    }]).encode()) for key in ("C1", "C2")]
    files = Volume()
    attempts = []

    def job(job_id, job_parameters):
        batch_id = job_parameters["batch_id"]
        attempts.append(batch_id)
        base = CONFIG["landing"]["volume_path"] + "/cdc/" + batch_id
        manifest = json.loads(files.content[base + "/manifest.json"])
        files.content[base + "/_SUCCESS.json"] = json.dumps(
            dict(manifest, inserted=1, duplicates=0)).encode()
        if len(attempts) == 1:
            raise TimeoutError("Lost contact after commit")

    client = SimpleNamespace(files=files, jobs=SimpleNamespace(run_now_and_wait=job))
    with pytest.raises(TimeoutError):
        run(tmp_path, client, job_id=1)
    assert not list(tmp_path.glob("*/.confirmed"))
    run(tmp_path, client, job_id=1)
    assert attempts == [batch["batch_id"] for batch in batches]
    assert len(list(tmp_path.glob("*/.confirmed"))) == 2
