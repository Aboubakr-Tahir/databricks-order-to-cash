import pytest

from src.cdc.preflight import check_storage


def test_empty_and_resuming_capture(tmp_path):
    root = tmp_path / "cdc"
    offsets = tmp_path / "offsets.dat"
    check_storage(root, "g", offsets, False)
    root.mkdir()
    (root / ".generation").write_text("g")
    (root / ".sequence").write_text("1")
    offsets.write_bytes(b"stored offsets")
    check_storage(root, "g", offsets, True)
    with pytest.raises(RuntimeError):
        check_storage(root, "g", offsets, False)
    with pytest.raises(RuntimeError):
        check_storage(root, "different", offsets, True)
    with pytest.raises(RuntimeError):
        check_storage(tmp_path / "other", "g", offsets, True)
    offsets.write_bytes(b"")
    with pytest.raises(RuntimeError):
        check_storage(root, "g", offsets, True)
    offsets.unlink()
    with pytest.raises(RuntimeError):
        check_storage(root, "g", offsets, True)


def test_orphaned_buffer_is_not_a_fresh_start(tmp_path):
    (tmp_path / "unfinished").mkdir()
    with pytest.raises(RuntimeError):
        check_storage(tmp_path, "new", tmp_path / "missing", False)
