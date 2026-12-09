from __future__ import annotations

import json
import uuid

from royaltechno.cli import main
from royaltechno.diagnostics import DiagnosticRecorder, OperationContext
from royaltechno.history import HistoryError, HistoryStore


def test_private_values_do_not_reach_database_or_history_output(
    tmp_path, monkeypatch, capsys
):
    secret = "sentinel-private-prompt-7d82"
    path = tmp_path / "history.sqlite3"
    store = HistoryStore(path)
    recorder = DiagnosticRecorder(store, OperationContext("submit", scope_hash="scope"))
    recorder.start()
    recorder.emit(
        "request_result",
        "dispatch",
        "error",
        details={
            "message": secret,
            "authorization": secret,
            "url": f"https://example.test/?token={secret}",
            "code": secret,
        },
    )
    recorder.finish("error")
    raw = path.read_bytes()
    assert secret.encode() not in raw
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path))
    monkeypatch.delenv("ROYALTECHNO_API_KEY", raising=False)
    assert main(["history", "--operation-id", recorder.context.operation_id]) == 0
    assert secret not in capsys.readouterr().out


def test_unsafe_symlink_store_fails_closed(tmp_path):
    target = tmp_path / "sensitive.sqlite3"
    target.write_bytes(b"keep")
    link = tmp_path / "history.sqlite3"
    link.symlink_to(target)
    try:
        HistoryStore(link)
    except HistoryError as exc:
        assert str(exc) == "History storage unavailable"
    else:
        raise AssertionError("symlink history store was accepted")
    assert target.read_bytes() == b"keep"


def test_history_error_is_single_json_and_does_not_create_new_store(
    tmp_path, monkeypatch, capsys
):
    path = tmp_path / "history.sqlite3"
    path.write_bytes(b"corrupt")
    monkeypatch.setenv("ROYALTECHNO_STATE_DIR", str(tmp_path))
    assert main(["history", "--operation-id", str(uuid.uuid4())]) == 1
    output = capsys.readouterr().out
    assert output.count("\n") == 1
    assert json.loads(output)["error"]["code"] == "history_unavailable"
    assert path.read_bytes() == b"corrupt"
