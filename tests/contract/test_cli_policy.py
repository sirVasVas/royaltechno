from __future__ import annotations

import pytest

import royaltechno.cli as cli
from royaltechno.api_v1 import APIError
from royaltechno.cli import main
from royaltechno.policy import PolicyError, load_policy
from royaltechno.state import StateStore, key_fingerprint


def test_argument_errors_follow_json_error_contract(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)

    assert main(["wait", "job-1", "--timeout", "0"]) == 1

    captured = capsys.readouterr()
    output = __import__("json").loads(captured.out)
    assert captured.err == ""
    assert len(captured.out.splitlines()) == 1
    assert output["operation"] == "wait"
    assert output["outcome"] == "error"
    assert output["error"]["code"] == "invalid_arguments"


@pytest.mark.parametrize("operation", ["status", "cancel"])
def test_job_errors_include_id_and_safe_cached_snapshot(
    tmp_path, monkeypatch, capsys, operation
):
    state = StateStore(tmp_path / "state.db")
    if operation == "cancel":
        state.save_job(
            "job-1",
            key_fingerprint("api-key"),
            {"id": "job-1", "status": "processing"},
            None,
            "video",
            1.0,
        )

    class FakeAPI:
        def close(self):
            pass

    class FakeScheduler:
        def __init__(self, *args):
            pass

        def close(self):
            pass

    class FailingService:
        def __init__(self, *args):
            pass

        def status(self, job_id):
            raise cli.LocalError(
                "unexpected_not_modified",
                "API returned 304 without a confirmed snapshot",
                {"http_status": 304},
            )

        def cancel(self, job_id):
            raise APIError({"code": "http_timeout", "message": "HTTP timed out"})

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "api-key")
    monkeypatch.setattr(cli, "StateStore", lambda: state)
    monkeypatch.setattr(cli, "RoyalTechnoAPI", lambda *args, **kwargs: FakeAPI())
    monkeypatch.setattr(cli, "Scheduler", FakeScheduler)
    monkeypatch.setattr(cli, "JobService", FailingService)

    assert main([operation, "job-1"]) == 1
    output = __import__("json").loads(capsys.readouterr().out)

    assert output["operation"] == operation
    assert output["outcome"] == "error"
    assert output["job_id"] == "job-1"
    assert output["error"]["code"] == (
        "unexpected_not_modified" if operation == "status" else "http_timeout"
    )
    if operation == "status":
        assert output["error"]["http_status"] == 304
        assert "job" not in output
    else:
        assert output["job"]["status"] == "processing"
        assert output["observation"] == "cached"


def test_cleanup_failure_does_not_duplicate_confirmed_submission_output(
    tmp_path, monkeypatch, capsys
):
    state = StateStore(tmp_path / "cleanup-state.db")
    input_file = tmp_path / "input.json"
    input_file.write_text('{"model":"m","input":{"prompt":"test"}}', encoding="utf-8")

    class FakeAPI:
        def close(self):
            pass

    class FailingCleanupScheduler:
        def __init__(self, *args):
            pass

        def close(self):
            raise cli.StateError("could not unregister policy")

    class SuccessfulService:
        def __init__(self, *args):
            pass

        def submit(self, body, idem_key=None):
            return {
                "outcome": "job_state",
                "job_id": "job-confirmed",
                "job": {"id": "job-confirmed", "status": "queued"},
                "observation": "fresh",
                "idempotency_key": "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0",
            }

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "api-key")
    monkeypatch.setattr(cli, "StateStore", lambda: state)
    monkeypatch.setattr(cli, "RoyalTechnoAPI", lambda *args, **kwargs: FakeAPI())
    monkeypatch.setattr(cli, "Scheduler", FailingCleanupScheduler)
    monkeypatch.setattr(cli, "JobService", SuccessfulService)

    code = main(["submit", "--input", str(input_file)])
    captured = capsys.readouterr()
    lines = captured.out.splitlines()

    assert code == 0
    assert captured.err == ""
    assert len(lines) == 1
    assert __import__("json").loads(lines[0])["job_id"] == "job-confirmed"


def test_submit_save_error_exposes_recovery_identifiers_in_json(
    tmp_path, monkeypatch, capsys
):
    input_file = tmp_path / "input.json"
    input_file.write_text('{"model":"m","input":{"prompt":"test"}}', encoding="utf-8")
    idem_key = "f9ff4f2e-cceb-43d6-a64a-68b83c819ee0"

    class FakeAPI:
        def close(self):
            pass

    class FakeScheduler:
        def __init__(self, *args):
            pass

        def close(self):
            pass

    class SaveFailureService:
        def __init__(self, *args):
            pass

        def submit(self, body, idem_key=None):
            raise cli.LocalError(
                "state_unavailable",
                "Could not save accepted job state",
                {"idempotency_key": idem_key or "generated-key", "job_id": "job-42"},
            )

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "api-key")
    monkeypatch.setattr(cli, "StateStore", lambda: StateStore(tmp_path / "cli.db"))
    monkeypatch.setattr(cli, "RoyalTechnoAPI", lambda *args, **kwargs: FakeAPI())
    monkeypatch.setattr(cli, "Scheduler", FakeScheduler)
    monkeypatch.setattr(cli, "JobService", SaveFailureService)

    code = main(["submit", "--input", str(input_file), "--idempotency-key", idem_key])
    output = __import__("json").loads(capsys.readouterr().out)

    assert code == 1
    assert output["outcome"] == "error"
    assert output["job_id"] == "job-42"
    assert output["idempotency_key"] == idem_key


def test_missing_policy_uses_constitutional_defaults(tmp_path):
    policy = load_policy(tmp_path)
    assert policy.version == "v1"
    assert (policy.max_active_per_key, policy.key_rps, policy.ip_burst) == (20, 25, 200)
    assert (policy.image_sec, policy.video_sec, policy.max_attempts) == (5, 10, 6)


@pytest.mark.parametrize(
    "contents,field",
    [
        ("[api]\nversion='v2'\n", "api.version"),
        ("[limits]\nkey_rps=26\n", "limits.key_rps"),
        ("[poll]\nvideo_sec=9\n", "poll.video_sec"),
        ("[retry]\njitter_pct=21\n", "retry.jitter_pct"),
        ("[security]\napi_key='secret'\n", "security"),
    ],
)
def test_invalid_policy_is_actionable(tmp_path, contents, field):
    (tmp_path / "royaltechno.toml").write_text(contents)
    with pytest.raises(PolicyError) as caught:
        load_policy(tmp_path)
    assert caught.value.as_dict()["data"]["path"] == str(tmp_path / "royaltechno.toml")
    assert caught.value.as_dict()["data"]["field"] == field


def test_non_finite_timeout_rejected(tmp_path):
    (tmp_path / "royaltechno.toml").write_text("[api]\ntimeout_sec=nan\n")
    with pytest.raises(PolicyError):
        load_policy(tmp_path)


def test_cli_policy_error_is_json_and_precedes_http(tmp_path, monkeypatch, capsys):
    (tmp_path / "royaltechno.toml").write_text("[api]\nversion='v2'\n")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "not-used")
    assert main(["models"]) == 1
    output = __import__("json").loads(capsys.readouterr().out)
    assert output["outcome"] == "error"
    assert output["error"]["data"]["path"] == str(tmp_path / "royaltechno.toml")


def test_invalid_utf8_policy_is_reported_as_structured_json(
    tmp_path, monkeypatch, capsys
):
    (tmp_path / "royaltechno.toml").write_bytes(b"[api]\nversion='v1'\n\xff")
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("ROYALTECHNO_API_KEY", "not-used")

    assert main(["models"]) == 1

    output = __import__("json").loads(capsys.readouterr().out)
    assert output["outcome"] == "error"
    assert output["error"]["code"] == "invalid_policy"
    assert output["error"]["data"]["path"] == str(tmp_path / "royaltechno.toml")


def test_cli_missing_secret_is_structured(tmp_path, monkeypatch, capsys):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("ROYALTECHNO_API_KEY", raising=False)
    assert main(["account"]) == 1
    output = __import__("json").loads(capsys.readouterr().out)
    assert output["operation"] == "account"
    assert output["error"]["code"] == "missing_api_key"


@pytest.mark.parametrize(
    "contents,field",
    [
        ("[limits]\nkey_rps=26\n", "limits.key_rps"),
        ("[limits]\nkey_burst=101\n", "limits.key_burst"),
        ("[limits]\nip_rps=51\n", "limits.ip_rps"),
        ("[limits]\nip_burst=201\n", "limits.ip_burst"),
        ("[limits]\nmax_active_per_key=21\n", "limits.max_active_per_key"),
        ("[retry]\nmax_attempts=7\n", "retry.max_attempts"),
        ("[retry]\njitter_pct=20.1\n", "retry.jitter_pct"),
        ("[retry]\nbackoff_base_sec=61\n", "retry.backoff_base_sec"),
        ("[api]\ntimeout_sec=0\n", "api.timeout_sec"),
    ],
)
def test_policy_rejects_values_beyond_constitutional_ceilings(
    tmp_path, contents, field
):
    (tmp_path / "royaltechno.toml").write_text(contents)
    with pytest.raises(PolicyError) as caught:
        load_policy(tmp_path)
    assert caught.value.field == field


def test_strict_valid_policy_overrides_defaults_without_relaxing_floor(tmp_path):
    policy_text = (
        "[api]\ntimeout_sec=9\n"
        "[limits]\nkey_rps=4\nkey_burst=2\n"
        "max_active_per_key=3\nmax_active_per_account=2\n"
        "[poll]\nimage_sec=8\naudio_sec=7\nvideo_sec=12\nchain_sec=35\n"
        "[retry]\nstatuses=[]\nmax_attempts=2\nbackoff_base_sec=3\n"
        "backoff_max_sec=10\njitter_pct=0\n"
    )
    (tmp_path / "royaltechno.toml").write_text(policy_text)
    policy = load_policy(tmp_path)
    assert policy.timeout_sec == 9
    assert policy.key_rps == 4
    assert policy.max_active_per_key == 3
    assert policy.max_active_per_account == 2
    assert (policy.image_sec, policy.audio_sec, policy.video_sec) == (8, 7, 12)
    assert policy.statuses == ()
    assert policy.max_attempts == 2
