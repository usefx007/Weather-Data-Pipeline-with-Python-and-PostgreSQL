"""Orchestration behaviour with the DB layer stubbed out (no database needed)."""
import json

import pandas as pd
import pytest

from src import daily_summary, data_validation, incremental_load, run_pipeline
from src.database import PipelineLockError


def _report():
    return pd.DataFrame(
        [{"Check": "x", "Result": 0, "Scope": "clean", "Severity": "error", "Status": "PASS"}]
    )


@pytest.fixture
def calls(monkeypatch):
    log = []

    def fake_assert(scopes=None, **kw):
        log.append(("validate", tuple(scopes) if scopes else "all"))
        return _report()

    def fake_incremental(conflict_policy="skip", **kw):
        log.append(("incremental", conflict_policy))
        return {"source_rows": 3, "inserted": 3, "updated": 0, "unchanged": 0,
                "stale_skipped": 0, "conflicts": 0, "clean_total": 3}

    def fake_summary(since_date=None, **kw):
        log.append(("summary", since_date))
        return {"days_computed": 1, "inserted": 1, "updated": 0, "unchanged": 0, "summary_total": 1}

    monkeypatch.setattr(data_validation, "assert_database_valid", fake_assert)
    monkeypatch.setattr(incremental_load, "run_incremental_load", fake_incremental)
    monkeypatch.setattr(daily_summary, "refresh_daily_summary", fake_summary)
    return log


def test_stage_order(calls):
    run_pipeline.run_pipeline()
    assert [c[0] for c in calls] == ["validate", "incremental", "validate", "summary", "validate"]
    assert [c[1] for c in calls if c[0] == "validate"] == [("staging",), ("clean",), "all"]


def test_result_is_json_serialisable(calls):
    result = run_pipeline.run_pipeline()
    assert result["status"] == "success"
    json.dumps(result)  # must not raise (Airflow XCom / CLI output)


def test_repeated_runs_are_independent(calls):
    first, second = run_pipeline.run_pipeline(), run_pipeline.run_pipeline()
    assert first["incremental_load"] == second["incremental_load"]
    assert len(calls) == 10


def test_staging_validation_failure_blocks_everything(monkeypatch, calls):
    def boom(scopes=None, **kw):
        raise data_validation.DataValidationError("bad staging")
    monkeypatch.setattr(data_validation, "assert_database_valid", boom)
    with pytest.raises(data_validation.DataValidationError):
        run_pipeline.run_pipeline()
    assert calls == []  # incremental load and summary never ran


def test_incremental_failure_blocks_summary(monkeypatch, calls):
    def boom(**kw):
        raise incremental_load.IncrementalLoadError("conflict")
    monkeypatch.setattr(incremental_load, "run_incremental_load", boom)
    with pytest.raises(incremental_load.IncrementalLoadError):
        run_pipeline.run_pipeline()
    assert not any(c[0] == "summary" for c in calls)


def test_summary_not_run_when_clean_validation_fails(monkeypatch, calls):
    def selective(scopes=None, **kw):
        if scopes == ["clean"]:
            raise data_validation.DataValidationError("clean bad")
        return _report()
    monkeypatch.setattr(data_validation, "assert_database_valid", selective)
    with pytest.raises(data_validation.DataValidationError):
        run_pipeline.run_pipeline()
    assert not any(c[0] == "summary" for c in calls)


@pytest.mark.parametrize("stage", ["validate-staging", "incremental-load", "validate-clean",
                                   "daily-summary", "validate", "all"])
def test_cli_success_exit_code_and_json(stage, calls, capsys):
    assert run_pipeline.main(["--stage", stage]) == 0
    last_line = capsys.readouterr().out.strip().splitlines()[-1]
    assert json.loads(last_line)["status"] == "success"


@pytest.mark.parametrize("exc,code", [
    (data_validation.DataValidationError("x"), 2),
    (PipelineLockError("busy"), 3),
    (KeyError("unexpected"), 1),
])
def test_cli_exit_codes(monkeypatch, capsys, exc, code):
    def boom(**kw):
        raise exc
    monkeypatch.setattr(incremental_load, "run_incremental_load", boom)
    assert run_pipeline.main(["--stage", "incremental-load"]) == code
    payload = json.loads(capsys.readouterr().out.strip().splitlines()[-1])
    assert payload["status"] == "failed"


def test_cli_load_staging_requires_csv():
    with pytest.raises(SystemExit):
        run_pipeline.main(["--stage", "load-staging"])


def test_cli_passes_options(monkeypatch, calls):
    run_pipeline.main(["--stage", "incremental-load", "--conflict-policy", "error"])
    assert ("incremental", "error") in calls
    run_pipeline.main(["--stage", "daily-summary", "--since-date", "2026-11-01"])
    assert any(c[0] == "summary" and str(c[1]) == "2026-11-01" for c in calls)
