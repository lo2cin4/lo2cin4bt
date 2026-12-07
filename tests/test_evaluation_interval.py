from __future__ import annotations

import json
from pathlib import Path
import pandas as pd

import pytest

from backtester.EngineRequest_backtester import engine_request_hash, validate_engine_request
from backtester.EvaluationInterval_backtester import (
    apply_evaluation_interval,
    resolve_evaluation_interval,
)


def _coverage(first: str, last: str, count: int) -> dict:
    return {
        "materialized_coverage": {
            "first_session_label": first,
            "last_session_label": last,
            "session_count": count,
        }
    }


def _request(*, window: dict | None = None) -> dict:
    return {
        "data_requirements": {
            "start_date": "2020-01-01",
            "end_date": "2020-01-07",
            "external_features": [
                {"feature_id": "signal_reference", "source": {"symbol": "SIGNAL"}},
                {"feature_id": "benchmark_spy", "source": {"symbol": "SPY"}},
            ],
            "benchmark": {"symbol": "SPY"},
        },
        "workflow": {"window": window},
    }


def _manifest() -> dict:
    return {
        "request_coverage_contract_version": "xm2c-1",
        "execution_stream": {
            "stream_id": "execution_1d",
            "request_coverage": _coverage("2020-01-01", "2020-01-07", 5),
        },
        "reference_streams": [
            {
                "feature_id": "signal_reference",
                "request_coverage": _coverage("2020-01-03", "2020-01-06", 2),
            },
            {
                "feature_id": "benchmark_spy",
                "request_coverage": _coverage("2020-01-01", "2020-01-02", 2),
            },
        ],
    }


def test_shared_interval_intersects_required_streams_not_optional_benchmark() -> None:
    interval = resolve_evaluation_interval(
        engine_request=_request(),
        manifest=_manifest(),
        execution_session_labels=[
            "2020-01-01",
            "2020-01-02",
            "2020-01-03",
            "2020-01-06",
            "2020-01-07",
        ],
        reference_session_labels={"signal_reference": ["2020-01-03", "2020-01-06"]},
    )

    assert interval["effective_start"] == "2020-01-03"
    assert interval["effective_end"] == "2020-01-06"
    assert interval["source_history_start"] == "2020-01-01"
    assert all("benchmark_spy" not in reason for reason in interval["required_stream_bounds"])


def test_explicit_workflow_window_bounds_requested_score_grid_and_history() -> None:
    window = {
        "history_start": "2020-01-02",
        "start": "2020-01-03",
        "end": "2020-01-06",
    }
    interval = resolve_evaluation_interval(
        engine_request=_request(window=window),
        manifest=_manifest(),
        execution_session_labels=[
            "2020-01-01",
            "2020-01-02",
            "2020-01-03",
            "2020-01-06",
            "2020-01-07",
        ],
    )

    assert interval["requested_start"] == "2020-01-03"
    assert interval["requested_end"] == "2020-01-06"
    assert interval["effective_start"] == "2020-01-03"
    assert interval["effective_end"] == "2020-01-06"
    assert interval["history_start"] == "2020-01-02"
    applied = apply_evaluation_interval(_request(window=window), interval)
    assert applied["workflow"]["window"] == window


def test_shared_interval_rejects_duplicate_or_missing_reference_labels() -> None:
    with pytest.raises(ValueError, match="duplicate"):
        resolve_evaluation_interval(
            engine_request=_request(),
            manifest=_manifest(),
            execution_session_labels=["2020-01-01", "2020-01-02", "2020-01-03"],
            reference_session_labels={
                "signal_reference": ["2020-01-03", "2020-01-03"]
            },
        )
    with pytest.raises(ValueError, match="row/session mismatch"):
        resolve_evaluation_interval(
            engine_request=_request(),
            manifest=_manifest(),
            execution_session_labels=["2020-01-01", "2020-01-02", "2020-01-03"],
            reference_session_labels={"signal_reference": ["2020-01-03"]},
        )


def test_shared_interval_fails_closed_when_required_data_has_no_overlap() -> None:
    manifest = _manifest()
    manifest["reference_streams"][0]["request_coverage"] = _coverage(
        "2019-01-01", "2019-01-02", 2
    )

    with pytest.raises(ValueError, match="no overlap"):
        resolve_evaluation_interval(
            engine_request=_request(),
            manifest=manifest,
            execution_session_labels=["2020-01-01", "2020-01-02"],
        )


def test_legacy_interval_keeps_execution_grid_and_apply_preserves_hash_sensitivity() -> None:
    manifest = _manifest()
    manifest.pop("request_coverage_contract_version")
    interval = resolve_evaluation_interval(
        engine_request=_request(),
        manifest=manifest,
        execution_session_labels=["2020-01-01", "2020-01-02", "2020-01-03"],
    )
    assert interval["coverage_mode"] == "legacy_execution_grid"
    assert interval["effective_session_count"] == 3

    request = _request()
    request["request_hash"] = "placeholder"
    applied = apply_evaluation_interval(
        request,
        {
            "history_start": "2020-01-01",
            "effective_start": "2020-01-02",
            "effective_end": "2020-01-03",
        },
    )
    assert applied["workflow"]["window"] == {
        "history_start": "2020-01-01",
        "start": "2020-01-02",
        "end": "2020-01-03",
    }
    assert applied["request_hash"] != "placeholder"


def test_applied_interval_remains_valid_for_the_typed_engine_request() -> None:
    root = Path(__file__).resolve().parents[1]
    request = json.loads(
        (
            root
            / "backtester"
            / "contracts"
            / "runtime"
            / "examples"
            / "engine-request-profile-fixtures-v2.json"
        ).read_text(encoding="utf-8")
    )["requests"][0]
    interval = {
        "history_start": "2015-01-01",
        "effective_start": "2015-01-02",
        "effective_end": "2020-01-02",
    }
    applied = apply_evaluation_interval(request, interval)
    assert applied["request_hash"] == engine_request_hash(applied)
    validate_engine_request(applied)


def test_unified_backtest_runner_consumes_interval_dictionary(monkeypatch) -> None:
    runner_mod = __import__("backtester.UnifiedBacktestRunner_backtester", fromlist=["dummy"])
    captured: dict = {}

    class FakeBundle:
        def validate_against_engine_request(self, _request: dict) -> None:
            return None

        def read_manifest(self) -> dict:
            return {}

        def load_execution_timeline(self) -> pd.DataFrame:
            return pd.DataFrame({"session_label": ["2020-01-01"]})

        def load_reference_rows(self, _feature_id: str) -> pd.DataFrame:
            return pd.DataFrame()

        def load_frames(self, *, financial_window=None) -> dict:
            return {"close": pd.DataFrame()}

    def fake_apply(request: dict, interval: dict) -> dict:
        captured["interval"] = interval
        return request

    def fake_internal_run(self, **kwargs: object) -> dict:
        captured["handoff_interval"] = kwargs["evaluation_interval"]
        return {"ok": True}

    monkeypatch.setattr(runner_mod, "MarketDataBundleV3", FakeBundle)
    monkeypatch.setattr(runner_mod, "validate_engine_request", lambda _request: None)
    monkeypatch.setattr(runner_mod, "preflight_execution_capability", lambda _request: None)
    monkeypatch.setattr(runner_mod, "strategy_run_from_engine_request", lambda _request: {})
    monkeypatch.setattr(runner_mod, "apply_evaluation_interval", fake_apply)
    monkeypatch.setattr(
        runner_mod.UnifiedBacktestRunnerBacktester,
        "_run_engine_request",
        fake_internal_run,
    )
    result = runner_mod.UnifiedBacktestRunnerBacktester().run(
        market_data_bundle=FakeBundle(),
        engine_request={"data_requirements": {}, "workflow": {}},
    )

    assert result == {"ok": True}
    assert captured["interval"]["schema_version"] == "evaluation_interval.v1"
    assert captured["handoff_interval"] is captured["interval"]
