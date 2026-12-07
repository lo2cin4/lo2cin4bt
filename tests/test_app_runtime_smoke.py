import hashlib
import json
import inspect
import os
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from app.runtime.registry import AppRegistry
from app.runtime.candidate_detail_locator import CandidateDetailLocatorError
from app.runtime.module_identity import VALIDATION_WORKFLOW_CANONICAL
from app.runtime.runtime import AppRuntimeService
from app.runtime import run_orchestration as orchestration
from dataloader.market_data_loader import MarketDataContractError
from dataloader.bundle_loader import classify_atomic_seal_failure_progress_kind
from runtime_contracts.windows_path_io import io_path, read_bytes as io_read_bytes


REPO_ROOT = Path(__file__).resolve().parents[1]


def _source_continuation_fixture(tmp_path, monkeypatch):
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config, plan_strategy_execution
    runtime = AppRuntimeService(tmp_path)
    config = REPO_ROOT / "tests/fixtures/retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    raw = runtime._load_json_config(config)
    normalized = normalize_strategy_run_config(raw, source_path=config, repo_root=runtime.repo_root)
    root = runtime.registry.build_run_paths("source-failed")["snapshot_dir"]
    for name, value in {"run_config.json": raw, "strategy_run.json": normalized,
                        "execution_plan.json": plan_strategy_execution(normalized)}.items():
        runtime.registry.write_snapshot_file("source-failed", name, value)
    bundle_id = "mdbv3-sha256-" + "a" * 64
    manifest_path = root / "market_data_bundle" / bundle_id / "manifest.json"
    manifest_path.parent.mkdir(parents=True)
    manifest_path.write_text("{}")
    ref = {"source_run_id": "source-failed", "bundle_id": bundle_id, "content_hash": "a" * 64}
    runtime.registry.write_snapshot_file("source-failed", "market_data_bundle_ref.json", {
        **ref, "manifest_path": str(manifest_path),
    })
    entry = {"run_id": "source-failed", "module": "autorunner", "status": "failed",
             "market_data_bundle_id": bundle_id, "market_data_bundle_hash": "a" * 64,
             "market_data_bundle_manifest": str(manifest_path)}
    stage = runtime._new_stage_status("source-failed", "autorunner")
    for row in stage["stages"]:
        if row["stage"] in {"config_validation", "dataloader"}:
            row["status"] = "completed"
    runtime.registry.write_registry_entry(entry)
    runtime.registry.write_stage_status("source-failed", stage)
    manifest = {"schema_version": "market_data_bundle.v3", "bundle_id": bundle_id,
                "tables": {"execution_rows": {"row_count": 2}}}
    def opened(path):
        return SimpleNamespace(manifest_path=Path(path), bundle_id=bundle_id, content_hash="a" * 64,
            read_manifest=lambda: manifest, validate_against_engine_request=lambda request: None,
            primary_frame=lambda *, financial_window: pd.DataFrame({"BTCUSDT": [100., 101.]}, index=pd.date_range("2026-06-01", periods=2)))
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", opened)
    def replay(*args, **kwargs):
        pytest.fail("source continuation must not duplicate full native replay")
    monkeypatch.setattr(orchestration, "validate_market_data_bundle_v3_replay", replay)
    return runtime, config, ref, root, entry, stage


@pytest.mark.parametrize("damage", ["running", "finance", "config", "hash", "typed_source", "manifest"])
def test_source_continuation_rejects_before_new_attempt_mutation(tmp_path, monkeypatch, damage):
    runtime, config, ref, root, entry, stage = _source_continuation_fixture(tmp_path, monkeypatch)
    if damage == "running":
        entry["status"] = "running"
        runtime.registry.write_registry_entry(entry)
    elif damage == "finance":
        next(s for s in stage["stages"] if s["stage"] == "backtester")["status"] = "completed"
        runtime.registry.write_stage_status("source-failed", stage)
    elif damage == "config":
        runtime.registry.write_snapshot_file("source-failed", "run_config.json", {})
    elif damage == "hash":
        ref["content_hash"] = "b" * 64
    elif damage == "typed_source":
        monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: (_ for _ in ()).throw(ValueError("typed manifest rejected")))
    else:
        runtime.registry.write_snapshot_file("source-failed", "market_data_bundle_ref.json", {
            **ref, "manifest_path": str(tmp_path / "outside"),
        })
    before = runtime.registry.load_registry_entry("source-failed")
    monkeypatch.setattr(runtime, "_new_run_id", lambda: pytest.fail("no new attempt before guards"))
    with pytest.raises(ValueError, match="manifest ownership" if damage == "manifest" else None):
        runtime.run_autorunner_config(str(config), lambda *_: None, source_continuation=ref)
    assert runtime.registry.load_registry_entry("source-failed") == before


def test_source_continuation_uses_normal_backtester_without_provider(tmp_path, monkeypatch):
    runtime, config, ref, root, entry, stage = _source_continuation_fixture(tmp_path, monkeypatch)
    before = runtime.registry.load_registry_entry("source-failed")
    monkeypatch.setattr(runtime, "_new_run_id", lambda: "continued-attempt")
    calls = []
    class Loader:
        def __init__(self, **kwargs): pass
        def load_market_data_bundle(self, *args, **kwargs): pytest.fail("no provider download")
    class Runner:
        def __init__(self, **kwargs): pass
        def run_backtest(self, *args, **kwargs):
            calls.append("normal backtester")
            raise RuntimeError("deliberate financial stop")
    monkeypatch.setattr(orchestration, "_autorunner_data_loader_cls", lambda: Loader)
    monkeypatch.setattr(orchestration, "_autorunner_backtest_runner_cls", lambda: Runner)
    result = runtime.run_autorunner_config(str(config), lambda *_: None, source_continuation=ref)
    assert calls == ["normal backtester"]
    assert result["status"] == "failed"
    assert runtime.registry.load_registry_entry("source-failed") == before
    new = runtime.registry.load_registry_entry("continued-attempt")
    assert new["source_continuation"]["source_run_id"] == "source-failed"
    assert new["source_continuation"]["new_provider_request"] is False


@pytest.mark.parametrize("long_path", [False, True])
def test_registry_manifest_path_comparison_normalizes_windows_extended_paths(
    tmp_path: Path,
    long_path: bool,
) -> None:
    manifest = tmp_path / "run_snapshots" / "source" / "manifest.json"
    if long_path:
        manifest = manifest.parent / ("nested" * 15) / ("nested" * 15) / "manifest.json"
    Path(io_path(manifest.parent)).mkdir(parents=True)
    Path(io_path(manifest)).write_text("{}", encoding="utf-8")
    registered = "\\\\?\\" + str(manifest)

    assert orchestration._same_resolved_registry_path(registered, manifest)


def test_shared_candidate_table_names_remain_stable_after_index_publication(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    shared_root = tmp_path / "profile_shared_parts"
    shared_root.mkdir()
    candidate_table = shared_root / "execution_equity_curve.parquet"
    pd.DataFrame({"Backtest_id": ["candidate-1"], "Equity_value": [1.0]}).to_parquet(
        candidate_table,
        index=False,
    )
    config_file = tmp_path / "strategy-run-example.json"
    config_file.write_text("{}", encoding="utf-8")
    config_data = SimpleNamespace(
        raw_config={},
        dataloader_config={},
        backtester_config={},
        wfa_config={},
    )

    normalized = runtime._normalize_managed_artifact_names(
        run_id="run-1",
        module="autorunner",
        config_file=config_file,
        config_data=config_data,
        artifacts=[candidate_table],
    )

    assert normalized == [candidate_table]
    assert candidate_table.is_file()


def test_sealed_bundle_reuse_rejects_uncommitted_source_without_creating_snapshot(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    destination = (
        runtime.registry.resolve_run_paths("new-run")["snapshot_dir"]
        / "market_data_bundle"
        / ("mdbv3-sha256-" + "a" * 64)
    )
    reference = {
        "source_run_id": "missing-source",
        "bundle_id": "mdbv3-sha256-" + "a" * 64,
        "content_hash": "a" * 64,
    }

    with pytest.raises(ValueError, match="source run is not a matching completed run"):
        runtime._reuse_sealed_market_data_bundle(
            reference=reference,
            engine_request={},
            destination_root=destination,
        )

    assert not destination.exists()


def test_atomic_seal_failure_progress_only_labels_reference_evidence_rejections() -> None:
    assert (
        classify_atomic_seal_failure_progress_kind(
            RuntimeError(
                "reference benchmark_btcusdt session/availability evidence is invalid"
            )
        )
        == "bundle_reference_evidence_validation_failed"
    )
    assert (
        classify_atomic_seal_failure_progress_kind(
            RuntimeError("atomic seal output manifest could not be written")
        )
        == "bundle_seal_failed"
    )


def test_app_export_progress_starts_before_artifact_finalization() -> None:
    source = inspect.getsource(orchestration._RunOrchestrationMixin._finalize_autorunner_outputs)

    assert source.index('substep="export_start"') < source.index(
        "artifacts = self._collect_autorunner_artifacts"
    )


def test_run_center_publishes_market_data_preflight_before_connector_io(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "preflight-before-io"
    emitted: list[tuple[str, str]] = []
    config_path = (
        REPO_ROOT
        / "tests" / "fixtures" / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    )
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)

    class PreflightProbeLoader:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def load_market_data_bundle(self, *_args: object, **kwargs: object) -> None:
            callback = kwargs.get("preflight_callback")
            assert callable(callback)
            callback(
                {
                    "connector_id": "binance_rust_v1",
                    "estimated_rows": 43_200,
                    "estimated_pages": 44,
                    "estimated_requests": None,
                }
            )
            stage = runtime.registry.load_stage_status(run_id)
            assert stage["market_data_preflight"]["estimated_rows"] == 43_200
            dataloader = next(
                item for item in stage["stages"] if item["stage"] == "dataloader"
            )
            assert dataloader["market_data_preflight"]["estimated_pages"] == 44
            assert any("Request preflight" in message for _, message in emitted)
            raise MarketDataContractError(
                "probe_stop",
                "connector I/O probe stopped",
                provider="binance",
            )

    monkeypatch.setattr(
        "app.runtime.run_orchestration._autorunner_data_loader_cls",
        lambda: PreflightProbeLoader,
    )
    result = runtime.run_autorunner_config(
        str(config_path),
        lambda stage, message: emitted.append((stage, message)),
    )

    assert result["status"] == "failed"
    assert result["failure"]["error_code"] == "probe_stop"


def test_run_center_unknown_preflight_has_no_unpaired_page_progress(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "unknown-preflight-progress"
    events: list[dict[str, object]] = []
    config_path = (
        REPO_ROOT
        / "tests" / "fixtures" / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    )
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)

    class UnknownTotalProbeLoader:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def load_market_data_bundle(self, *_args: object, **kwargs: object) -> None:
            callback = kwargs["preflight_callback"]
            assert callable(callback)
            callback(
                {
                    "connector_id": "yfinance_python_v1",
                    "estimated_rows": None,
                    "estimated_pages": None,
                    "estimated_requests": None,
                }
            )
            raise MarketDataContractError(
                "probe_stop",
                "connector I/O probe stopped",
                provider="yfinance",
            )

    monkeypatch.setattr(
        "app.runtime.run_orchestration._autorunner_data_loader_cls",
        lambda: UnknownTotalProbeLoader,
    )

    def emit(_stage: str, _message: str) -> None:
        return None

    emit.progress = lambda _stage, _message, event: events.append(event)  # type: ignore[attr-defined]
    result = runtime.run_autorunner_config(str(config_path), emit)

    assert result["status"] == "failed"
    assert result["failure"]["error_code"] == "probe_stop"
    preflight = next(event for event in events if event["substep"] == "execution_preflight")
    assert preflight["unit"] is None
    assert preflight["unit_current"] is None
    assert preflight["unit_total"] is None
    config_read = [event for event in events if event["substep"] == "config_read"]
    assert [event["status"] for event in config_read] == ["running", "completed"]


def test_run_center_config_progress_wraps_actual_operations_without_gaps(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "config-progress-order"
    trace: list[tuple[str, str, object]] = []
    config_path = (
        REPO_ROOT
        / "tests" / "fixtures" / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    )
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)

    original_read = runtime._load_json_config

    def recording_read(path: Path) -> dict[str, object]:
        trace.append(("action", "config_read", "start"))
        result = original_read(path)
        trace.append(("action", "config_read", "complete"))
        return result

    monkeypatch.setattr(runtime, "_load_json_config", recording_read)

    original_validator = orchestration._autorunner_config_validator_cls()

    class RecordingValidator:
        def __init__(self) -> None:
            self.inner = original_validator()

        def validate_config(self, path: str) -> bool:
            trace.append(("action", "format_validation", "start"))
            result = self.inner.validate_config(path)
            trace.append(("action", "format_validation", "complete"))
            return result

        def get_validation_errors(self, path: str) -> list[str]:
            return self.inner.get_validation_errors(path)

    monkeypatch.setattr(
        orchestration,
        "_autorunner_config_validator_cls",
        lambda: RecordingValidator,
    )

    original_loader = orchestration._autorunner_config_loader_cls()

    class RecordingLoader:
        def __init__(self) -> None:
            self.inner = original_loader()

        def load_config(self, path: str) -> object:
            trace.append(("action", "engine_request_compile", "start"))
            result = self.inner.load_config(path)
            trace.append(("action", "engine_request_compile", "complete"))
            return result

    monkeypatch.setattr(
        orchestration,
        "_autorunner_config_loader_cls",
        lambda: RecordingLoader,
    )

    class StopAfterConfigLoader:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def load_market_data_bundle(self, *_args: object, **_kwargs: object) -> None:
            trace.append(("action", "dataloader", "start"))
            raise MarketDataContractError(
                "probe_stop",
                "stop after config progress order probe",
                provider="binance",
            )

    monkeypatch.setattr(
        orchestration,
        "_autorunner_data_loader_cls",
        lambda: StopAfterConfigLoader,
    )

    def emit(_stage: str, _message: str) -> None:
        return None

    emit.progress = lambda _stage, _message, event: trace.append(  # type: ignore[attr-defined]
        ("event", str(event["substep"]), event)
    )
    result = runtime.run_autorunner_config(str(config_path), emit)

    assert result["status"] == "failed"
    config_events = [
        item[2]
        for item in trace
        if item[0] == "event" and item[2]["major_stage"] == "config_validation"
    ]
    assert [
        (event["substep"], event["status"], event["substep_current"], event["substep_total"])
        for event in config_events
    ] == [
        ("config_read", "running", 1, 5),
        ("config_read", "completed", 1, 5),
        ("format_validation", "running", 2, 5),
        ("format_validation", "completed", 2, 5),
        ("engine_request_compile", "running", 3, 5),
        ("engine_request_compile", "completed", 3, 5),
        ("execution_capability_preflight", "running", 4, 5),
        ("execution_capability_preflight", "completed", 4, 5),
        ("config_ready", "completed", 5, 5),
    ]
    completed_config_events = [
        event for event in config_events if event["status"] == "completed"
    ]
    assert [event["substep_current"] for event in completed_config_events] == [
        1,
        2,
        3,
        4,
        5,
    ]
    assert {event["substep_total"] for event in config_events} == {5}

    def trace_index(kind: str, name: str, state: str) -> int:
        for index, item in enumerate(trace):
            if item[0] != kind or item[1] != name:
                continue
            if kind == "event" and isinstance(item[2], dict):
                if item[2].get("status") == state:
                    return index
            elif item[2] == state:
                return index
        raise AssertionError(f"missing trace item: {kind} {name} {state}")

    for name in ("config_read", "format_validation", "engine_request_compile"):
        assert trace_index("event", name, "running") < trace_index("action", name, "start")
        assert trace_index("action", name, "complete") < trace_index("event", name, "completed")
    assert config_events[-1]["substep"] == "config_ready"


def test_reference_evidence_failure_keeps_exact_substep_and_last_completed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "reference-evidence-progress"
    events: list[dict[str, object]] = []
    config_path = (
        REPO_ROOT
        / "tests" / "fixtures" / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    )
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)

    class ReferenceEvidenceProbeLoader:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def load_market_data_bundle(self, *_args: object, **kwargs: object) -> None:
            preflight = kwargs["preflight_callback"]
            progress = kwargs["progress_callback"]
            assert callable(preflight) and callable(progress)
            preflight(
                {
                    "connector_id": "binance_rust_v1",
                    "canonical_source_id": "BTCUSDT",
                    "estimated_rows": 3,
                    "estimated_pages": 1,
                    "estimated_requests": None,
                }
            )
            progress({"kind": "request_started", "subject": "BTCUSDT", "stream_role": "execution"})
            progress({"kind": "request_completed", "subject": "BTCUSDT", "stream_role": "execution", "rows": 3, "pages": 1})
            progress({"kind": "stream_validated", "subject": "BTCUSDT", "stream_role": "execution", "rows": 3})
            progress({"kind": "request_started", "subject": "benchmark_btcusdt", "stream_role": "reference"})
            progress({"kind": "request_completed", "subject": "benchmark_btcusdt", "stream_role": "reference", "rows": 3})
            progress({"kind": "stream_validated", "subject": "benchmark_btcusdt", "stream_role": "reference", "rows": 3})
            progress({"kind": "bundle_prepare", "subject": "market_data_bundle"})
            progress({"kind": "bundle_prepare_completed", "subject": "market_data_bundle"})
            progress({"kind": "bundle_validate", "subject": "market_data_bundle"})
            progress({"kind": "bundle_validate_completed", "subject": "market_data_bundle"})
            progress({"kind": "bundle_reference_evidence_validation_started", "subject": "market_data_bundle"})
            progress(
                {
                    "kind": "bundle_reference_evidence_validation_failed",
                    "subject": "market_data_bundle",
                    "message": "reference benchmark_btcusdt session/availability evidence is invalid",
                }
            )
            raise MarketDataContractError(
                "reference_evidence_invalid",
                "reference benchmark_btcusdt session/availability evidence is invalid",
                provider="binance",
            )

    monkeypatch.setattr(
        "app.runtime.run_orchestration._autorunner_data_loader_cls",
        lambda: ReferenceEvidenceProbeLoader,
    )

    def emit(_stage: str, _message: str) -> None:
        return None

    emit.progress = lambda _stage, _message, event: events.append(event)  # type: ignore[attr-defined]
    result = runtime.run_autorunner_config(str(config_path), emit)

    assert result["status"] == "failed"
    failure = next(
        event
        for event in reversed(events)
        if event.get("status") == "failed"
        and event.get("substep") == "bundle_reference_evidence_validation"
    )
    assert failure["failure_substep"] == "bundle_reference_evidence_validation"
    assert failure["last_successful_substep"] == "bundle_validate"
    assert "session/availability evidence is invalid" in str(failure["message"])
    data_events = [event for event in events if event.get("major_stage") == "dataloader"]
    observed_steps = sorted({int(event["substep_current"]) for event in data_events})
    assert observed_steps == list(range(1, max(observed_steps) + 1))


@pytest.mark.parametrize("send_event", [True, False])
def test_native_backtest_progress_survives_failure(tmp_path, monkeypatch, send_event):
    runtime = AppRuntimeService(tmp_path)
    run_id = "native-progress-failure"
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)
    config_path = REPO_ROOT / "tests/fixtures/retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"

    class ProbeBundle:
        content_hash = "source-hash"
        manifest_path = tmp_path / "manifest.json"
        def read_manifest(self):
            return {"schema_version": "market_data_bundle.v3", "bundle_id": "source-id", "tables": []}
        def primary_frame(self, **_kwargs):
            return pd.DataFrame({"BTCUSDT": [1.0]})

    class ProbeLoader:
        def __init__(self, logger): pass
        def load_market_data_bundle(self, *_args, **_kwargs): return ProbeBundle()

    class ProbeBacktester:
        def __init__(self, logger): pass
        def run_backtest(self, *_args, **kwargs):
            callback = kwargs["progress_callback"]
            if send_event:
                for rows in (0, 1, 2):
                    callback({"phase": "source_preparation_work", "operation_phase": "single_source_prepare",
                              "operation": "sealed_source_replay", "state": "started",
                              "table_id": "execution_rows", "rows_processed": rows,
                              "candidate_completed": 0, "candidate_total": 1})
            raise RuntimeError("native interrupted")

    monkeypatch.setattr(orchestration, "_autorunner_data_loader_cls", lambda: ProbeLoader)
    monkeypatch.setattr(orchestration, "_autorunner_backtest_runner_cls", lambda: ProbeBacktester)
    events = []
    persisted_rows = []
    write_stage = runtime.registry.write_stage_status
    def record_stage(run, status):
        native = next((item.get("native_progress") for item in status["stages"]
                       if item["stage"] == "backtester"), None)
        if native is not None:
            persisted_rows.append(native["rows_processed"])
        return write_stage(run, status)
    monkeypatch.setattr(runtime.registry, "write_stage_status", record_stage)
    def emit(stage, message): pass
    emit.progress = lambda _stage, _message, event: events.append(event)
    result = runtime.run_autorunner_config(str(config_path), emit)
    assert result["status"] == "failed"
    status = runtime.registry.load_stage_status(run_id)
    backtest = next(item for item in status["stages"] if item["stage"] == "backtester")
    assert backtest["status"] == "failed"
    if send_event:
        assert backtest["native_progress"] == {"phase": "source_preparation_work",
            "operation_phase": "single_source_prepare", "operation": "sealed_source_replay",
            "state": "started", "table_id": "execution_rows", "rows_processed": 2,
            "candidate_completed": 0, "candidate_total": 1}
        assert sum("source_preparation_work" in str(event.get("message")) for event in events) == 3
        assert persisted_rows[0] == 0 and persisted_rows[-1] == 2 and 1 not in persisted_rows
    else:
        assert "native_progress" not in backtest


def test_data_progress_success_path_is_consecutive_and_finishes_at_total(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "data-progress-success"
    trace: list[tuple[str, object]] = []
    config_path = (
        REPO_ROOT
        / "tests" / "fixtures" / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    )
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)

    class SuccessProgressProbeLoader:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def load_market_data_bundle(self, *_args: object, **kwargs: object) -> object:
            preflight = kwargs["preflight_callback"]
            progress = kwargs["progress_callback"]
            assert callable(preflight) and callable(progress)
            preflight(
                {
                    "connector_id": "binance_rust_v1",
                    "canonical_source_id": "BTCUSDT",
                    "estimated_rows": 3,
                    "estimated_pages": 1,
                    "estimated_requests": None,
                }
            )
            for subject, role in (
                ("BTCUSDT", "execution"),
                ("benchmark_btcusdt", "reference"),
            ):
                progress({"kind": "request_started", "subject": subject, "stream_role": role})
                progress(
                    {
                        "kind": "request_completed",
                        "subject": subject,
                        "stream_role": role,
                        "rows": 3,
                        "pages": 1,
                    }
                )
                progress(
                    {
                        "kind": "stream_validated",
                        "subject": subject,
                        "stream_role": role,
                        "rows": 3,
                    }
                )
            progress({"kind": "bundle_prepare", "subject": "market_data_bundle"})
            progress({"kind": "bundle_prepare_completed", "subject": "market_data_bundle"})
            progress({"kind": "bundle_validate", "subject": "market_data_bundle"})
            progress({"kind": "bundle_validate_completed", "subject": "market_data_bundle"})
            progress(
                {
                    "kind": "bundle_reference_evidence_validation_started",
                    "subject": "market_data_bundle",
                }
            )
            trace.append(("atomic_seal_success", "market_data_bundle"))
            progress(
                {
                    "kind": "bundle_reference_evidence_validation_completed",
                    "subject": "market_data_bundle",
                }
            )
            progress(
                {
                    "kind": "bundle_seal_finalize_started",
                    "subject": "market_data_bundle",
                }
            )
            progress({"kind": "bundle_sealed", "subject": "probe_bundle"})

            class ProbeBundle:
                def read_manifest(self) -> dict[str, object]:
                    return {"schema_version": "market_data_bundle.v3"}

                def primary_frame(self) -> pd.DataFrame:
                    raise MarketDataContractError(
                        "probe_stop",
                        "stop after successful data progress",
                        provider="binance",
                    )

            return ProbeBundle()

    monkeypatch.setattr(
        orchestration,
        "_autorunner_data_loader_cls",
        lambda: SuccessProgressProbeLoader,
    )

    def emit(_stage: str, _message: str) -> None:
        return None

    emit.progress = lambda _stage, _message, event: trace.append(  # type: ignore[attr-defined]
        ("progress", event)
    )
    result = runtime.run_autorunner_config(str(config_path), emit)

    assert result["status"] == "failed"
    data_events = [
        item[1]
        for item in trace
        if item[0] == "progress"
        and isinstance(item[1], dict)
        and item[1].get("major_stage") == "dataloader"
    ]
    totals = {int(event["substep_total"]) for event in data_events}
    assert len(totals) == 1
    total = totals.pop()
    observed_steps = sorted({int(event["substep_current"]) for event in data_events})
    assert observed_steps == list(range(1, total + 1))
    assert all(int(event["substep_current"]) <= int(event["substep_total"]) for event in data_events)
    final_seal = next(
        event
        for event in reversed(data_events)
        if event.get("substep") == "bundle_seal" and event.get("status") == "completed"
    )
    assert final_seal["substep_current"] == final_seal["substep_total"] == total
    atomic_success_index = trace.index(("atomic_seal_success", "market_data_bundle"))
    evidence_complete_index = next(
        index
        for index, item in enumerate(trace)
        if item[0] == "progress"
        and isinstance(item[1], dict)
        and item[1].get("substep") == "bundle_reference_evidence_validation"
        and item[1].get("status") == "completed"
    )
    assert atomic_success_index < evidence_complete_index


def _typed_daily_data(provider: str, **extra: object) -> dict[str, object]:
    stream_id = "execution_daily"
    return {
        "provider": provider,
        "bar_time": {
            "schema_version": "bar_time_contract.v1",
            "contract_id": "lo2cin4bt.bar_time_contract.v1",
            "session_model": {
                "calendar_id": "XNYS",
                "timezone": "America/New_York",
                "session_scope": "regular",
                "session_label_policy": "exchange_local_date",
                "non_session_bar_policy": "reject",
            },
            "timestamp_model": {
                "time_standard": "UTC",
                "precision": "nanosecond",
                "clock": "historical_available_time",
                "ordering": (
                    "available_time_then_event_time_then_external_execution_sequence"
                    "_then_lifecycle_stage_then_stream_id_then_source_sequence"
                ),
            },
            "price_model": {
                "price_basis": "split_dividend_adjusted",
                "corporate_action_policy": "provider_applied",
            },
            "streams": [
                {
                    "stream_id": stream_id,
                    "role": "execution",
                    "source": {"kind": "external", "provider_id": provider},
                    "bar_spec": {
                        "aggregation": "time",
                        "step": 1,
                        "unit": "day",
                        "price_type": "last",
                        "alignment": "session_open",
                    },
                    "timestamp_semantics": {
                        "timestamp_convention": "bar_close",
                        "interval_boundary": "left_open_right_closed",
                        "bar_open_time_column": "bar_open_timestamp",
                        "bar_close_time_column": "bar_close_timestamp",
                        "available_time_column": "available_timestamp",
                        "session_label_column": "session_label",
                        "availability_policy": "bar_close",
                    },
                }
            ],
        },
        "stream_binding": {
            "execution_stream_id": stream_id,
            "decision_stream_id": stream_id,
        },
        **extra,
    }


def _typed_dataloader(
    provider: str,
    *,
    source: str,
    symbols: list[str],
    **extra: object,
) -> dict[str, object]:
    data = _typed_daily_data(provider)
    return {
        "source": source,
        "provider": provider,
        "asset_symbols": symbols,
        "bar_time": data["bar_time"],
        "stream_binding": data["stream_binding"],
        **extra,
    }


def _valid_result_report(result_hash: str = "a" * 64) -> dict:
    return {
        "schema_version": "result_validation_report.v1",
        "status": "valid",
        "result_schema_version": "rust_accounting_result_tables.v1",
        "result_hash": result_hash,
        "table_row_counts": {"equity_curve": 1},
        "checks": [{"check_id": "schema_version", "status": "passed", "message": "ok"}],
        "errors": [],
        "warnings": [],
    }


def test_result_validation_stage_is_mandatory_and_writes_batch_report(
    tmp_path: Path,
) -> None:
    from backtester.RuntimeContracts_backtester import build_canonical_result_bundle

    runtime = AppRuntimeService(tmp_path)
    run_id = "validated_run"
    stage_status = runtime._new_stage_status(run_id, "autorunner")  # noqa: SLF001
    report = _valid_result_report()
    result = SimpleNamespace(
        validation_report={"result_validation": report}
    )
    snapshot_dir = runtime.registry.build_run_paths(run_id)["snapshot_dir"]
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    equity_path = snapshot_dir / "equity.parquet"
    pd.DataFrame({"Equity_value": [100.0]}).to_parquet(equity_path, index=False)
    canonical_path = snapshot_dir / "canonical.json"
    canonical_path.write_text(
        json.dumps(
            build_canonical_result_bundle(
                run_id=run_id,
                candidates=[
                    {
                        "strategy_id": "validated-candidate",
                        "run_validation": {"result_validation": report},
                    }
                ],
                table_paths={"execution_equity_curve": str(equity_path)},
                artifact_paths=[str(equity_path)],
                result_table_kernel="rust_accounting_result_tables.v1",
            )
        ),
        encoding="utf-8",
    )
    emitted = []
    backtest_results = {
        "portfolio_results": [result],
        "exported_files": [str(canonical_path)],
    }

    payload = runtime._run_result_validation_stage(  # noqa: SLF001
        run_id=run_id,
        stage_status=stage_status,
        backtest_results=backtest_results,
        emit=lambda stage, message: emitted.append((stage, message)),
    )

    assert payload["status"] == "valid"
    assert payload["validated_results"] == 1
    assert backtest_results["validated_canonical_bundle_path"] == str(
        canonical_path.resolve()
    )
    valid_stage = next(
        item for item in stage_status["stages"] if item["stage"] == "valid"
    )
    assert valid_stage["status"] == "completed"
    assert valid_stage["optional"] is False
    assert emitted[-1][0] == "valid"
    written = (
        runtime.registry.build_run_paths(run_id)["snapshot_dir"]
        / "result_validation_report.json"
    )
    assert json.loads(written.read_text(encoding="utf-8"))["validated_results"] == 1


def test_result_validation_stage_fails_closed_when_report_is_missing(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    stage_status = runtime._new_stage_status("invalid_run", "autorunner")  # noqa: SLF001
    result = SimpleNamespace(validation_report={})

    with pytest.raises(ValueError, match="ResultValidationReport"):
        runtime._run_result_validation_stage(  # noqa: SLF001
            run_id="invalid_run",
            stage_status=stage_status,
            backtest_results={"portfolio_results": [result]},
            emit=lambda _stage, _message: None,
        )


def test_result_validation_stage_accepts_verified_cash_ledger_without_portfolio_report(
    tmp_path: Path,
) -> None:
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult
    from utils.filename_utils import artifact_run_id_from_canonical_id

    runtime = AppRuntimeService(tmp_path)
    run_id = "cash_ledger_validation_run"
    candidate_id = "cash_v3_ordinary_request_atoms_probe:single_backtest:fixed"
    artifact_run_id = artifact_run_id_from_canonical_id(candidate_id)
    financial_path = tmp_path / "cash_financial_events.v1.parquet"
    lineage_path = tmp_path / "cash_fill_lineage.v1.parquet"
    lineage_manifest_path = tmp_path / "cash_fill_lineage.v1.manifest.json"
    pd.DataFrame(
        {
            "stable_event_id": ["event-1"],
            "event_order": [1],
            "fill_id": ["fill-1"],
            "event_kind": ["fill"],
            "effective_time_decimal": ["20260922100000000000"],
            "sequence_decimal": ["1"],
            "canonical_payload": ['{"schema_version":"cash_financial_event.v1","event_id":"event-1","event_kind":"fill","fill_id":"fill-1"}'],
        }
    ).to_parquet(financial_path, index=False)
    pd.DataFrame(
        {
            "fill_id": ["fill-1"],
            "execution_source_row_id": ["execution-row-1"],
            "destination_row_id": ["destination-row-1"],
            "prior_capacity_source_row_id": ["capacity-row-0"],
            "prior_capacity_source_identity": ["provider:fixture:volume"],
        }
    ).to_parquet(lineage_path, index=False)
    financial_hash = hashlib.sha256(financial_path.read_bytes()).hexdigest()
    lineage_hash = hashlib.sha256(lineage_path.read_bytes()).hexdigest()
    lineage_manifest = {
        "schema_version": "cash_fill_lineage.v1",
        "run_id": artifact_run_id,
        "candidate_id": candidate_id,
        "input_key": "b" * 64,
        "financial_artifact_sha256": financial_hash,
        "artifact_file_sha256": lineage_hash,
        "row_count": 1,
    }
    lineage_manifest_bytes = json.dumps(lineage_manifest).encode("utf-8")
    lineage_manifest_path.write_bytes(lineage_manifest_bytes)
    ledger = CashLedgerOnlyResult.from_rust_result(
        {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "status": "filled",
            "currency": "USD",
            "starting_cash_atoms": "1000000",
            "cash_atoms": "250000",
            "position_quantity_atoms": "7",
            "position_basis_atoms": "750000",
            "execution_source_row_id": "execution-row-1",
            "destination_row_id": "destination-row-1",
            "prior_capacity_source_row_id": "capacity-row-0",
            "prior_capacity_source_identity": "provider:fixture:volume",
            "performance_claims": False,
            "artifacts": {
                "financial_events": {
                    "schema_version": "cash_financial_events.v1",
                    "path": str(financial_path),
                    "sha256": financial_hash,
            "row_count": 1,
                },
                "fill_lineage": {
                    "schema_version": "cash_fill_lineage.v1",
                    "path": str(lineage_path),
                    "manifest_path": str(lineage_manifest_path),
                    "sha256": lineage_hash,
                    "manifest_sha256": hashlib.sha256(
                        lineage_manifest_bytes
                    ).hexdigest(),
                    "financial_artifact_sha256": financial_hash,
                    "row_count": 1,
                },
            },
        },
        expected_candidate_id=candidate_id,
    )
    from backtester.BacktestResult_backtester import CashValuationResult

    long_dir = tmp_path
    while len(str(long_dir / "cash_valuation_series.v1.parquet")) <= 280:
        long_dir = long_dir / f"long-path-segment-{len(long_dir.parts):02d}-0123456789"
    os.makedirs(io_path(long_dir), exist_ok=True)
    valuation_path = long_dir / "cash_valuation_series.v1.parquet"
    valuation_manifest_path = long_dir / "cash_valuation_series.v1.manifest.json"
    pd.DataFrame(
        {
            "stable_mark_event_id": ["request-1::valuation_mark:14:close-row-1"],
            "source_row_id": ["close-row-1"],
            "source_identity": ["provider:fixture:SNDK:raw"],
            "event_time_ns": ["1720209600000000000"],
            "available_time_ns": ["1720209601000000000"],
            "sequence_decimal": ["3"],
            "mark_price_atoms": ["100000"],
            "cash_atoms": ["250000"],
            "position_quantity_atoms": ["7"],
            "position_basis_atoms": ["750000"],
            "entry_fee_pool_atoms": ["0"],
            "market_value_atoms": ["700000"],
            "unrealized_atoms": ["-50000"],
            "nav_atoms": ["950000"],
            "currency": ["USD"],
            "currency_source_identity": ["resolver:fixture:SNDK:USD"],
            "price_scale": ["3"],
            "price_basis": ["raw_tradable"],
            "corporate_action_status": ["none"],
        }
    ).to_parquet(io_path(valuation_path), index=False)
    assert len(str(valuation_path)) > 260
    valuation_hash = hashlib.sha256(io_read_bytes(valuation_path)).hexdigest()
    valuation_manifest = {
        "schema_version": "cash_valuation_series.v1",
        "run_id": artifact_run_id,
        "candidate_id": candidate_id,
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "series_complete": True,
        "expected_mark_count": 1,
        "observed_mark_count": 1,
        "row_count": 1,
        "artifact_file_sha256": valuation_hash,
        "artifact_path": str(valuation_path),
    }
    valuation_manifest_bytes = json.dumps(valuation_manifest).encode("utf-8")
    with open(io_path(valuation_manifest_path), "wb") as handle:
        handle.write(valuation_manifest_bytes)
    valuation = CashValuationResult.from_rust_result(
        {
            "schema_version": "cash_valuation_result.v1",
            "result_type": "cash_valuation",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "currency": "USD",
            "valuation_model_id": "sealed_raw_bar_close_r1",
            "nav_status": "available",
            "series_complete": True,
            "expected_mark_count": "1",
            "observed_mark_count": "1",
            "window_start": "2026-09-01",
            "window_end": "2026-09-02",
            "final_nav_atoms": "950000",
            "terminal_position_open": True,
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "unavailable_reason": None,
            "artifacts": {
                "valuation_series": {
                    "schema_version": "cash_valuation_series.v1",
                    "path": str(valuation_path),
                    "manifest_path": str(valuation_manifest_path),
                    "sha256": valuation_hash,
                    "manifest_sha256": hashlib.sha256(
                        valuation_manifest_bytes
                    ).hexdigest(),
                    "row_count": "1",
                }
            },
        },
        expected_candidate_id=candidate_id,
        expected_request_id="request-1",
        expected_request_hash="a" * 64,
        expected_source_bundle_id="bundle-1",
        expected_source_content_hash="b" * 64,
    )
    stage_status = runtime._new_stage_status(run_id, "autorunner")  # noqa: SLF001

    payload = runtime._run_result_validation_stage(  # noqa: SLF001
        run_id=run_id,
        stage_status=stage_status,
        backtest_results={
            "result_type": "cash_ledger_only",
            "cash_ledger_result": ledger,
            "cash_valuation_result": valuation,
            "portfolio_results": [],
            "results": [],
        },
        emit=lambda _stage, _message: None,
    )

    assert payload["schema_version"] == "cash_ledger_validation.v1"
    assert payload["status"] == "valid"
    assert payload["performance_claims"] is False
    assert payload["candidate_id"] == candidate_id
    valuation_validation_path = (
        runtime.registry.build_run_paths(run_id)["snapshot_dir"]
        / "cash_valuation_validation.json"
    )
    valuation_validation = json.loads(valuation_validation_path.read_text(encoding="utf-8"))
    assert valuation_validation["schema_version"] == "cash_valuation_validation.v1"
    assert valuation_validation["status"] == "valid"
    assert valuation_validation["final_nav_atoms"] == "950000"
    assert valuation_validation["performance_claims"] is False
    assert valuation_validation["total_return_status"] == "unavailable"
    assert not (
        runtime.registry.build_run_paths(run_id)["snapshot_dir"]
        / "result_validation_report.json"
    ).exists()


def test_cash_ledger_validation_rejects_artifact_hash_mismatch(
    tmp_path: Path,
) -> None:
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult

    runtime = AppRuntimeService(tmp_path)
    candidate_id = "cash_v3_ordinary_request_atoms_probe:single_backtest:fixed"
    result = CashLedgerOnlyResult.from_rust_result(
        {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "status": "filled",
            "currency": "USD",
            "starting_cash_atoms": "1000000",
            "cash_atoms": "250000",
            "position_quantity_atoms": "7",
            "position_basis_atoms": "750000",
            "execution_source_row_id": "execution-row-1",
            "destination_row_id": "destination-row-1",
            "prior_capacity_source_row_id": "capacity-row-0",
            "prior_capacity_source_identity": "provider:fixture:volume",
            "performance_claims": False,
            "artifacts": {
                "financial_events": {
                    "schema_version": "cash_financial_events.v1",
                    "path": str(tmp_path / "missing-financial.parquet"),
                    "sha256": "c" * 64,
                    "row_count": 2,
                },
                "fill_lineage": {
                    "schema_version": "cash_fill_lineage.v1",
                    "path": str(tmp_path / "missing-lineage.parquet"),
                    "manifest_path": str(tmp_path / "missing-lineage.json"),
                    "sha256": "d" * 64,
                    "manifest_sha256": "e" * 64,
                    "financial_artifact_sha256": "c" * 64,
                    "row_count": 1,
                },
            },
        },
        expected_candidate_id=candidate_id,
    )

    with pytest.raises(ValueError, match="cash_ledger_artifact_invalid"):
        runtime._run_result_validation_stage(  # noqa: SLF001
            run_id="cash_ledger_invalid_artifact",
            stage_status=runtime._new_stage_status(
                "cash_ledger_invalid_artifact", "autorunner"
            ),
            backtest_results={
                "result_type": "cash_ledger_only",
                "cash_ledger_result": result,
                "portfolio_results": [],
                "results": [],
            },
            emit=lambda _stage, _message: None,
        )


def _no_trade_flat_valuation_fixture(tmp_path: Path):
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult, CashValuationResult
    from utils.filename_utils import artifact_run_id_from_canonical_id

    candidate_id = "cash_v3_no_entry_probe:single_backtest:fixed"
    run_id = artifact_run_id_from_canonical_id(candidate_id)
    series_path = tmp_path / "cash_valuation_series.v1.parquet"
    manifest_path = tmp_path / "cash_valuation_series.v1.manifest.json"
    dates = pd.date_range("2026-01-05", periods=5, freq="B")
    pd.DataFrame(
        {
            "stable_mark_event_id": [f"request-1::valuation_mark:{i}:close-{i}" for i in range(5)],
            "source_row_id": [f"close-{i}" for i in range(5)],
            "source_identity": ["provider:fixture:SPY:raw"] * 5,
            "event_time_ns": [str(int(item.timestamp() * 1_000_000_000)) for item in dates],
            "available_time_ns": [str(int(item.timestamp() * 1_000_000_000) + 1_000_000_000) for item in dates],
            "sequence_decimal": [str(i + 1) for i in range(5)],
            "mark_price_atoms": ["100000"] * 5,
            "cash_atoms": ["1000000"] * 5,
            "position_quantity_atoms": ["0"] * 5,
            "position_basis_atoms": ["0"] * 5,
            "entry_fee_pool_atoms": ["0"] * 5,
            "market_value_atoms": ["0"] * 5,
            "unrealized_atoms": ["0"] * 5,
            "nav_atoms": ["1000000"] * 5,
            "currency": ["USD"] * 5,
            "currency_source_identity": ["resolver:fixture:SPY:USD"] * 5,
            "price_scale": ["3"] * 5,
            "price_basis": ["raw_tradable"] * 5,
            "corporate_action_status": ["none"] * 5,
        }
    ).to_parquet(io_path(series_path), index=False)
    series_hash = hashlib.sha256(io_read_bytes(series_path)).hexdigest()
    manifest = {
        "schema_version": "cash_valuation_series.v1",
        "run_id": run_id,
        "candidate_id": candidate_id,
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "series_complete": True,
        "expected_mark_count": 5,
        "observed_mark_count": 5,
        "row_count": 5,
        "artifact_file_sha256": series_hash,
        "artifact_path": str(series_path),
    }
    manifest_bytes = json.dumps(manifest).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    ledger = CashLedgerOnlyResult.from_rust_result(
        {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "status": "no_trade",
            "currency": "USD",
            "starting_cash_atoms": "1000000",
            "cash_atoms": "1000000",
            "position_quantity_atoms": "0",
            "position_basis_atoms": "0",
            "performance_claims": False,
            "artifacts": {},
        },
        expected_candidate_id=candidate_id,
    )
    valuation = CashValuationResult.from_rust_result(
        {
            "schema_version": "cash_valuation_result.v1",
            "result_type": "cash_valuation",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "currency": "USD",
            "valuation_model_id": "sealed_raw_bar_close_r1",
            "nav_status": "available",
            "series_complete": True,
            "expected_mark_count": "5",
            "observed_mark_count": "5",
            "window_start": "2026-01-05",
            "window_end": "2026-01-09",
            "final_nav_atoms": "1000000",
            "terminal_position_open": False,
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "unavailable_reason": None,
            "artifacts": {
                "valuation_series": {
                    "schema_version": "cash_valuation_series.v1",
                    "path": str(series_path),
                    "manifest_path": str(manifest_path),
                    "sha256": series_hash,
                    "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                    "row_count": "5",
                }
            },
        },
        expected_candidate_id=candidate_id,
        expected_request_id="request-1",
        expected_request_hash="a" * 64,
        expected_source_bundle_id="bundle-1",
        expected_source_content_hash="b" * 64,
    )
    return ledger, valuation


def _no_trade_flat_engine_request(
    *,
    target_weight: object = 1,
    capability_schema: str | None = "cash_quantity_execution.v3",
) -> dict:
    request = {
        "schema_version": "engine_request.v2",
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "strategy": {
            "strategy_id": "cash_v3_no_entry_probe:single_backtest:fixed",
            "decision_plan": {"signals": {"target_weight": target_weight}},
        },
        "simulation": {
            "cash_quantity_capability": {
                "schema_version": capability_schema
            }
        },
        "workflow": {
            "window": {"start": "2026-01-05", "end": "2026-01-09"}
        },
    }
    if capability_schema is None:
        request["simulation"].pop("cash_quantity_capability")
    return request


def _validate_no_trade_flat_valuation(
    runtime, *, run_id, result, ledger_result, engine_request=None
):
    return runtime._validate_cash_valuation_result(  # noqa: SLF001
        run_id=run_id,
        result=result,
        ledger_result=ledger_result,
        engine_request=engine_request or _no_trade_flat_engine_request(),
        cash_runtime_reason="no_entry_signal",
        runner_bundle_id="bundle-1",
        runner_bundle_hash="b" * 64,
        source_bundle_id="bundle-1",
        source_content_hash="b" * 64,
    )


def test_cash_no_trade_flat_valuation_is_accepted_with_empty_financial_ledger(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    backtest_results = {
        "result_type": "cash_ledger_only",
        "cash_ledger_result": ledger,
        "cash_valuation_result": valuation,
        "_cash_runtime_reason": "no_entry_signal",
        "_market_data_bundle_hash": "b" * 64,
        "market_data_bundle_id": "bundle-1",
        "market_data_bundle_hash": "b" * 64,
        "portfolio_results": [],
        "results": [],
    }

    ledger_validation = runtime._run_result_validation_stage(  # noqa: SLF001
        run_id="cash_no_trade_flat_run",
        stage_status=runtime._new_stage_status(  # noqa: SLF001
            "cash_no_trade_flat_run", "autorunner"
        ),
        backtest_results=backtest_results,
        engine_request=_no_trade_flat_engine_request(),
        source_bundle_id="bundle-1",
        source_content_hash="b" * 64,
        emit=lambda _stage, _message: None,
    )
    runtime._write_backtest_result_index(  # noqa: SLF001
        "cash_no_trade_flat_run", backtest_results
    )

    valuation_validation_path = (
        runtime.registry.build_run_paths("cash_no_trade_flat_run")["snapshot_dir"]
        / "cash_valuation_validation.json"
    )
    valuation_validation = json.loads(
        valuation_validation_path.read_text(encoding="utf-8")
    )
    assert ledger_validation["status"] == "valid"
    assert ledger_validation["cash_ledger_status"] == "no_trade"
    assert ledger_validation["artifacts"] == []
    assert valuation_validation["status"] == "valid"
    assert valuation_validation["final_nav_atoms"] == "1000000"
    assert valuation_validation["artifacts"][0]["row_count"] == 5
    result_index = (
        runtime.registry.build_run_paths("cash_no_trade_flat_run")["snapshot_dir"]
        / "backtest_result_index.json"
    )
    index_payload = result_index.read_text(encoding="utf-8")
    assert "_cash_runtime_reason" not in index_payload
    assert "_market_data_bundle_hash" not in index_payload


@pytest.mark.parametrize(
    ("target_weight", "reason", "capability_schema"),
    [
        (0, "no_entry_signal", "cash_quantity_execution.v3"),
        (1, "quantity_tick_floor", "cash_quantity_execution.v3"),
        (1, None, "cash_quantity_execution.v3"),
        (True, "no_entry_signal", "cash_quantity_execution.v3"),
        (1, "no_entry_signal", "cash_quantity_execution.v2"),
        (1, "no_entry_signal", None),
    ],
)
def test_app_rejects_forged_no_trade_valuation_policy_attestation(
    tmp_path: Path,
    target_weight: object,
    reason: str | None,
    capability_schema: str | None,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)

    with pytest.raises(ValueError, match="no-trade policy attestation"):
        runtime._run_result_validation_stage(  # noqa: SLF001
            run_id="cash_no_trade_forged_policy",
            stage_status=runtime._new_stage_status(  # noqa: SLF001
                "cash_no_trade_forged_policy", "autorunner"
            ),
            backtest_results={
                "result_type": "cash_ledger_only",
                "cash_ledger_result": ledger,
                "cash_valuation_result": valuation,
                "_cash_runtime_reason": reason,
                "_market_data_bundle_hash": "b" * 64,
                "market_data_bundle_id": "bundle-1",
                "market_data_bundle_hash": "b" * 64,
                "portfolio_results": [],
                "results": [],
            },
            engine_request=_no_trade_flat_engine_request(
                target_weight=target_weight,
                capability_schema=capability_schema,
            ),
            source_bundle_id="bundle-1",
            source_content_hash="b" * 64,
            emit=lambda _stage, _message: None,
        )


def test_app_no_trade_valuation_requires_private_context_for_legacy_callers(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)

    with pytest.raises(ValueError, match="no-trade policy attestation"):
        runtime._run_result_validation_stage(  # noqa: SLF001
            run_id="cash_no_trade_missing_private_context",
            stage_status=runtime._new_stage_status(  # noqa: SLF001
                "cash_no_trade_missing_private_context", "autorunner"
            ),
            backtest_results={
                "result_type": "cash_ledger_only",
                "cash_ledger_result": ledger,
                "cash_valuation_result": valuation,
                "_cash_runtime_reason": "no_entry_signal",
                "_market_data_bundle_hash": "b" * 64,
                "market_data_bundle_id": "bundle-1",
                "portfolio_results": [],
                "results": [],
            },
            emit=lambda _stage, _message: None,
        )


@pytest.mark.parametrize(
    "mismatch",
    ["request_id", "request_hash", "bundle_id", "bundle_hash", "window"],
)
def test_app_rejects_no_trade_valuation_identity_mismatch(
    tmp_path: Path,
    mismatch: str,
) -> None:
    from dataclasses import replace

    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    request = _no_trade_flat_engine_request()
    results = {
        "result_type": "cash_ledger_only",
        "cash_ledger_result": ledger,
        "cash_valuation_result": valuation,
        "_cash_runtime_reason": "no_entry_signal",
        "_market_data_bundle_hash": "b" * 64,
        "market_data_bundle_id": "bundle-1",
        "market_data_bundle_hash": "b" * 64,
        "portfolio_results": [],
        "results": [],
    }
    if mismatch == "request_id":
        request["request_id"] = "other-request"
    elif mismatch == "request_hash":
        request["request_hash"] = "c" * 64
    elif mismatch == "bundle_id":
        results["market_data_bundle_id"] = "other-bundle"
    elif mismatch == "bundle_hash":
        results["_market_data_bundle_hash"] = "c" * 64
    else:
        results["cash_valuation_result"] = replace(
            valuation, window_end="2026-01-08"
        )

    with pytest.raises(ValueError, match="no-trade policy attestation"):
        runtime._run_result_validation_stage(  # noqa: SLF001
            run_id=f"cash_no_trade_identity_mismatch_{mismatch}",
            stage_status=runtime._new_stage_status(  # noqa: SLF001
                f"cash_no_trade_identity_mismatch_{mismatch}", "autorunner"
            ),
            backtest_results=results,
            engine_request=request,
            source_bundle_id="bundle-1",
            source_content_hash="b" * 64,
            emit=lambda _stage, _message: None,
        )


def _rewrite_flat_valuation_rows(valuation, mutate) -> object:
    from dataclasses import replace

    artifact = valuation.artifacts["valuation_series"]
    path = Path(artifact["path"])
    manifest_path = Path(artifact["manifest_path"])
    frame = pd.read_parquet(io_path(path))
    mutate(frame)
    frame.to_parquet(io_path(path), index=False)
    series_hash = hashlib.sha256(io_read_bytes(path)).hexdigest()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["artifact_file_sha256"] = series_hash
    manifest_bytes = json.dumps(manifest).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    updated_artifact = {
        **artifact,
        "sha256": series_hash,
        "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
    }
    return replace(valuation, artifacts={"valuation_series": updated_artifact})


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("position_basis_atoms", "1"),
        ("entry_fee_pool_atoms", "1"),
        ("market_value_atoms", "1"),
        ("unrealized_atoms", "1"),
        ("nav_atoms", "1000001"),
    ],
)
def test_cash_no_trade_flat_valuation_rejects_nonflat_accounting(
    tmp_path: Path,
    column: str,
    value: str,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    valuation = _rewrite_flat_valuation_rows(
        valuation, lambda frame: frame.__setitem__(column, value)
    )

    with pytest.raises(ValueError, match="exact accounting identity"):
        _validate_no_trade_flat_valuation(
            runtime,
            run_id="cash_no_trade_invalid_flat_run",
            result=valuation,
            ledger_result=ledger,
        )


def test_cash_no_trade_flat_valuation_rejects_missing_or_tampered_series(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    artifact = valuation.artifacts["valuation_series"]
    missing = replace(
        valuation,
        artifacts={
            "valuation_series": {
                **artifact,
                "path": str(tmp_path / "missing.parquet"),
            }
        },
    )
    with pytest.raises(ValueError, match="series path is unavailable"):
        _validate_no_trade_flat_valuation(
            runtime,
            run_id="cash_no_trade_missing_series",
            result=missing,
            ledger_result=ledger,
        )

    Path(artifact["path"]).write_bytes(b"tampered")
    with pytest.raises(ValueError, match="series hash differs"):
        _validate_no_trade_flat_valuation(
            runtime,
            run_id="cash_no_trade_tampered_series",
            result=valuation,
            ledger_result=ledger,
        )

    manifest_case = tmp_path / "manifest-case"
    manifest_case.mkdir()
    ledger, valuation = _no_trade_flat_valuation_fixture(manifest_case)
    manifest_artifact = valuation.artifacts["valuation_series"]
    manifest_path = Path(manifest_artifact["manifest_path"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["source_content_hash"] = "c" * 64
    manifest_bytes = json.dumps(manifest).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    from dataclasses import replace

    tampered_manifest = replace(
        valuation,
        artifacts={
            "valuation_series": {
                **manifest_artifact,
                "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            }
        },
    )
    with pytest.raises(ValueError, match="manifest provenance differs"):
        _validate_no_trade_flat_valuation(
            runtime,
            run_id="cash_no_trade_tampered_manifest",
            result=tampered_manifest,
            ledger_result=ledger,
        )


def test_cash_no_trade_flat_valuation_rejects_row_count_and_window_mismatch(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    artifact = valuation.artifacts["valuation_series"]
    wrong_count = replace(
        valuation,
        observed_mark_count="4",
        artifacts={
            "valuation_series": {**artifact, "row_count": "4"},
        },
    )
    with pytest.raises(ValueError, match="no-trade flat result is unsupported"):
        _validate_no_trade_flat_valuation(
            runtime,
            run_id="cash_no_trade_wrong_count",
            result=wrong_count,
            ledger_result=ledger,
        )

    window = replace(valuation, window_end="2026-01-08")
    window_request = _no_trade_flat_engine_request()
    window_request["workflow"]["window"]["end"] = "2026-01-08"
    with pytest.raises(ValueError, match="mark window differs"):
        _validate_no_trade_flat_valuation(
            runtime,
            run_id="cash_no_trade_wrong_window",
            result=window,
            ledger_result=ledger,
            engine_request=window_request,
        )


def test_cash_no_trade_flat_valuation_rejects_late_close_prefix(
    tmp_path: Path,
) -> None:
    from dataclasses import replace

    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    artifact = valuation.artifacts["valuation_series"]
    path = Path(artifact["path"])
    frame = pd.read_parquet(io_path(path)).iloc[:-1]
    frame.to_parquet(io_path(path), index=False)
    series_hash = hashlib.sha256(io_read_bytes(path)).hexdigest()
    manifest_path = Path(artifact["manifest_path"])
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest.update(
        artifact_file_sha256=series_hash,
        observed_mark_count=4,
        row_count=4,
    )
    manifest_bytes = json.dumps(manifest).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    prefix = replace(
        valuation,
        nav_status="unavailable",
        series_complete=False,
        observed_mark_count="4",
        final_nav_atoms=None,
        unavailable_reason="late_close_unavailable",
        artifacts={
            "valuation_series": {
                **artifact,
                "sha256": series_hash,
                "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                "row_count": "4",
            }
        },
    )

    with pytest.raises(ValueError, match="no-trade flat result is unsupported"):
        _validate_no_trade_flat_valuation(
            runtime,
            run_id="cash_no_trade_late_prefix",
            result=prefix,
            ledger_result=ledger,
        )


def test_cash_ledger_metrics_stage_is_explicitly_unavailable(tmp_path: Path) -> None:
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult

    runtime = AppRuntimeService(tmp_path)
    run_id = "cash_ledger_metrics_run"
    candidate_id = "cash_v3_ordinary_request_atoms_probe:single_backtest:fixed"
    result = CashLedgerOnlyResult.from_rust_result(
        {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "status": "no_trade",
            "currency": "USD",
            "starting_cash_atoms": "1000000",
            "cash_atoms": "1000000",
            "position_quantity_atoms": "0",
            "position_basis_atoms": "0",
            "performance_claims": False,
            "artifacts": {},
        },
        expected_candidate_id=candidate_id,
    )
    results = {"cash_ledger_result": result}
    stage_status = runtime._new_stage_status(run_id, "autorunner")  # noqa: SLF001

    summary = runtime._cash_ledger_metrics_unavailable(  # noqa: SLF001
        stage_status=stage_status,
        backtest_results=results,
        emit=lambda _stage, _message: None,
    )

    assert summary == {
        "executed": False,
        "status": "unavailable",
        "reason": "cash_ledger_only_no_performance",
        "performance_claims": False,
    }
    metrics_stage = next(
        item for item in stage_status["stages"] if item["stage"] == "metricstracker"
    )
    assert metrics_stage["status"] == "skipped"
    assert results["metrics_status"]["status"] == "unavailable"
    assert "metrics_matrix" not in results


def test_cash_ledger_index_and_package_publish_event_artifact_for_candidate(
    tmp_path: Path,
) -> None:
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult
    from backtester.BacktestResult_backtester import CashValuationResult
    from utils.filename_utils import artifact_run_id_from_canonical_id

    runtime = AppRuntimeService(tmp_path)
    run_id = "cash_ledger_package_run"
    candidate_id = "cash_v3_ordinary_request_atoms_probe:single_backtest:fixed"
    managed = (
        runtime.registry.build_run_paths(run_id)["snapshot_dir"]
        / "managed_artifacts"
        / "cash"
    )
    managed.mkdir(parents=True, exist_ok=True)
    financial_path = managed / "cash_financial_events.v1.parquet"
    financial_manifest_path = managed / "cash_financial_events.v1.manifest.json"
    lineage_path = managed / "cash_fill_lineage.v1.parquet"
    lineage_manifest_path = managed / "cash_fill_lineage.v1.manifest.json"
    pd.DataFrame(
        {
            "stable_event_id": ["event-1"],
            "event_order": [1],
            "fill_id": ["fill-1"],
            "event_kind": ["fill"],
            "effective_time_decimal": ["20260922100000000000"],
            "sequence_decimal": ["1"],
            "canonical_payload": [
                json.dumps(
                    {
                        "schema_version": "cash_financial_event.v1",
                        "event_id": "event-1",
                        "event_kind": "fill",
                        "fill_id": "fill-1",
                        "quantity_decimal": "1.000000000000",
                        "price_decimal": "10.000000000000",
                        "fee_decimal": "0.000000000000",
                        "cash_delta_decimal": "-10.000000000000",
                        "currency": "USD",
                    },
                    separators=(",", ":"),
                )
            ],
        }
    ).to_parquet(financial_path, index=False)
    financial_hash = hashlib.sha256(financial_path.read_bytes()).hexdigest()
    financial_manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "cash_financial_events.v1",
                "run_id": artifact_run_id_from_canonical_id(candidate_id),
                "candidate_id": candidate_id,
                "input_key": "b" * 64,
                "artifact_file_sha256": financial_hash,
                "row_count": 1,
            }
        ),
        encoding="utf-8",
    )
    pd.DataFrame(
        {
            "fill_id": ["fill-1"],
            "execution_source_row_id": ["source-1"],
            "destination_row_id": ["destination-1"],
            "prior_capacity_source_row_id": ["capacity-0"],
            "prior_capacity_source_identity": ["provider:fixture:volume"],
        }
    ).to_parquet(lineage_path, index=False)
    lineage_hash = hashlib.sha256(lineage_path.read_bytes()).hexdigest()
    lineage_manifest = {
        "schema_version": "cash_fill_lineage.v1",
        "run_id": artifact_run_id_from_canonical_id(candidate_id),
        "candidate_id": candidate_id,
        "financial_artifact_sha256": financial_hash,
        "artifact_file_sha256": lineage_hash,
        "row_count": 1,
    }
    lineage_manifest_bytes = json.dumps(lineage_manifest).encode("utf-8")
    lineage_manifest_path.write_bytes(lineage_manifest_bytes)
    ledger = CashLedgerOnlyResult.from_rust_result(
        {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "status": "filled",
            "currency": "USD",
            "starting_cash_atoms": "1000000",
            "cash_atoms": "250000",
            "position_quantity_atoms": "7",
            "position_basis_atoms": "750000",
            "execution_source_row_id": "source-1",
            "destination_row_id": "destination-1",
            "prior_capacity_source_row_id": "capacity-0",
            "prior_capacity_source_identity": "provider:fixture:volume",
            "performance_claims": False,
            "artifacts": {
                "financial_events": {
                    "schema_version": "cash_financial_events.v1",
                    "path": str(financial_path),
                    "manifest_path": str(financial_manifest_path),
                    "sha256": financial_hash,
                    "row_count": 1,
                },
                "fill_lineage": {
                    "schema_version": "cash_fill_lineage.v1",
                    "path": str(lineage_path),
                    "manifest_path": str(lineage_manifest_path),
                    "sha256": lineage_hash,
                    "manifest_sha256": hashlib.sha256(
                        lineage_manifest_bytes
                    ).hexdigest(),
                    "financial_artifact_sha256": financial_hash,
                    "row_count": 1,
                },
            },
        },
        expected_candidate_id=candidate_id,
    )
    long_dir = managed
    while len(str(long_dir / "cash_valuation_series.v1.parquet")) <= 280:
        long_dir = long_dir / f"long-path-segment-{len(long_dir.parts):02d}-0123456789"
    os.makedirs(io_path(long_dir), exist_ok=True)
    valuation_path = long_dir / "cash_valuation_series.v1.parquet"
    valuation_manifest_path = long_dir / "cash_valuation_series.v1.manifest.json"
    pd.DataFrame(
        {
            "stable_mark_event_id": ["request-1::valuation_mark:9:close-row"],
            "source_row_id": ["close-row"],
            "source_identity": ["provider:fixture:SNDK:raw"],
            "event_time_ns": ["1720209600000000000"],
            "available_time_ns": ["1720209601000000000"],
            "sequence_decimal": ["3"],
            "mark_price_atoms": ["100000"],
            "cash_atoms": ["250000"],
            "position_quantity_atoms": ["7"],
            "position_basis_atoms": ["750000"],
            "entry_fee_pool_atoms": ["0"],
            "market_value_atoms": ["700000"],
            "unrealized_atoms": ["-50000"],
            "nav_atoms": ["950000"],
            "currency": ["USD"],
            "currency_source_identity": ["resolver:fixture:SNDK:USD"],
            "price_scale": ["3"],
            "price_basis": ["raw_tradable"],
            "corporate_action_status": ["none"],
        }
    ).to_parquet(io_path(valuation_path), index=False)
    assert len(str(valuation_path)) > 260
    valuation_hash = hashlib.sha256(io_read_bytes(valuation_path)).hexdigest()
    valuation_manifest = {
        "schema_version": "cash_valuation_series.v1",
        "run_id": artifact_run_id_from_canonical_id(candidate_id),
        "candidate_id": candidate_id,
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "series_complete": True,
        "expected_mark_count": 1,
        "observed_mark_count": 1,
        "row_count": 1,
        "artifact_file_sha256": valuation_hash,
        "artifact_path": str(valuation_path),
    }
    valuation_manifest_bytes = json.dumps(valuation_manifest).encode("utf-8")
    with open(io_path(valuation_manifest_path), "wb") as handle:
        handle.write(valuation_manifest_bytes)
    valuation = CashValuationResult.from_rust_result(
        {
            "schema_version": "cash_valuation_result.v1",
            "result_type": "cash_valuation",
            "candidate_id": candidate_id,
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "currency": "USD",
            "valuation_model_id": "sealed_raw_bar_close_r1",
            "nav_status": "available",
            "series_complete": True,
            "expected_mark_count": "1",
            "observed_mark_count": "1",
            "window_start": "2026-09-01",
            "window_end": "2026-09-02",
            "final_nav_atoms": "950000",
            "terminal_position_open": True,
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "unavailable_reason": None,
            "artifacts": {
                "valuation_series": {
                    "schema_version": "cash_valuation_series.v1",
                    "path": str(valuation_path),
                    "manifest_path": str(valuation_manifest_path),
                    "sha256": valuation_hash,
                    "manifest_sha256": hashlib.sha256(
                        valuation_manifest_bytes
                    ).hexdigest(),
                    "row_count": "1",
                }
            },
        },
        expected_candidate_id=candidate_id,
        expected_request_id="request-1",
        expected_request_hash="a" * 64,
        expected_source_bundle_id="bundle-1",
        expected_source_content_hash="b" * 64,
    )
    backtest_results = {
        "result_type": "cash_ledger_only",
        "cash_ledger_result": ledger,
        "cash_valuation_result": valuation,
        "results": [],
        "portfolio_results": [],
    }

    runtime._write_backtest_result_index(run_id, backtest_results)  # noqa: SLF001
    artifacts = runtime._collect_autorunner_artifacts(  # noqa: SLF001
        backtest_results=backtest_results, metrics_summary=None, stat_summary=None
    )
    cash_artifact_hashes = {
        path: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in (
            financial_path,
            financial_manifest_path,
            lineage_path,
            lineage_manifest_path,
        )
    }
    config_file = tmp_path / "cash-ledger-config.json"
    config_file.write_text("{}", encoding="utf-8")
    config_data = SimpleNamespace(
        raw_config={}, dataloader_config={}, backtester_config={}, wfa_config={}
    )
    artifacts = runtime._normalize_managed_artifact_names(  # noqa: SLF001
        run_id=run_id,
        module="autorunner",
        config_file=config_file,
        config_data=config_data,
        artifacts=artifacts,
    )
    assert financial_path in artifacts
    assert financial_manifest_path not in artifacts
    assert lineage_path in artifacts
    assert lineage_manifest_path in artifacts
    assert {
        path: hashlib.sha256(path.read_bytes()).hexdigest()
        for path in cash_artifact_hashes
    } == cash_artifact_hashes
    manifest = runtime._build_artifact_manifest(run_id, artifacts)  # noqa: SLF001
    runtime._publish_result_package(  # noqa: SLF001
        run_id=run_id,
        workflow="backtest",
        artifacts=artifacts,
        backtest_results=backtest_results,
        artifact_manifest=manifest,
    )

    index = json.loads(
        (runtime.registry.resolve_run_paths(run_id)["snapshot_dir"]
         / "backtest_result_index.json").read_text(encoding="utf-8")
    )
    assert index["backtests"][0]["result_type"] == "cash_ledger_only"
    assert index["backtests"][0]["cash_valuation"]["nav_status"] == "available"
    assert index["backtests"][0]["cash_valuation"]["performance_claims"] is False
    record, resolved = runtime.registry.result_packages.require_candidate_artifact(
        run_id, candidate_id, ("cash_financial_events.v1",)
    )
    assert resolved == financial_path.resolve()
    assert record["candidate_id"] == candidate_id
    lineage_manifest_record, lineage_manifest_resolved = (
        runtime.registry.result_packages.require_candidate_artifact(
            run_id, candidate_id, ("cash_fill_lineage_manifest.v1",)
        )
    )
    assert lineage_manifest_resolved == lineage_manifest_path.resolve()
    assert lineage_manifest_record["candidate_id"] == candidate_id
    committed_package = runtime.registry.result_packages.load_committed(run_id)
    financial_manifest_relative = financial_manifest_path.resolve().relative_to(
        runtime.registry.app_paths["root"].resolve()
    ).as_posix()
    assert all(
        artifact["relative_path"] != financial_manifest_relative
        for artifact in committed_package["artifacts"]
    )
    valuation_record, valuation_resolved = runtime.registry.result_packages.require_candidate_artifact(
        run_id, candidate_id, ("cash_valuation_series.v1",)
    )
    assert valuation_resolved == valuation_path.resolve()
    assert valuation_record["candidate_id"] == candidate_id
    manifest_record, manifest_resolved = runtime.registry.result_packages.require_candidate_artifact(
        run_id, candidate_id, ("cash_valuation_series_manifest.v1",)
    )
    assert manifest_resolved == valuation_manifest_path.resolve()
    assert manifest_record["candidate_id"] == candidate_id
    summary_record, summary_resolved = runtime.registry.result_packages.require_candidate_artifact(
        run_id, candidate_id, ("cash_valuation_result.v1",)
    )
    assert summary_record["candidate_id"] == candidate_id
    summary = json.loads(summary_resolved.read_text(encoding="utf-8"))
    assert summary["schema_version"] == "cash_valuation_result.v1"
    assert summary["candidate_id"] == candidate_id
    assert summary["request_id"] == valuation.request_id
    assert summary["request_hash"] == valuation.request_hash
    assert summary["source_bundle_id"] == valuation.source_bundle_id
    assert summary["source_content_hash"] == valuation.source_content_hash
    assert summary["nav_status"] == "available"
    assert summary["window_start"] == valuation.window_start
    assert summary["window_end"] == valuation.window_end
    assert summary["final_nav_atoms"] == "950000"
    assert summary["unavailable_reason"] is None
    summary_manifest_record, summary_manifest_path = runtime.registry.result_packages.require_candidate_artifact(
        run_id, candidate_id, ("cash_valuation_result_manifest.v1",)
    )
    assert summary_manifest_record["candidate_id"] == candidate_id
    summary_manifest = json.loads(summary_manifest_path.read_text(encoding="utf-8"))
    assert summary_manifest["candidate_id"] == candidate_id
    assert summary_manifest["summary_sha256"] == summary_record["content_hash"]
    assert summary_manifest["source_content_hash"] == valuation.source_content_hash
    from dataclasses import replace

    unavailable = replace(
        valuation,
        nav_status="unavailable",
        series_complete=False,
        expected_mark_count="2",
        observed_mark_count="1",
        final_nav_atoms=None,
        unavailable_reason="required_mark_unavailable",
    )
    unavailable_paths = runtime._write_cash_valuation_summary_artifacts(  # noqa: SLF001
        "cash_ledger_unavailable_summary_run", unavailable
    )
    unavailable_summary = json.loads(
        Path(unavailable_paths["summary_path"]).read_text(encoding="utf-8")
    )
    unavailable_manifest = json.loads(
        Path(unavailable_paths["manifest_path"]).read_text(encoding="utf-8")
    )
    assert unavailable_summary["nav_status"] == "unavailable"
    assert unavailable_summary["final_nav_atoms"] is None
    assert unavailable_manifest["final_nav_atoms"] is None
    assert unavailable_manifest["unavailable_reason"] == "required_mark_unavailable"
    from app.runtime.result_package import ResultPackageError

    with pytest.raises(ResultPackageError, match="candidate_not_published"):
        runtime.registry.result_packages.require_candidate_artifact(
            run_id, f"{candidate_id}:other", ("cash_valuation_result.v1",)
        )
    summary_resolved.write_bytes(summary_resolved.read_bytes() + b" ")
    with pytest.raises(ResultPackageError, match="artifact_size|artifact_hash"):
        runtime.registry.result_packages.verify_artifact_path(run_id, summary_resolved)
    from app.api.cash_financial_detail_contract import CashFinancialDetailContractService

    detail = CashFinancialDetailContractService(runtime.registry).load_page(
        run_id, candidate_id, page_size=50
    )
    assert detail["rows"]["fills"][0]["fill_id"] == "fill-1"
    assert detail["rows"]["fills"][0]["execution_source_row_id"] == "source-1"
    assert detail["rows"]["fills"][0]["destination_row_id"] == "destination-1"
    assert detail["rows"]["fills"][0]["prior_capacity_source_row_id"] == "capacity-0"


@pytest.mark.parametrize("result_shape", ["scalar", "single", "matrix", "profile"])
def test_result_validation_hands_off_one_authoritative_canonical_bundle(
    tmp_path: Path,
    result_shape: str,
) -> None:
    from backtester.RuntimeContracts_backtester import build_canonical_result_bundle

    runtime = AppRuntimeService(tmp_path)
    run_id = f"authoritative-{result_shape}"
    paths = runtime.registry.build_run_paths(run_id)
    paths["snapshot_dir"].mkdir(parents=True, exist_ok=True)
    equity_path = paths["snapshot_dir"] / f"{result_shape}-equity.parquet"
    pd.DataFrame({"Equity_value": [100.0]}).to_parquet(equity_path, index=False)
    report = _valid_result_report(
        result_hash=hashlib.sha256(result_shape.encode("utf-8")).hexdigest()
    )
    candidate = {
        "strategy_id": f"candidate-{result_shape}",
        "run_validation": {"result_validation": report},
    }
    valid_bundle = build_canonical_result_bundle(
        run_id=run_id,
        candidates=[candidate],
        table_paths={"execution_equity_curve": str(equity_path)},
        artifact_paths=[str(equity_path)],
        result_table_kernel="rust_accounting_result_tables.v1",
    )
    valid_path = paths["snapshot_dir"] / "valid-canonical.json"
    valid_path.write_text(json.dumps(valid_bundle), encoding="utf-8")
    empty_bundle = build_canonical_result_bundle(
        run_id=run_id,
        candidates=[candidate],
        table_paths={},
        artifact_paths=[],
        result_table_kernel="rust_accounting_result_tables.v1",
    )
    empty_path = paths["snapshot_dir"] / "engine-metadata.json"
    empty_path.write_text(json.dumps(empty_bundle), encoding="utf-8")
    backtest_results = {
        "portfolio_results": [
            SimpleNamespace(
                validation_report={"result_validation": report},
            )
        ],
        "exported_files": [str(empty_path), str(valid_path)],
    }

    runtime._run_result_validation_stage(  # noqa: SLF001
        run_id=run_id,
        stage_status=runtime._new_stage_status(run_id, "autorunner"),  # noqa: SLF001
        backtest_results=backtest_results,
        emit=lambda _stage, _message: None,
    )

    assert backtest_results["validated_canonical_bundle_path"] == str(
        valid_path.resolve()
    )


def test_empty_dataloader_health_does_not_report_zero_missing_ratio(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)

    health = runtime._build_dataloader_health(  # noqa: SLF001
        run_id="empty_data",
        dataloader_config={},
        data=pd.DataFrame(),
        primary_artifact=None,
    )
    lineage = runtime._lineage_audit(  # noqa: SLF001
        pd.DataFrame(),
        health,
    )

    assert health["missing_ratio"] is None
    assert lineage["missing_ratio"] is None


def test_metricstracker_stage_is_mandatory(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    stage_status = runtime._new_stage_status("metrics_run", "autorunner")  # noqa: SLF001
    emitted = []

    class SuccessfulMetricsRunner:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def run(self, *_args: object, **_kwargs: object) -> dict:
            return {
                "enabled": True,
                "executed": True,
                "success": 1,
                "failed": 0,
                "tasks": [],
            }

    monkeypatch.setattr(
        "app.runtime.run_orchestration._autorunner_metrics_runner_cls",
        lambda: SuccessfulMetricsRunner,
    )

    summary = runtime._run_metrics_stage(  # noqa: SLF001
        stage_status,
        {},
        {"enable_metrics_analysis": True},
        lambda stage, message: emitted.append((stage, message)),
    )

    metrics_stage = next(
        item for item in stage_status["stages"] if item["stage"] == "metricstracker"
    )
    assert metrics_stage["optional"] is False
    assert metrics_stage["status"] == "completed"
    assert summary["success"] == 1
    assert emitted[-1][0] == "metricstracker"


def test_metricstracker_stage_fails_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    stage_status = runtime._new_stage_status("metrics_run", "autorunner")  # noqa: SLF001
    exact_error = (
        "canonical equity curve is missing required Time column; candidate_id="
        + ("x" * 300)
    )

    class FailedMetricsRunner:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def run(self, *_args: object, **_kwargs: object) -> dict:
            return {
                "enabled": True,
                "executed": True,
                "success": 0,
                "failed": 1,
                "tasks": [
                    {
                        "status": "failed",
                        "error": exact_error,
                    }
                ],
            }

    monkeypatch.setattr(
        "app.runtime.run_orchestration._autorunner_metrics_runner_cls",
        lambda: FailedMetricsRunner,
    )

    with pytest.raises(RuntimeError, match="missing required Time column") as exc_info:
        runtime._run_metrics_stage(  # noqa: SLF001
            stage_status,
            {},
            {"enable_metrics_analysis": True},
            lambda _stage, _message: None,
        )

    assert exact_error in str(exc_info.value)

    metrics_stage = next(
        item for item in stage_status["stages"] if item["stage"] == "metricstracker"
    )
    assert metrics_stage["optional"] is False
    assert metrics_stage["status"] == "failed"


def test_result_validation_stage_taxonomy_keeps_wfa_as_optional_workflow(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    autorunner = runtime._new_stage_status("autorunner", "autorunner")  # noqa: SLF001
    wfa = runtime._new_stage_status("wfa", VALIDATION_WORKFLOW_CANONICAL)  # noqa: SLF001

    autorunner_valid = next(
        item for item in autorunner["stages"] if item["stage"] == "valid"
    )
    wfa_valid = next(item for item in wfa["stages"] if item["stage"] == "valid")
    assert autorunner_valid == {
        "stage": "valid",
        "status": "pending",
        "optional": False,
        "message": None,
    }
    assert wfa_valid["status"] == "skipped"
    assert (
        next(
            item
            for item in wfa["stages"]
            if item["stage"] == VALIDATION_WORKFLOW_CANONICAL
        )["status"]
        == "pending"
    )


def test_app_registry_cleanup_removes_screenshot_bundle_with_run(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    run_id = "cleanup_with_screenshots"
    paths = registry.build_run_paths(run_id)
    registry.write_registry_entry(
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "completed",
            "created_at": "2026-07-18T00:00:00+08:00",
        }
    )
    registry.write_stage_status(run_id, {"run_id": run_id, "status": "completed"})
    registry.write_artifact_manifest(run_id, {"run_id": run_id, "status": "completed"})
    registry.write_snapshot_file(
        run_id, "strategy_run.json", {"schema_version": "strategy_run"}
    )
    (paths["chart_payload_dir"] / "payload.json").write_text("{}", encoding="utf-8")
    (paths["ai_review_dir"] / "ai_review_pack.json").write_text("{}", encoding="utf-8")
    capture_dir = paths["screenshot_dir"] / "capture"
    capture_dir.mkdir(parents=True)
    (capture_dir / "equity_curve.png").write_bytes(b"png")

    removed = set(registry.delete_run_artifacts(run_id))

    for key in (
        "run_registry",
        "artifact_manifest",
        "stage_status",
        "snapshot_dir",
        "chart_payload_dir",
        "ai_review_dir",
        "screenshot_dir",
    ):
        assert str(paths[key]) in removed
        assert not paths[key].exists()
    assert registry.list_runs() == []


def test_app_registry_closes_interrupted_runs(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    run_id = "stale_running"
    stage_status = {
        "run_id": run_id,
        "module": VALIDATION_WORKFLOW_CANONICAL,
        "status": "running",
        "current_stage": "config_validation",
        "stages": [
            {
                "stage": "config_validation",
                "status": "pending",
                "optional": False,
                "message": None,
            },
            {
                "stage": VALIDATION_WORKFLOW_CANONICAL,
                "status": "pending",
                "optional": False,
                "message": None,
            },
        ],
    }
    registry.write_stage_status(run_id, stage_status)
    registry._write_json(
        registry.resolve_run_paths(run_id)["run_registry"],
        {
            "run_id": run_id,
            "module": VALIDATION_WORKFLOW_CANONICAL,
            "entrypoint": "app-run-center",
            "status": "running",
            "created_at": "2000-06-24T12:00:00+08:00",
            "completed_at": None,
            "error_count": 0,
        }
    )

    closed = registry.fail_interrupted_runs(
        completed_at="2026-06-24T12:05:00+08:00",
        message="interrupted",
    )

    assert closed == 1
    assert registry.load_registry_entry(run_id)["status"] == "failed"
    assert registry.list_runs()[0]["status"] == "failed"
    updated_stage = registry.load_stage_status(run_id)
    assert updated_stage["status"] == "failed"
    assert updated_stage["stages"][0]["status"] == "failed"
    assert updated_stage["stages"][0]["message"] == "interrupted"


def test_app_registry_cleanup_skips_current_session_and_direct_runtime(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    keep_ids = ["same_session_run", "direct_runtime_run"]
    for run_id in keep_ids:
        registry.write_stage_status(
            run_id,
            {
                "run_id": run_id,
                "module": "autorunner",
                "status": "running",
                "current_stage": "backtester",
                "stages": [
                    {
                        "stage": "config_validation",
                        "status": "completed",
                        "optional": False,
                        "message": "ok",
                    },
                    {
                        "stage": "backtester",
                        "status": "running",
                        "optional": False,
                        "message": "still computing",
                    },
                ],
            },
        )

    registry.write_registry_entry(
        {
            "run_id": "same_session_run",
            "module": "autorunner",
            "entrypoint": "app-run-center",
            "owner_type": "app_server",
            "server_session_id": "app-current",
            "status": "running",
            "created_at": "2026-07-02T00:00:00+08:00",
            "completed_at": None,
            "error_count": 0,
        }
    )
    registry.write_registry_entry(
        {
            "run_id": "direct_runtime_run",
            "module": "autorunner",
            "entrypoint": "runtime-direct",
            "owner_type": "direct_runtime",
            "server_session_id": None,
            "status": "running",
            "created_at": "2026-07-02T00:00:00+08:00",
            "completed_at": None,
            "error_count": 0,
        }
    )

    closed = registry.fail_interrupted_runs(
        completed_at="2026-07-02T00:05:00+08:00",
        message="interrupted",
        current_server_session_id="app-current",
    )

    assert closed == 0
    assert registry.load_registry_entry("same_session_run")["status"] == "running"
    assert registry.load_registry_entry("direct_runtime_run")["status"] == "running"


def test_app_runtime_lists_workspace_configs() -> None:
    runtime = AppRuntimeService(REPO_ROOT)

    run_configs = runtime.list_run_configs()
    wfa_configs = runtime.list_wfa_configs()
    statanalyser_configs = runtime.list_statanalyser_configs()

    assert run_configs
    assert wfa_configs
    assert statanalyser_configs == []
    assert all(item["value"].endswith(".json") for item in run_configs)
    assert all(item["value"].endswith(".json") for item in wfa_configs)
    assert not any(
        item["value"].endswith(
            "strategy-run-btcusdt-binance-daily-dual-ma-example.json"
        )
        for item in run_configs
    )
    assert any(
        item["value"].endswith(
            "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
        )
        for item in run_configs
    )
    assert any(
        item["value"].endswith(
            "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json"
        )
        for item in run_configs
    )
    assert any(
        item["value"].endswith(
            "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json"
        )
        for item in run_configs
    )
    assert any(
        item["value"].endswith("wfa-run-qqq-yfinance-daily-sma-cross-example.json")
        for item in wfa_configs
    )
    assert any(
        item["value"].endswith(
            "wfa-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json"
        )
        for item in wfa_configs
    )
    assert any(
        item["value"].endswith(
            "wfa-run-btcusdt-binance-monthly-nth-weekday-same-session-example.json"
        )
        for item in wfa_configs
    )
    assert any(
        item["value"].endswith(
            "wfa-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-example.json"
        )
        for item in wfa_configs
    )


def test_app_runtime_rejects_corrupt_workspace_config(tmp_path: Path) -> None:
    runtime = AppRuntimeService(tmp_path)
    config_dir = tmp_path / "workspace" / "runs"
    config_dir.mkdir(parents=True, exist_ok=True)
    (config_dir / "broken.json").write_text("{bad json", encoding="utf-8")

    with pytest.raises(ValueError, match="broken.json"):
        runtime._list_configs(config_dir, "autorunner")  # noqa: SLF001


def test_app_runtime_rejects_non_object_workspace_config(tmp_path: Path) -> None:
    runtime = AppRuntimeService(tmp_path)
    config_dir = tmp_path / "workspace" / "runs"
    config_dir.mkdir(parents=True, exist_ok=True)
    (config_dir / "array.json").write_text("[]", encoding="utf-8")

    with pytest.raises(ValueError, match="JSON object"):
        runtime._list_configs(config_dir, "autorunner")  # noqa: SLF001


def test_app_runtime_rejects_corrupt_config_metadata(tmp_path: Path) -> None:
    config_path = tmp_path / "broken.json"
    config_path.write_text("{bad json", encoding="utf-8")

    with pytest.raises(ValueError, match="broken.json"):
        AppRuntimeService._load_app_config_metadata(config_path)  # noqa: SLF001


def test_app_runtime_reads_authoritative_examples_without_workspace_copies(
    tmp_path: Path,
) -> None:
    import shutil

    repo = tmp_path / "repo"
    examples = repo / "backtester" / "contracts" / "strategy" / "examples"
    examples.mkdir(parents=True)
    expected_runs = [
        "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json",
        "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json",
        "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json",
        "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json",
        "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json",
        "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",
        "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
        "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json",
        "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json",
        "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json",
        "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json",
    ]
    from app.runtime.runtime import INCLUDED_STRATEGY_EXAMPLE_FILENAMES

    assert set(expected_runs) == set(INCLUDED_STRATEGY_EXAMPLE_FILENAMES)
    assert len(INCLUDED_STRATEGY_EXAMPLE_FILENAMES) == 11
    public_examples = REPO_ROOT / "backtester" / "contracts" / "strategy" / "examples"
    assert len(list(public_examples.glob("strategy-run-*.json"))) == 11
    assert "11 個公開內建回測範例" in (REPO_ROOT / "README.md").read_text(
        encoding="utf-8"
    )
    assert "11 selectable built-in backtest examples" in (REPO_ROOT / "README.en.md").read_text(
        encoding="utf-8"
    )
    expected_wfas = sorted(path.name for path in public_examples.glob("wfa-run-*.json"))
    assert len(expected_wfas) == 11
    for filename in [*expected_runs, *expected_wfas]:
        shutil.copy2(
            REPO_ROOT / "backtester" / "contracts" / "strategy" / "examples" / filename,
            examples / filename,
        )

    runtime = AppRuntimeService(repo)

    run_configs = runtime.list_run_configs()
    wfa_configs = runtime.list_wfa_configs()
    for directory, expected, entries in (
        ("runs", expected_runs, run_configs), ("wfa", expected_wfas, wfa_configs)
    ):
        assert {Path(item["value"]).resolve() for item in entries} == {
            (examples / filename).resolve() for filename in expected
        }
        assert all(item["catalog_kind"] == "builtin" for item in entries)
        assert not list((repo / "workspace" / directory).glob("*.json"))


def test_app_runtime_compiles_single_strategy_run_to_engine_request() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    runtime = AppRuntimeService(REPO_ROOT)
    config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal",
            "workflow_id": "single_backtest",
        },
        "data": _typed_daily_data(
            "file",
            file_path="tests/fixtures/smoke/price_data_ma_cross.csv",
            date_column="Time",
            price_column="Close",
        ),
        "universe": {"symbols": ["TEST"]},
        "computed_fields": [],
        "signals": {
            "entry": {"field": "close", "op": "gt", "value": 0},
            "exit": {"field": "close", "op": "lt", "value": 0},
        },
        "allocation": {},
        "fill_model": {},
        "risk": {},
        "parameter_domains": {},
        "outputs": {},
        "metadata": {"strategy_id": "single_primary_probe"},
    }

    request = build_engine_request(config)

    assert request["schema_version"] == "engine_request.v2"
    assert request["strategy"]["strategy_mode_id"] == "multi_asset_portfolio"
    assert request["strategy"]["strategy_profile_id"] == "selection_timing_portfolio"
    assert request["data_requirements"]["provider"] == "file"
    assert request["data_requirements"]["symbols"] == ["TEST"]
    assert "MarketDataBundle dataloader" in runtime._data_request_profile(config)  # pylint: disable=protected-access


def test_app_runtime_compiles_multi_strategy_run_to_same_engine_request() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    path = (
        REPO_ROOT
        / "backtester"
        / "contracts"
        / "strategy"
        / "examples"
        / "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json"
    )
    config = json.loads(path.read_text(encoding="utf-8"))

    request = build_engine_request(config)

    assert request["schema_version"] == "engine_request.v2"
    assert request["strategy"]["strategy_mode_id"] == "multi_asset_portfolio"
    assert request["strategy"]["strategy_profile_id"] == "rotation_portfolio"
    assert request["data_requirements"]["symbols"] == ["VOO", "GLD"]
    assert request["workflow"]["run_scope"] == "single"


def test_app_runtime_routes_unified_selection_profile_through_bundle_dataloader() -> (
    None
):
    runtime = AppRuntimeService(REPO_ROOT)
    config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal",
            "workflow_id": "single_backtest",
        },
        "data": _typed_daily_data("yfinance", start_date="2020-01-01"),
        "universe": {"symbols": ["QQQ"]},
    }

    profile = runtime._data_request_profile(config)  # pylint: disable=protected-access

    assert "MarketDataBundle dataloader" in profile
    assert "provider=yfinance" in profile


def test_app_runtime_rejects_legacy_frequency_before_engine_request() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "workflow_id": "single_backtest",
        },
        "data": {"provider": "yfinance", "frequency": "5m", "start_date": "2020-01-01"},
        "universe": {"symbols": ["VOO", "GLD"]},
        "computed_fields": [],
        "selection": {},
        "allocation": {"method": "equal_weight", "position_limit": 1.0},
        "rebalance": {"trigger": {"op": "calendar.every_session"}},
        "fill_model": {
            "timing": "signal_close_for_next_bar",
            "price": "close_to_close",
        },
        "risk": {
            "max_positions": 1,
            "max_gross_exposure": 1.0,
            "long_short": "long_only",
        },
        "parameter_domains": {},
        "outputs": {"equity_curve": True},
        "metadata": {"strategy_id": "subdaily_app_runtime_probe"},
    }

    with pytest.raises(ValueError, match="legacy frequency fields"):
        build_engine_request(config)


def test_app_runtime_backtest_stage_message_describes_candidate_work() -> None:
    config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal",
        },
        "parameter_domains": {
            "short_ma": {"type": "range", "start": 10, "end": 20, "step": 5},
            "long_ma": {"values": [100, 120]},
        },
    }

    message = AppRuntimeService._running_stage_message("Running backtest", config)  # pylint: disable=protected-access

    assert "provider market data" not in message
    assert "Rust selected-candidate evaluation" in message
    assert "6 parameter candidates" in message
    assert "building selected result artifacts" in message


def test_app_runtime_counts_large_parameter_matrix_candidates() -> None:
    config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "workflow_id": "parameter_matrix",
        },
        "parameter_domains": {
            "fast_window": {"type": "range", "start": 10, "end": 35, "step": 1},
            "slow_window": {"type": "range", "start": 100, "end": 200, "step": 10},
        },
    }

    count = AppRuntimeService._parameter_candidate_count(config)  # pylint: disable=protected-access

    assert count == 286


def test_app_runtime_wfa_stage_message_uses_sampled_candidate_budget() -> None:
    config = {
        "strategy_run_config": {
            "schema_version": "strategy_run",
            "platform": {
                "strategy_mode_id": "multi_asset_portfolio",
                "strategy_profile_id": "selection_timing_portfolio",
                "strategy_preset_id": "single_asset_signal",
                "workflow_id": "parameter_matrix",
            },
            "parameter_domains": {
                "short_ma": {"type": "range", "start": 20, "end": 100, "step": 10},
                "long_ma": {"type": "range", "start": 120, "end": 300, "step": 10},
            },
        },
        "optimizer": {"candidate_limit": 60},
    }

    message = AppRuntimeService._running_stage_message("Running WFA", config)  # pylint: disable=protected-access

    assert "60 parameter candidates" in message
    assert "171 parameter candidates" not in message


def test_app_runtime_default_init_does_not_close_live_runs(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    run_id = "live_run"
    registry.write_registry_entry(
        {
            "run_id": run_id,
            "module": "autorunner",
            "entrypoint": "app-run-center",
            "status": "running",
            "created_at": "2026-07-01T12:00:00+08:00",
            "completed_at": None,
            "error_count": 0,
        }
    )
    registry.write_stage_status(
        run_id,
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "running",
            "current_stage": "backtester",
            "stages": [
                {
                    "stage": "config_validation",
                    "status": "completed",
                    "optional": False,
                    "message": "ok",
                },
                {
                    "stage": "dataloader",
                    "status": "completed",
                    "optional": False,
                    "message": "ok",
                },
                {
                    "stage": "backtester",
                    "status": "running",
                    "optional": False,
                    "message": "still computing",
                },
            ],
        },
    )

    AppRuntimeService(tmp_path)

    assert registry.load_registry_entry(run_id)["status"] == "running"
    assert registry.load_stage_status(run_id)["status"] == "running"


def test_app_runtime_base_registry_marks_app_server_ownership(tmp_path: Path) -> None:
    runtime = AppRuntimeService(tmp_path, app_server_session_id="app-session")

    payload = runtime._base_registry(  # pylint: disable=protected-access
        run_id="owned_run",
        module="autorunner",
        entrypoint="app-run-center",
        status="running",
    )

    assert payload["owner_type"] == "app_server"
    assert payload["server_session_id"] == "app-session"


def test_app_runtime_writes_portfolio_matrix_summary_artifact(tmp_path: Path) -> None:
    runtime = AppRuntimeService(tmp_path)
    path = runtime._write_portfolio_matrix_summary(  # pylint: disable=protected-access
        "matrix_summary_run",
        {
            "portfolio_matrix_summary": {
                "schema_version": "portfolio_matrix_summary.v1",
                "variant_count": 2,
                "row_count": 2,
                "retained_result_count": 2,
                "compact_result_count": 0,
                "coverage": "all_candidates",
                "rows": [
                    {
                        "backtest_id": "matrix_probe:parameter_matrix:candidate_1",
                        "strategy_id": "matrix_probe:parameter_matrix:candidate_1",
                        "semantic_combo": {"short_ma": "20", "long_ma": "100"},
                        "total_return": 0.01,
                    }
                ],
            }
        },
    )

    assert path is not None
    assert path.name == "portfolio_matrix_summary.json"
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert payload["run_id"] == "matrix_summary_run"
    assert payload["row_count"] == 2
    manifest = runtime._build_artifact_manifest("matrix_summary_run", [path])  # pylint: disable=protected-access
    assert manifest["artifacts"][0]["artifact_type"] == "portfolio_matrix_summary_json"


def test_app_runtime_classifies_shortened_portfolio_artifacts(tmp_path: Path) -> None:
    runtime = AppRuntimeService(tmp_path)
    portfolio_dir = tmp_path / "managed_artifacts" / "portfolio"
    metrics_dir = tmp_path / "managed_artifacts" / "metricstracker"
    portfolio_dir.mkdir(parents=True, exist_ok=True)
    metrics_dir.mkdir(parents=True, exist_ok=True)

    summary = portfolio_dir / "backtest_demo_portfolio_matrix_summary_ab12cd.json"
    portfolio_metadata = portfolio_dir / "backtest_demo_portfolio-metadata_ab12cd.json"
    metrics_metadata = metrics_dir / "backtest_demo_portfolio-metadata_ab12cd.json"

    assert runtime._classify_artifact(summary)[0] == "portfolio_matrix_summary_json"  # pylint: disable=protected-access
    assert (
        runtime._classify_artifact(portfolio_metadata)[0] == "portfolio_metadata_json"
    )  # pylint: disable=protected-access
    assert runtime._classify_artifact(metrics_metadata)[0] != "portfolio_metadata_json"  # pylint: disable=protected-access


def test_data_lineage_manifest_hashes_local_file_source(tmp_path: Path) -> None:
    runtime = AppRuntimeService(tmp_path)
    data_path = tmp_path / "workspace" / "datasets" / "prices.csv"
    data_path.parent.mkdir(parents=True, exist_ok=True)
    data_path.write_text(
        "Time,Close\n2026-01-01,100\n2026-01-02,101\n", encoding="utf-8"
    )
    data = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-01-01", "2026-01-02"]),
            "Close": [100.0, 101.0],
        }
    )

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_local",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "file",
            source="file",
            symbols=["TEST"],
            file_config={"file_path": "workspace/datasets/prices.csv"},
        ),
        data=data,
        raw_config={
            "data": _typed_daily_data(
                "file",
                file_path="workspace/datasets/prices.csv",
            ),
            "universe": {"symbols": ["TEST"], "universe_policy": "fixed_symbols"},
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["lineage_status"] == "partial"
    assert manifest["coverage_level"] == "run"
    source = manifest["input_sources"][0]
    assert source["source_type"] == "file"
    assert source["content_hash"]
    assert (
        source["uri_or_path"] == "workspace\\datasets\\prices.csv"
        or source["uri_or_path"] == "workspace/datasets/prices.csv"
    )
    assert source["actual_start"].startswith("2026-01-01")
    assert manifest["audit"]["row_count"] == 2
    assert manifest["validity_flags"]["survivorship_known"] is False
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "high"
    assert (
        "Configured universe symbols may be a current/static list with survivorship bias."
        in manifest["lineage_claims"]["unknown"]
    )


def test_data_lineage_manifest_keeps_provider_source_partial() -> None:
    runtime = AppRuntimeService(REPO_ROOT)
    data = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-01-01", "2026-01-02"]),
            "Close": [100.0, 101.0],
        }
    )

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_provider",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["QQQ"],
        ),
        data=data,
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {"symbols": ["QQQ"]},
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["lineage_status"] == "partial"
    assert manifest["input_sources"][0]["source_type"] == "provider"
    assert manifest["input_sources"][0]["content_hash"] is None
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "high"
    assert (
        "Provider content hash is not available."
        in manifest["lineage_claims"]["unknown"]
    )


def test_data_lineage_manifest_writes_consumed_provider_snapshot(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    data = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-01-01", "2026-01-02"]),
            "Close": [100.0, 101.0],
        }
    )

    manifest = runtime._write_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_snapshot",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["QQQ"],
        ),
        data=data,
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {"symbols": ["QQQ"]},
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    snapshot = manifest["consumed_data_snapshot"]
    assert snapshot["status"] == "captured"
    assert snapshot["format"] == "parquet"
    assert snapshot["content_hash"].startswith("sha256:")
    assert (tmp_path / snapshot["path"]).is_file()
    assert manifest["input_sources"][0]["content_hash"] == snapshot["content_hash"]
    assert manifest["input_sources"][0]["cache"]["status"] == "captured"
    assert (
        "Provider content hash is not available."
        not in manifest["lineage_claims"]["unknown"]
    )


def test_consumed_data_snapshot_has_no_csv_fallback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    data = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-01-01"]),
            "Close": [100.0],
        }
    )

    def fail_parquet(*_args: object, **_kwargs: object) -> None:
        raise RuntimeError("parquet unavailable")

    monkeypatch.setattr(data, "to_parquet", fail_parquet)

    with pytest.raises(RuntimeError, match="parquet unavailable"):
        runtime._write_consumed_data_snapshot("snapshot_failure", data)  # noqa: SLF001

    snapshot_dir = runtime.registry.build_run_paths("snapshot_failure")["snapshot_dir"]
    assert not (snapshot_dir / "consumed_market_data.csv").exists()


def test_data_lineage_manifest_point_in_time_universe_sets_low_survivorship_risk(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(REPO_ROOT)
    constituents_path = tmp_path / "historical_constituents.csv"
    constituents_path.write_text(
        "symbol,effective_start,effective_end\nAAA,2019-01-01,\nBBB,2019-01-01,\n",
        encoding="utf-8",
    )
    data = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-01-01", "2026-01-02"]),
            "Close": [100.0, 101.0],
        }
    )

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_pit",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["AAA", "BBB"],
        ),
        data=data,
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {
                "symbols": ["AAA", "BBB"],
                "universe_policy": "point_in_time_snapshot",
                "historical_constituents_path": str(constituents_path),
                "as_of_date": "2020-01-01",
                "delisted_policy": "include_when_historically_tradable",
            },
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["validity_flags"]["point_in_time_known"] is True
    assert manifest["validity_flags"]["survivorship_known"] is True
    assert (
        manifest["universe_provenance"]["source_type"]
        == "historical_universe_constituents"
    )
    assert manifest["universe_provenance"]["point_in_time_constituents"] is True
    assert (
        manifest["universe_provenance"]["constituents_validation"]["status"] == "valid"
    )
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "low"


def test_data_lineage_manifest_snapshot_date_only_constituents_require_exact_as_of(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(REPO_ROOT)
    constituents_path = tmp_path / "historical_constituents.csv"
    constituents_path.write_text(
        "symbol,snapshot_date\nAAA,2019-01-01\nBBB,2019-01-01\n",
        encoding="utf-8",
    )
    data = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-01-01", "2026-01-02"]),
            "Close": [100.0, 101.0],
        }
    )

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_stale_snapshot_constituents",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["AAA", "BBB"],
        ),
        data=data,
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {
                "symbols": ["AAA", "BBB"],
                "universe_policy": "point_in_time_snapshot",
                "historical_constituents_path": str(constituents_path),
                "as_of_date": "2020-01-01",
                "delisted_policy": "include_when_historically_tradable",
            },
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    validation = manifest["universe_provenance"]["constituents_validation"]
    assert manifest["validity_flags"]["point_in_time_known"] is False
    assert manifest["validity_flags"]["survivorship_known"] is False
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "medium"
    assert validation["status"] == "invalid"
    assert (
        "historical_constituents_exact_as_of_snapshot_missing" in validation["errors"]
    )
    assert (
        "historical_constituents_content_validation_failed"
        in manifest["audit"]["warnings"]
    )


def test_data_lineage_manifest_current_provider_source_cannot_prove_survivorship() -> (
    None
):
    runtime = AppRuntimeService(REPO_ROOT)
    data = pd.DataFrame(
        {
            "Time": pd.to_datetime(["2026-01-01", "2026-01-02"]),
            "Close": [100.0, 101.0],
        }
    )

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_current_provider",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["AAA"],
        ),
        data=data,
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {
                "symbols": ["AAA"],
                "universe_policy": "point_in_time_snapshot",
                "source_type": "current_provider_list",
                "source": "sp500",
                "as_of_date": "2020-01-01",
                "delisted_policy": "include_when_historically_tradable",
            },
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["validity_flags"]["point_in_time_known"] is False
    assert manifest["validity_flags"]["survivorship_known"] is False
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "medium"
    assert (
        "current_or_static_universe_source_not_point_in_time"
        in manifest["audit"]["warnings"]
    )


def test_data_lineage_manifest_factor_audit_blocks_unproven_pit_factor() -> None:
    runtime = AppRuntimeService(REPO_ROOT)

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_factor_audit",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["AAA"],
        ),
        data=pd.DataFrame({"Time": pd.to_datetime(["2026-01-01"]), "Close": [100.0]}),
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {"symbols": ["AAA"]},
            "factor_pipeline": {
                "schema_version": "factor_pipeline.v1",
                "data_requirements": {"point_in_time_required": True},
                "construction": [{"name": "value", "op": "factor.book_to_market"}],
            },
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["factor_feature_audit"]["status"] == "invalid"
    assert manifest["validity_flags"]["feature_lag_verified"] is False
    assert (
        "factor_point_in_time_metadata_missing"
        in manifest["factor_feature_audit"]["errors"]
    )
    assert (
        "Factor point-in-time metadata or feature lag audit is not valid."
        in manifest["lineage_claims"]["unknown"]
    )


def test_data_lineage_manifest_fixed_source_type_cannot_prove_survivorship() -> None:
    runtime = AppRuntimeService(REPO_ROOT)

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_fixed_source_type",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["AAA"],
        ),
        data=pd.DataFrame({"Time": pd.to_datetime(["2026-01-01"]), "Close": [100.0]}),
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {
                "symbols": ["AAA"],
                "universe_policy": "point_in_time_snapshot",
                "source_type": "fixed_symbols",
                "historical_constituents_path": "workspace/universe/current_symbols.parquet",
                "as_of_date": "2020-01-01",
                "delisted_policy": "include_when_historically_tradable",
            },
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["validity_flags"]["survivorship_known"] is False
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "medium"
    assert (
        "current_or_static_universe_source_not_point_in_time"
        in manifest["audit"]["warnings"]
    )


def test_data_lineage_manifest_historical_constituents_path_requires_as_of_date() -> (
    None
):
    runtime = AppRuntimeService(REPO_ROOT)

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_missing_as_of",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["AAA"],
        ),
        data=pd.DataFrame({"Time": pd.to_datetime(["2026-01-01"]), "Close": [100.0]}),
        raw_config={
            "data": _typed_daily_data("yfinance"),
            "universe": {
                "symbols": ["AAA"],
                "universe_policy": "point_in_time_snapshot",
                "historical_constituents_path": "workspace/universe/historical_constituents.parquet",
                "delisted_policy": "include_when_historically_tradable",
            },
            "fill_model": {"timing": "next_bar_after_signal"},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["validity_flags"]["point_in_time_known"] is False
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "medium"
    assert (
        "point_in_time_universe_claim_missing_as_of_date"
        in manifest["audit"]["warnings"]
    )


def test_data_lineage_manifest_internal_strategy_loader_is_partial() -> None:
    runtime = AppRuntimeService(REPO_ROOT)

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_internal",
        module="autorunner",
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="strategy_run_market_data",
            symbols=["VOO", "GLD"],
        ),
        data=pd.DataFrame(),
        raw_config={
            "schema_version": "strategy_run",
            "data": _typed_daily_data("yfinance"),
            "universe": {"symbols": ["VOO", "GLD"]},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
    )

    assert manifest["lineage_status"] == "partial"
    assert manifest["input_sources"][0]["source_type"] == "generated"
    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "high"
    assert (
        "Internal market loader did not expose a consumed data content snapshot."
        in manifest["lineage_claims"]["unknown"]
    )


def test_data_lineage_manifest_captures_wfa_windows() -> None:
    runtime = AppRuntimeService(REPO_ROOT)
    selected = pd.DataFrame(
        [
            {
                "window_id": 1,
                "train_start": pd.Timestamp("2020-01-01"),
                "train_end": pd.Timestamp("2020-06-30"),
                "test_start": pd.Timestamp("2020-07-01"),
                "test_end": pd.Timestamp("2020-12-31"),
            }
        ]
    )

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_wfa",
        module=VALIDATION_WORKFLOW_CANONICAL,
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["QQQ"],
        ),
        data=pd.DataFrame({"Time": pd.to_datetime(["2020-01-01"])}),
        raw_config={
            "schema_version": "wfa_run",
            "data": _typed_daily_data("yfinance"),
            "universe": {"symbols": ["QQQ"]},
        },
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
        wfa_results={"selected_optimum": selected},
    )

    assert manifest["coverage_level"] == "window"
    assert manifest["windows"][0]["window_id"] == 1
    assert manifest["windows"][0]["train_start"].startswith("2020-01-01")
    assert manifest["universe_provenance"]["window_count"] == 1
    assert (
        manifest["windows"][0]["universe_provenance"]["survivorship_bias_risk"]
        == "high"
    )
    assert (
        "wfa_windows_use_run_level_universe_without_point_in_time_constituents"
        in manifest["audit"]["warnings"]
    )


def test_data_lineage_manifest_wfa_uses_referenced_strategy_universe(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    strategy_path = tmp_path / "workspace" / "runs" / "strategy_run.json"
    wfa_path = tmp_path / "workspace" / "wfa" / "wfa_run.json"
    constituents_path = (
        tmp_path / "workspace" / "universe" / "historical_constituents.csv"
    )
    strategy_path.parent.mkdir(parents=True, exist_ok=True)
    wfa_path.parent.mkdir(parents=True, exist_ok=True)
    constituents_path.parent.mkdir(parents=True, exist_ok=True)
    constituents_path.write_text(
        "symbol,effective_start,effective_end\nAAA,2019-01-01,\nBBB,2019-01-01,\n",
        encoding="utf-8",
    )
    strategy_path.write_text(
        json.dumps(
            {
                "schema_version": "strategy_run",
                "platform": {
                    "strategy_mode_id": "multi_asset_portfolio",
                    "workflow_id": "single_backtest",
                },
                "data": _typed_daily_data("yfinance"),
                "universe": {
                    "symbols": ["AAA", "BBB"],
                    "universe_policy": "point_in_time_snapshot",
                    "historical_constituents_path": "workspace/universe/historical_constituents.csv",
                    "as_of_date": "2020-01-01",
                    "delisted_policy": "include_when_historically_tradable",
                },
                "computed_fields": [],
                "selection": {},
                "allocation": {},
                "rebalance": {},
                "fill_model": {"timing": "next_bar_after_signal"},
                "risk": {},
                "parameter_domains": {},
                "outputs": {},
            }
        ),
        encoding="utf-8",
    )
    raw_wfa = {
        "schema_version": "wfa_run",
        "strategy_run_path": "workspace/runs/strategy_run.json",
        "platform": {"workflow_id": "rolling_validation"},
    }
    wfa_path.write_text(json.dumps(raw_wfa), encoding="utf-8")
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
    frozen_strategy = normalize_strategy_run_config(json.loads(strategy_path.read_bytes()))
    lineage_raw_config = runtime._lineage_raw_config_with_embedded_strategy_run(  # pylint: disable=protected-access
        raw_wfa,
        frozen_strategy,
    )
    selected = pd.DataFrame(
        [
            {
                "window_id": 1,
                "train_start": pd.Timestamp("2020-01-01"),
                "train_end": pd.Timestamp("2020-06-30"),
                "test_start": pd.Timestamp("2020-07-01"),
                "test_end": pd.Timestamp("2020-12-31"),
            }
        ]
    )

    manifest = runtime._build_data_lineage_manifest(  # pylint: disable=protected-access
        run_id="lineage_wfa_strategy_ref",
        module=VALIDATION_WORKFLOW_CANONICAL,
        dataloader_config=_typed_dataloader(
            "yfinance",
            source="multi_asset",
            symbols=["AAA", "BBB"],
        ),
        data=pd.DataFrame({"Time": pd.to_datetime(["2020-01-01"])}),
        raw_config=lineage_raw_config,
        primary_artifact=None,
        dataloader_health={"missing_ratio": 0.0, "warnings": [], "errors": []},
        wfa_results={"selected_optimum": selected},
    )

    assert manifest["universe_provenance"]["survivorship_bias_risk"] == "low"
    assert manifest["validity_flags"]["survivorship_known"] is True
    assert manifest["windows"][0]["symbols"] == ["AAA", "BBB"]
    assert (
        manifest["windows"][0]["universe_provenance"]["survivorship_bias_risk"] == "low"
    )


@pytest.mark.parametrize("verified", [True, False])
def test_failed_committed_run_preserves_lineage_bytes(tmp_path, monkeypatch, verified):
    runtime = AppRuntimeService(tmp_path)
    run_id = "committed_failure"
    paths = runtime.registry.build_run_paths(run_id)
    paths["snapshot_dir"].mkdir(parents=True, exist_ok=True)
    lineage = paths["data_lineage_manifest"]
    lineage.write_text('{"lineage_status":"complete"}', encoding="utf-8")
    before = lineage.read_bytes()
    commit = runtime.registry.result_packages.commit_path(run_id)
    commit.parent.mkdir(parents=True, exist_ok=True)
    commit.write_text('{}', encoding="utf-8")
    def verify(*_):
        if not verified:
            raise ValueError("committed lineage mismatch")
    monkeypatch.setattr(runtime.registry.result_packages, "verify_artifact_path", verify)
    registry = runtime._base_registry(run_id=run_id, module="autorunner", entrypoint="test", status="running")
    registry["lineage_status"] = "complete"
    stages = runtime._new_stage_status(run_id, "autorunner")
    runtime._fail_run(run_id=run_id, registry_payload=registry, stage_status=stages, stage_name="app_export", message="export failed")
    saved = runtime.registry.load_registry_entry(run_id)
    assert lineage.read_bytes() == before
    assert saved["lineage_status"] == ("complete" if verified else "unknown")
    assert saved["failure"]["message"] == "export failed"
    if not verified:
        assert any("lineage" in warning.lower() for warning in saved["warnings"])


def test_failed_run_writes_unknown_data_lineage_manifest(tmp_path: Path) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "failed_lineage"
    paths = runtime.registry.build_run_paths(run_id)
    registry_payload = runtime._base_registry(  # pylint: disable=protected-access
        run_id=run_id,
        module="autorunner",
        entrypoint="test",
        status="running",
    )
    registry_payload["config_snapshot_dir"] = str(paths["snapshot_dir"])
    registry_payload["artifact_manifest_path"] = str(paths["artifact_manifest"])
    registry_payload["dataloader_health_path"] = str(paths["dataloader_health"])
    registry_payload["data_lineage_manifest_path"] = str(paths["data_lineage_manifest"])
    stage_status = runtime._new_stage_status(run_id, "autorunner")  # pylint: disable=protected-access

    result = runtime._fail_run(  # pylint: disable=protected-access
        run_id=run_id,
        registry_payload=registry_payload,
        stage_status=stage_status,
        stage_name="config_validation",
        message="validation failed",
    )

    lineage = json.loads(paths["data_lineage_manifest"].read_text(encoding="utf-8"))
    registry_entry = runtime.registry.load_registry_entry(run_id)
    assert lineage["lineage_status"] == "unknown"
    assert registry_entry["lineage_status"] == "unknown"
    assert result["failure"]["stage"] == "config_validation"
    assert result["failure"]["message"] == "validation failed"
    assert registry_entry["failure"]["message"] == "validation failed"


def test_failed_run_projects_structured_data_error_for_frontend_and_ai(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "failed_data_contract"
    registry_payload = runtime._base_registry(  # pylint: disable=protected-access
        run_id=run_id,
        module="autorunner",
        entrypoint="test",
        status="running",
    )
    stage_status = runtime._new_stage_status(run_id, "autorunner")  # pylint: disable=protected-access
    error = MarketDataContractError(
        "missing_bar",
        "binance bars are incomplete",
        provider="binance",
        details={"missing_bar_count": 1},
    )

    result = runtime._fail_run(  # pylint: disable=protected-access
        run_id=run_id,
        registry_payload=registry_payload,
        stage_status=stage_status,
        stage_name="dataloader",
        message=f"dataloader failed: {error}",
        failure=error.to_payload(),
    )

    registry_entry = runtime.registry.load_registry_entry(run_id)
    written_stage = runtime.registry.load_stage_status(run_id)
    failed_stage = next(
        item for item in written_stage["stages"] if item["stage"] == "dataloader"
    )
    assert result["failure"]["error_code"] == "missing_bar"
    assert registry_entry["failure"]["provider"] == "binance"
    assert failed_stage["failure"]["details"]["missing_bar_count"] == 1


def test_run_orchestration_keeps_typed_artifact_handoff_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The front-facing run failure must retain locator code, stage and substage."""
    runtime = AppRuntimeService(tmp_path)
    run_id = "typed-artifact-handoff"
    config_path = (
        REPO_ROOT
        / "tests" / "fixtures" / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    )
    monkeypatch.setattr(runtime, "_new_run_id", lambda: run_id)

    class _FakeBundle:
        content_hash = "a" * 64

        def __init__(self) -> None:
            self.manifest_path = tmp_path / "bundle" / "manifest.json"
            self.manifest_path.parent.mkdir(parents=True)
            self.manifest_path.write_text("{}", encoding="utf-8")

        def read_manifest(self) -> dict[str, object]:
            return {
                "schema_version": "market_data_bundle.v3",
                "bundle_id": "bundle-typed-failure",
                "tables": [],
            }

        @staticmethod
        def primary_frame(*, financial_window: object) -> pd.DataFrame:
            return pd.DataFrame({"Time": pd.to_datetime(["2026-01-01"])})

    class _FakeLoader:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def load_market_data_bundle(
            self, *_args: object, **_kwargs: object
        ) -> _FakeBundle:
            return _FakeBundle()

    class _TypedFailureRunner:
        def __init__(self, logger: object) -> None:
            self.logger = logger

        def run_backtest(self, *_args: object, **_kwargs: object) -> None:
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch",
                "Rust shared result locator candidate identity is invalid",
            )

    monkeypatch.setattr(
        orchestration,
        "_autorunner_data_loader_cls",
        lambda: _FakeLoader,
    )
    monkeypatch.setattr(
        orchestration,
        "_autorunner_backtest_runner_cls",
        lambda: _TypedFailureRunner,
    )

    result = runtime.run_autorunner_config(str(config_path), lambda *_args: None)
    registry_entry = runtime.registry.load_registry_entry(run_id)
    written_stage = runtime.registry.load_stage_status(run_id)
    failed_stage = next(
        item for item in written_stage["stages"] if item["stage"] == "backtester"
    )

    for failure in (
        result["failure"],
        registry_entry["failure"],
        failed_stage["failure"],
    ):
        assert failure["error_code"] == "artifact_identity_mismatch"
        assert failure["stage"] == "backtester"
        assert failure["details"]["substage"] == "artifact_handoff"


def test_app_export_reads_json_artifacts_through_fail_closed_reader(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    artifact = tmp_path / "artifact.json"
    artifact.write_text(
        '{"schema_version":"canonical_result_bundle.v1"}', encoding="utf-8"
    )

    assert runtime._read_json_artifact(artifact) == {  # noqa: SLF001
        "schema_version": "canonical_result_bundle.v1"
    }

    artifact.write_text("not-json", encoding="utf-8")
    with pytest.raises(ValueError, match="Unable to read JSON artifact"):
        runtime._read_json_artifact(artifact)  # noqa: SLF001


def test_app_runtime_has_no_calls_to_retired_load_json_helper() -> None:
    source = (REPO_ROOT / "app" / "runtime" / "runtime.py").read_text(encoding="utf-8")

    assert "self._load_json(" not in source


def test_app_export_accepts_empty_optional_benchmark_series(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runtime = AppRuntimeService(tmp_path)
    metrics_dir = tmp_path / "metricstracker"
    metrics_dir.mkdir()
    metrics_path = metrics_dir / "backtest_test_metrics.parquet"
    pd.DataFrame(
        {
            "Backtest_id": [
                "allocation:single_backtest:fixed",
                "allocation:single_backtest:fixed",
            ],
            "Time": ["2026-01-01", "2026-01-02"],
            "Equity_value": [100.0, 101.0],
            "BAH_Equity": [None, None],
        }
    ).to_parquet(metrics_path, index=False)
    canonical_path = tmp_path / "canonical_result_bundle.json"
    canonical_path.write_text(
        json.dumps(
            {
                "schema_version": "canonical_result_bundle.v1",
                "validation": {"status": "valid"},
                "result_hashes": ["a" * 64],
            }
        ),
        encoding="utf-8",
    )

    def fake_plot_bundle(request: dict, **_kwargs: object) -> dict:
        assert [item["series_id"] for item in request["series"]] == [
            "allocation:single_backtest:fixed"
        ]
        return {"schema_version": "PlotBundle.v1", **request}

    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_plot_bundle_via_cli",
        fake_plot_bundle,
    )

    artifacts = runtime._write_backtest_chart_payloads(  # noqa: SLF001
        "optional_benchmark",
        [metrics_path, canonical_path],
    )

    assert len(artifacts) == 1


def test_completion_detail_materialization_generates_one_fixed_detail_only() -> None:
    runtime = object.__new__(AppRuntimeService)
    calls: list[dict[str, object]] = []
    runtime._write_backtest_detail_payloads = (  # type: ignore[attr-defined]
        lambda run_id, artifacts, *, target_backtest_id=None: calls.append(
            {
                "run_id": run_id,
                "artifacts": artifacts,
                "target_backtest_id": target_backtest_id,
            }
        )
        or [{"artifact_type": "backtest_detail_bundle_json"}]
    )

    result = runtime._completion_backtest_detail_artifacts(  # type: ignore[attr-defined]
        "run-fixed",
        [Path("artifact.parquet")],
        {
            "Backtest_id": "allocation:single_backtest:fixed",
            "portfolio_matrix_summary": {"variant_count": 1},
        },
        {"platform": {"workflow_id": "single_backtest"}},
        SimpleNamespace(backtester_config={}),
    )

    assert result == [{"artifact_type": "backtest_detail_bundle_json"}]
    assert calls == [
        {
            "run_id": "run-fixed",
            "artifacts": [Path("artifact.parquet")],
            "target_backtest_id": "allocation:single_backtest:fixed",
        }
    ]


def test_completion_detail_materialization_skips_parameter_matrix_fanout() -> None:
    runtime = object.__new__(AppRuntimeService)
    runtime._write_backtest_detail_payloads = (  # type: ignore[attr-defined]
        lambda *_args, **_kwargs: pytest.fail("matrix completion must not fan out")
    )

    result = runtime._completion_backtest_detail_artifacts(  # type: ignore[attr-defined]
        "run-matrix",
        [Path("artifact.parquet")],
        {
            "Backtest_id": "candidate-1",
            "portfolio_matrix_summary": {"variant_count": 400},
        },
        {"platform": {"workflow_id": "parameter_matrix"}},
        SimpleNamespace(backtester_config={}),
    )

    assert result == []


def test_intraday_chart_uses_execution_equity_instead_of_session_close_curve(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "intraday_equity"
    runtime.registry.write_registry_entry(
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "completed",
            "execution_bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "minute",
            },
        }
    )
    metrics_dir = tmp_path / "metricstracker"
    metrics_dir.mkdir()
    metrics_path = metrics_dir / "intraday_metrics.parquet"
    pd.DataFrame(
        {
            "Backtest_id": [
                "strategy:single_backtest:fixed",
                "strategy:single_backtest:fixed",
            ],
            "Time": ["2026-01-01", "2026-01-02"],
            "Equity_value": [100.0, 102.0],
        }
    ).to_parquet(metrics_path, index=False)
    execution_path = tmp_path / "intraday_execution_equity_curve.parquet"
    pd.DataFrame(
        {
            "Backtest_id": ["strategy:single_backtest:fixed"] * 3,
            "Time": [
                "2026-01-01T00:01:00Z",
                "2026-01-01T00:02:00Z",
                "2026-01-01T00:03:00Z",
            ],
            "Session_label": ["2026-01-01"] * 3,
            "Equity_value": [100.0, 99.0, 101.0],
        }
    ).to_parquet(execution_path, index=False)
    canonical_path = tmp_path / "canonical_result_bundle.json"
    canonical_path.write_text(
        json.dumps(
            {
                "schema_version": "canonical_result_bundle.v1",
                "validation": {"status": "valid"},
                "result_hashes": ["a" * 64],
            }
        ),
        encoding="utf-8",
    )

    def fake_plot_bundle(request: dict, **_kwargs: object) -> dict:
        strategy = next(
            item
            for item in request["series"]
            if item["series_id"] == "strategy:single_backtest:fixed"
        )
        assert strategy["x"] == [
            "2026-01-01T00:01:00Z",
            "2026-01-01T00:02:00Z",
            "2026-01-01T00:03:00Z",
        ]
        assert strategy["y"] == [100.0, 99.0, 101.0]
        assert str(execution_path) in request["artifact_source_refs"]
        return {"schema_version": "PlotBundle.v1", **request}

    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_plot_bundle_via_cli",
        fake_plot_bundle,
    )

    artifacts = runtime._write_backtest_chart_payloads(  # noqa: SLF001
        run_id,
        [metrics_path, execution_path, canonical_path],
    )

    assert len(artifacts) == 1


def test_canonical_execution_equity_filename_remains_classifiable(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    artifact_type, required_pages, optional = runtime._classify_artifact(
        Path(
            "backtest_20260729_BTCUSDT_SMA-10-20_cross_single_"
            "portfolio-execution-equity_btcusdt_execution_equity_curve_abc123.parquet"
        )
    )

    assert artifact_type == "portfolio_execution_equity_curve_parquet"
    assert required_pages == ["metrics_explorer", "results_library"]
    assert optional is False


def test_intraday_backtest_detail_selects_execution_equity_artifact(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "intraday_detail"
    runtime.registry.write_registry_entry(
        {
            "run_id": run_id,
            "module": "autorunner",
            "status": "completed",
            "execution_bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "minute",
            },
        }
    )
    session_equity = tmp_path / "strategy_equity_curve.parquet"
    execution_equity = tmp_path / "strategy_execution_equity_curve.parquet"
    session_equity.touch()
    execution_equity.touch()

    selected = runtime._portfolio_detail_equity_artifact(  # noqa: SLF001
        run_id,
        [session_equity, execution_equity],
    )

    assert selected == execution_equity


def test_detail_metrics_matrix_carries_rust_sortino_into_portfolio_contract() -> None:
    metrics = AppRuntimeService._detail_metrics_matrix(
        {
            "Sortino": 1.25,
            "Total_return": 0.10,
            "Annualized_return (CAGR)": 0.05,
            "Sharpe": 0.75,
            "Max_drawdown": -0.08,
            "Trade_count": 4,
        },
        {
            "total_return": 0.10,
            "cagr": 0.05,
            "sharpe": 0.75,
            "max_drawdown": -0.08,
            "trade_count": 4,
        },
    )

    assert metrics["sortino"] == pytest.approx(1.25)


def test_cash_series_manifest_package_schema_is_stable_for_short_paths(
    tmp_path: Path,
) -> None:
    manifest_path = tmp_path / "cash_valuation_series.v1.manifest.json"
    manifest_path.write_text(
        json.dumps({"schema_version": "cash_valuation_series.v1"}),
        encoding="utf-8",
    )

    schema = AppRuntimeService._result_artifact_schema(  # noqa: SLF001
        manifest_path,
        "cash_valuation_series_manifest.v1",
    )

    assert schema == "cash_valuation_series_manifest.v1"


@pytest.fixture
def saved_reporting_fixture(tmp_path, monkeypatch):
    from backtester.RuntimeContracts_backtester import build_canonical_result_bundle
    from app.runtime import artifact_store
    runtime = AppRuntimeService(tmp_path)
    run_id = "saved-report"
    root = runtime.registry.build_run_paths(run_id)["snapshot_dir"]
    portfolio = root / "managed_artifacts" / "portfolio"
    portfolio.mkdir(parents=True)
    table = portfolio / "execution_equity_curve.parquet"
    pd.DataFrame({"Equity_value": [100.0, 101.0]}).to_parquet(table, index=False)
    report = _valid_result_report()
    candidate = {"strategy_id": "candidate-1", "run_validation": {"result_validation": report}}
    canonical = build_canonical_result_bundle(
        run_id=run_id, candidates=[candidate], table_paths={"execution_equity_curve": str(table)},
        artifact_paths=[str(table)], result_table_kernel="rust_arrow_parquet_bundle.v1",
    )
    runtime.registry.write_snapshot_file(run_id, "canonical_result_bundle.json", canonical)
    runtime.registry.write_snapshot_file(run_id, "result_validation_report.json", {
        "status": "valid", "validated_results": 1, "reports": [report],
    })
    summary = {"run_id": run_id, "candidate_count": 1,
               "rows": [{"backtest_id": "candidate-1", "result_validation": report}],
               "shared_artifact_metadata": {}}
    (portfolio / "portfolio_matrix_summary.json").write_text(json.dumps(summary))
    # Index validation has its own integrity suite; isolate the prior byte receipt here.
    monkeypatch.setattr(artifact_store, "load_candidate_detail_index", lambda *a, **k: {
        "index_path": str(table), "table_paths": {"execution_equity_curve": [str(table)]},
    })
    receipt = {"run_id": run_id, "bundle_hash": canonical["bundle_hash"],
               "canonical_candidate_count": 1, "validation_status": "valid",
               "validated_results": 1, "hashes_match_validation_report": True,
               "finalized_parquet_footers_readable": [{"path": str(table), "rows": 2,
                   "sha256": hashlib.sha256(table.read_bytes()).hexdigest()}]}
    return runtime, run_id, receipt, table


def test_saved_reporting_context_keeps_financial_bytes_and_no_finance_objects(saved_reporting_fixture):
    runtime, run_id, receipt, table = saved_reporting_fixture
    before = table.read_bytes()
    context = runtime._load_saved_autorunner_reporting_context(run_id, financial_integrity_receipt=receipt)
    assert table.read_bytes() == before
    assert context["financial_paths"] == [table.resolve()]
    assert "portfolio_results" not in context["backtest_results"]
    assert context["backtest_results"]["portfolio_matrix_summary"]["candidate_count"] == 1


@pytest.mark.parametrize("damage", [None, "sha", "outside", "existing_corrupt"])
def test_saved_reporting_context_trusted_managed_authority(saved_reporting_fixture, tmp_path, damage):
    runtime, run_id, receipt, table = saved_reporting_fixture
    root = runtime.registry.resolve_run_paths(run_id)["snapshot_dir"]
    original = root / "canonical_result_bundle.json"
    authority = table.parent / "native_authority.json"
    original.replace(authority)
    receipt["canonical_path"] = str(authority)
    receipt["canonical_sha256"] = hashlib.sha256(authority.read_bytes()).hexdigest()
    if damage == "sha":
        receipt["canonical_sha256"] = "0" * 64
    elif damage == "outside":
        outside = tmp_path / "outside-authority.json"
        outside.write_bytes(authority.read_bytes())
        receipt["canonical_path"] = str(outside)
    elif damage == "existing_corrupt":
        original.write_text("{}")
    if damage:
        with pytest.raises(ValueError):
            runtime._load_saved_autorunner_reporting_context(run_id, financial_integrity_receipt=receipt)
    else:
        context = runtime._load_saved_autorunner_reporting_context(run_id, financial_integrity_receipt=receipt)
        assert Path(io_path(context["backtest_results"]["validated_canonical_bundle_path"])).resolve() == Path(io_path(authority)).resolve()


@pytest.mark.parametrize("damage", [None, "sha", "missing", "extra", "duplicate", "escape"])
def test_saved_reporting_source_byte_baseline_is_complete(tmp_path, damage):
    from types import SimpleNamespace
    root = tmp_path / "source"
    root.mkdir()
    manifest = root / "manifest.json"
    manifest.write_text('{}')
    table = root / "execution.parquet"
    table.write_bytes(b"exact saved source bytes")
    tables = {"execution_rows": {"path": table.name}}
    bundle = SimpleNamespace(manifest_path=manifest, read_manifest=lambda: {"tables": tables})
    records = [{"path": str(p), "sha256": hashlib.sha256(p.read_bytes()).hexdigest()}
               for p in [manifest, table]]
    if damage == "sha":
        records[-1]["sha256"] = "0" * 64
    elif damage == "missing":
        records.pop()
    elif damage == "extra":
        extra = root / "extra.parquet"
        extra.write_bytes(b"unrelated")
        records.append({"path": str(extra), "sha256": hashlib.sha256(extra.read_bytes()).hexdigest()})
    elif damage == "duplicate":
        records.append(dict(records[0]))
    elif damage == "escape":
        tables["execution_rows"]["path"] = "../execution.parquet"
    if damage:
        with pytest.raises(ValueError, match="baseline|escapes"):
            AppRuntimeService._verify_saved_reporting_source_bytes(bundle, {"source_and_copy_identity": records})
    else:
        assert AppRuntimeService._verify_saved_reporting_source_bytes(bundle, {"source_and_copy_identity": records})
        assert not AppRuntimeService._verify_saved_reporting_source_bytes(bundle, {})


@pytest.mark.parametrize("damage", ["missing", "sha", "rows", "count", "bundle", "validation", "extra"])
def test_saved_reporting_context_rejects_untrusted_receipt(saved_reporting_fixture, damage):
    import copy
    runtime, run_id, original, table = saved_reporting_fixture
    receipt = copy.deepcopy(original)
    if damage == "missing":
        receipt["finalized_parquet_footers_readable"] = []
    elif damage == "sha":
        receipt["finalized_parquet_footers_readable"][0]["sha256"] = "0" * 64
    elif damage == "rows":
        receipt["finalized_parquet_footers_readable"][0]["rows"] = 3
    elif damage == "count":
        receipt["canonical_candidate_count"] = 2
    elif damage == "bundle":
        receipt["bundle_hash"] = "0" * 64
    elif damage == "validation":
        receipt["validation_status"] = "invalid"
    else:
        receipt["finalized_parquet_footers_readable"].append(dict(receipt["finalized_parquet_footers_readable"][0]))
    with pytest.raises(ValueError, match="receipt"):
        runtime._load_saved_autorunner_reporting_context(run_id, financial_integrity_receipt=receipt)


def test_saved_reporting_context_rejects_changed_formal_validation(saved_reporting_fixture):
    runtime, run_id, receipt, _table = saved_reporting_fixture
    runtime.registry.write_snapshot_file(run_id, "result_validation_report.json", {
        "status": "invalid", "validated_results": 1, "reports": [],
    })
    with pytest.raises(ValueError, match="canonical financial validation"):
        runtime._load_saved_autorunner_reporting_context(run_id, financial_integrity_receipt=receipt)


@pytest.mark.parametrize("case", ["success", "tamper", "post_tamper", "partial", "single"])
def test_committed_cash_report_resume_preserves_primary(tmp_path, monkeypatch, case):
    import hashlib
    from types import SimpleNamespace
    import backtester.StrategyRunConfig_backtester as config_module
    import backtester.SavedBenchmark_backtester as benchmarks
    import backtester.EngineRequest_backtester as engine_request_module
    __import__("backtester.UnifiedBacktestRunner_backtester")
    from app.runtime import run_orchestration as orchestration

    runtime = AppRuntimeService(tmp_path)
    root = runtime.registry.resolve_run_paths("recover")["snapshot_dir"]
    root.mkdir(parents=True, exist_ok=True)
    config_file = tmp_path / "config.json"
    def write(path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value), encoding="utf-8")
    def digest(path):
        return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    write(config_file, {"data": {"tradable_benchmark": {"kind": "buy_and_hold"}}})
    raw = json.loads(config_file.read_text())
    normalized = {"schema_version": "strategy_run"}
    write(root / "strategy_run.json", normalized)
    write(root / "run_config.json", raw)
    write(root / "run_snapshot.json", {"resolved_configs": {"run_config": {"config_path": str(config_file)}}})
    write(root / "dataloader_health.json", {"warnings": []})
    write(root / "cash_reporting_context.json", {})
    write(root / "market_data_bundle_ref.json", {"manifest_path": "fixture"})
    lineage = {"config": {"run_config": {"content_hash": digest(config_file)},
                           "strategy_run_config": {"content_hash": digest(root / "strategy_run.json")}},
               "linked_artifacts": [{"artifact_type": k, "content_hash": digest(root / f"{k}.json")}
                                    for k in ("run_snapshot", "dataloader_health")]}
    requests = [{"strategy": {"strategy_id": c}, "request_hash": f"request-{c}",
                 "lineage": {"plan_hash": "plan"}} for c in ("a", "b")]
    canonical = {"validation": {"status": "valid", "validated_candidates": 2}, "execution_counts": {"domain_count": 2, "selected_count": 2, "executed_count": 2},
                 "result_hashes": ["result-a", "result-b"], "candidates": [
                     {"strategy_id": c, "request_hash": f"request-{c}", "source_bundle_id": "bundle",
                      "source_content_hash": "source", "run_validation": {"result_validation": {
                          "status": "valid", "result_hash": f"result-{c}"}}} for c in ("a", "b")]}
    app_root = runtime.registry.app_paths["root"]
    records = []
    def artifact(name, kind, value, candidate=None):
        path = root / name
        write(path, value)
        rec = {"relative_path": path.relative_to(app_root).as_posix(), "artifact_type": kind,
               "candidate_id": candidate, "content_hash": digest(path)}
        records.append(rec)
        return path
    artifact("canonical.json", "canonical_result_bundle_json", canonical)
    artifact("requests.json", "engine_request_collection.v2", requests)
    artifact("lineage.json", "data_lineage_manifest_json", lineage)
    for c in ("a", "b"):
        artifact(f"{c}-valuation.json", "cash_valuation_result.v1", {}, c)
        artifact(f"{c}_metrics.parquet", "metricstracker_parquet", {})
        artifact(f"{c}_metadata.json", "metricstracker_metadata", [{"Backtest_id": c, "Native_result_hash": f"result-{c}"}])
    package = {"workflow": "parameter_matrix", "artifacts": records, "candidates": [{"candidate_id": c} for c in ("a", "b")]}
    if case == "single":
        package["workflow"] = "single_backtest"
        package["candidates"] = package["candidates"][:1]
        canonical["candidates"] = canonical["candidates"][:1]
        canonical["result_hashes"] = canonical["result_hashes"][:1]
        canonical["validation"]["validated_candidates"] = 1
        canonical.pop("execution_counts")
        write(root / "canonical.json", canonical)
        for record in records:
            if record["artifact_type"] == "canonical_result_bundle_json":
                record["content_hash"] = digest(root / "canonical.json")
        records[:] = [r for r in records if r["artifact_type"] != "engine_request_collection.v2" and not Path(r["relative_path"]).name.startswith("b_") and r.get("candidate_id") != "b"]
        write(root / "bound_engine_request.json", requests[0])
    package_path = root / "commit.json"
    write(package_path, package)
    registry = {"run_id": "recover", "status": "failed", "module": "autorunner"}
    stages = runtime._new_stage_status("recover", "autorunner")
    for item in stages["stages"]:
        if item["stage"] in {"config_validation", "dataloader", "backtester", "valid"}:
            item["status"] = "completed"
        elif item["stage"] == "validation_workflow":
            item["status"] = "skipped"
    manifest = {"artifacts": [{"path": str(app_root / a["relative_path"]), "artifact_type": a["artifact_type"], "status": "ready"} for a in records]}
    class Store:
        def __init__(self): self.app_root = app_root
        def commit_path(self, _): return package_path
        def load_committed(self, _): return package
        def verify_artifact_path(self, _, path):
            record = next(a for a in records if (app_root / a["relative_path"]) == path)
            if digest(path) != record["content_hash"]:
                raise ValueError("artifact tampered")
    runtime.registry.result_packages = Store()
    monkeypatch.setattr(runtime.registry, "load_registry_entry", lambda _: registry)
    monkeypatch.setattr(runtime.registry, "load_stage_status", lambda _: stages)
    monkeypatch.setattr(runtime.registry, "load_artifact_manifest", lambda _: manifest)
    monkeypatch.setattr(config_module, "normalize_strategy_run_config", lambda *a, **k: normalized)
    monkeypatch.setattr(config_module, "plan_strategy_execution", lambda _: {"plan_hash": "plan"})
    monkeypatch.setattr(engine_request_module, "validate_engine_request", lambda _: None)
    monkeypatch.setattr(orchestration, "_autorunner_config_loader_cls", lambda: lambda: SimpleNamespace(load_config=lambda _: SimpleNamespace(statanalyser_config={"enabled": False})))
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda _: SimpleNamespace(bundle_id="bundle", content_hash="source", validate_against_engine_request=lambda request: None))
    monkeypatch.setattr(runtime, "_load_app_config_metadata", lambda _: {})
    monkeypatch.setattr(orchestration, "_autorunner_backtest_runner_cls", lambda: pytest.fail("primary rerun"))
    monkeypatch.setattr(runtime, "_run_metrics_stage", lambda *a, **k: pytest.fail("metrics rerun"))
    completed = []
    monkeypatch.setattr(runtime, "_complete_autorunner_registry", lambda *args: completed.append(args) or {"status": "completed"})
    produced = set()
    events = []
    def produce(*_):
        events.append("reused-a" if "a" in produced else "created-a")
        produced.add("a")
        if case == "partial" and "b" not in produced:
            produced.add("b")
            raise ValueError("partial benchmark failure")
        if case == "post_tamper":
            (root / "canonical.json").write_text("{}")
        return [{"relation": {"primary": {"candidate_id": c}}} for c in (("a",) if case == "single" else ("a", "b"))]
    monkeypatch.setattr(benchmarks, "produce_config_benchmarks", produce)
    original = package_path.read_bytes()
    if case == "tamper":
        (root / "canonical.json").write_text("{}")
        with pytest.raises(ValueError, match="tampered"):
            runtime.resume_validated_autorunner_reports("recover", lambda *_: None, financial_integrity_receipt={})
        assert not produced and not completed
    elif case == "post_tamper":
        with pytest.raises(ValueError, match="tampered"):
            runtime.resume_validated_autorunner_reports("recover", lambda *_: None, financial_integrity_receipt={})
        assert not completed
    else:
        if case == "partial":
            with pytest.raises(ValueError, match="partial benchmark failure"):
                runtime.resume_validated_autorunner_reports("recover", lambda *_: None, financial_integrity_receipt={})
            assert not completed
        result = runtime.resume_validated_autorunner_reports("recover", lambda *_: None, financial_integrity_receipt={})
        assert result["status"] == "completed" and len(completed) == 1
        if case == "partial":
            assert events == ["created-a", "reused-a"]
    assert package_path.read_bytes() == original


@pytest.mark.parametrize("damage", ["running", "invalid_stage", "export_started", "committed"])
def test_report_resume_rejects_ineligible_run_before_any_write(tmp_path, monkeypatch, damage):
    runtime = AppRuntimeService(tmp_path)
    run_id = "report-reject"
    registry = {"run_id": run_id, "module": "autorunner", "status": "failed"}
    stage = runtime._new_stage_status(run_id, "autorunner")
    for item in stage["stages"]:
        if item["stage"] in {"config_validation", "dataloader", "backtester", "valid"}:
            item["status"] = "completed"
    if damage == "running":
        registry["status"] = "running"
    elif damage == "invalid_stage":
        next(x for x in stage["stages"] if x["stage"] == "valid")["status"] = "failed"
    elif damage == "export_started":
        next(x for x in stage["stages"] if x["stage"] == "app_export")["status"] = "running"
    else:
        commit = runtime.registry.result_packages.commit_path(run_id)
        commit.parent.mkdir(parents=True, exist_ok=True)
        commit.write_text("{}")
    runtime.registry.write_registry_entry(registry)
    runtime.registry.write_stage_status(run_id, stage)
    before = runtime.registry.load_registry_entry(run_id)
    monkeypatch.setattr(runtime, "_load_saved_autorunner_reporting_context", lambda *a, **k: pytest.fail("must reject before loader"))
    with pytest.raises(ValueError, match="closed valid run"):
        runtime.resume_validated_autorunner_reports(run_id, lambda *_: None, financial_integrity_receipt={})
    assert runtime.registry.load_registry_entry(run_id) == before


@pytest.mark.parametrize("metrics_failure", [False, True])
@pytest.mark.parametrize("manifest_form", ["ordinary", "extended", "outside"])
def test_report_resume_uses_saved_context_without_provider_or_backtester(tmp_path, monkeypatch, metrics_failure, manifest_form):
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config, plan_strategy_execution
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from backtester.EngineRequest_backtester import strategy_run_from_engine_request
    from backtester import EvaluationInterval_backtester as intervals
    from app.runtime.runtime_support import _autorunner_config_loader_cls

    runtime = AppRuntimeService(tmp_path)
    run_id = "report-resume"
    config_file = REPO_ROOT / "backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    raw = runtime._load_json_config(config_file)
    config_data = _autorunner_config_loader_cls()().load_config(str(config_file))
    normalized = normalize_strategy_run_config(raw, source_path=config_file, repo_root=runtime.repo_root)
    root = runtime.registry.build_run_paths(run_id)["snapshot_dir"]
    for name, value in {
        "run_config.json": raw, "strategy_run.json": normalized,
        "execution_plan.json": plan_strategy_execution(normalized),
        "run_snapshot.json": {"resolved_configs": {"run_config": {"config_path": str(config_file)}}},
    }.items():
        runtime.registry.write_snapshot_file(run_id, name, value)
    manifest = root / "manifest.json"
    if manifest_form == "outside":
        manifest = tmp_path / "outside-manifest.json"
    manifest.write_text("{}")
    manifest_ref = str(manifest)
    if manifest_form == "extended" and os.name == "nt":
        manifest_ref = "\\\\?\\" + manifest_ref
    runtime.registry.write_snapshot_file(run_id, "market_data_bundle_ref.json", {
        "manifest_path": manifest_ref, "bundle_id": "sealed-id", "content_hash": "sealed-hash",
    })
    registry = {"run_id": run_id, "module": "autorunner", "status": "failed",
                "market_data_bundle_id": "sealed-id", "market_data_bundle_hash": "sealed-hash"}
    stage = runtime._new_stage_status(run_id, "autorunner")
    for row in stage["stages"]:
        if row["stage"] in {"config_validation", "dataloader", "backtester"}:
            row["status"] = "completed"
    runtime.registry.write_registry_entry(registry)
    runtime.registry.write_stage_status(run_id, stage)
    runner = UnifiedBacktestRunnerBacktester()
    execution_config = strategy_run_from_engine_request(config_data.engine_request)
    portfolio = runner._portfolio_config_from_normalized(execution_config)
    portfolio["execution_plan"] = runner._execution_plan(execution_config)
    variants = runner._portfolio_variants_for_workflow(portfolio_config=portfolio, raw_config=execution_config)
    requests = runner._resolved_engine_requests_for_variants(engine_request=config_data.engine_request, variants=variants)
    context = {"canonical": {"candidates": [{"config": v["config"]} for v in variants]},
               "summary": {"rows": [{"candidate_detail_artifact": {
                   "run_id": run_id, "candidate_index": i,
                   "candidate_id": r["strategy"]["strategy_id"], "request_id": r["request_id"],
                   "request_hash": r["request_hash"],
               }} for i, r in enumerate(requests)]},
               "summary_path": root / "summary.json", "backtest_results": {"result_type": "portfolio"}}
    bundle = SimpleNamespace(
        manifest_path=manifest, bundle_id="sealed-id", content_hash="sealed-hash",
        read_manifest=lambda: {}, validate_against_engine_request=lambda request: None,
        load_execution_timeline=lambda: pd.DataFrame({"session_label": ["2026-06-01"]}),
        load_reference_rows=lambda feature: pd.DataFrame(),
        primary_frame=lambda: pd.DataFrame({"QQQ": [100.0]}),
    )
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    monkeypatch.setattr(orchestration, "validate_market_data_bundle_v3_replay", lambda *a: {})
    monkeypatch.setattr(intervals, "resolve_evaluation_interval", lambda **k: {})
    monkeypatch.setattr(intervals, "apply_evaluation_interval", lambda request, interval: request)
    monkeypatch.setattr(runtime, "_load_saved_autorunner_reporting_context", lambda *a, **k: context)
    monkeypatch.setattr(orchestration, "_autorunner_backtest_runner_cls", lambda: pytest.fail("no backtester"))
    monkeypatch.setattr(orchestration, "_autorunner_data_loader_cls", lambda: pytest.fail("no provider"))
    calls = []
    def metrics(*args, **kwargs):
        calls.append("metrics")
        if metrics_failure:
            raise RuntimeError("metrics deliberately failed")
        return {"status": "completed"}
    def tail(**kwargs):
        calls.append("tail")
        assert kwargs["backtest_results"] is context["backtest_results"]
        assert "portfolio_results" not in kwargs["backtest_results"]
        assert next(s for s in kwargs["stage_status"]["stages"] if s["stage"] == "valid")["status"] == "completed"
        return {"run_id": run_id, "status": "completed"}
    monkeypatch.setattr(runtime, "_run_metrics_stage", metrics)
    monkeypatch.setattr(runtime, "_finalize_autorunner_outputs", tail)
    if manifest_form == "outside":
        with pytest.raises(ValueError, match="subpath"):
            runtime.resume_validated_autorunner_reports(run_id, lambda *_: None, financial_integrity_receipt={})
        assert calls == []
        assert runtime.registry.load_registry_entry(run_id)["status"] == "failed"
        return
    result = runtime.resume_validated_autorunner_reports(run_id, lambda *_: None, financial_integrity_receipt={})
    assert calls == (["metrics"] if metrics_failure else ["metrics", "tail"])
    assert result["status"] == ("failed" if metrics_failure else "completed")
    if metrics_failure:
        assert runtime.registry.load_registry_entry(run_id)["status"] == "failed"
    attempt = json.loads(next(root.glob("report_resume_*.json")).read_text())
    assert next(s for s in attempt["original_stage_status"]["stages"] if s["stage"] == "valid")["status"] == "pending"


@pytest.mark.parametrize("first_count", [3, 8201])
def test_chart_bounded_batches_materialize_exact_eager_contract(tmp_path, monkeypatch, first_count):
    from app.api.shared_chart_series import SharedChartSeriesStore
    from app.api.static_result_projections import build_benchmark_projection
    runtime = AppRuntimeService(tmp_path)
    run_id = "bounded-chart"
    root = runtime.registry.build_run_paths(run_id)["snapshot_dir"]
    strategy_config = {"benchmark": {"provider": "binance", "symbol": "BTCUSD", "label": "BTCUSD B&H"}}
    runtime.registry.write_snapshot_file(run_id, "strategy_run.json", strategy_config)
    frame = pd.DataFrame({
        "Backtest_id": ["candidate-a"] * first_count + ["candidate-b"] * 4,
        "Time": pd.date_range("2026-01-01", periods=first_count + 4, freq="min", tz="UTC"),
        "Equity_value": [100.0 + i / 1000 for i in range(first_count + 4)],
        "BAH_Equity": [200.0 + i / 1000 for i in range(first_count + 4)],
    })
    metrics = root / "metrics.parquet"
    frame.to_parquet(metrics, index=False)
    canonical = root / "canonical_result_bundle.json"
    canonical.write_text(json.dumps({"schema_version": "canonical_result_bundle.v1",
        "validation": {"status": "valid"}, "result_hashes": ["a" * 64, "b" * 64]}))
    monkeypatch.setattr(runtime, "_select_primary_artifact", lambda artifacts, kind: metrics if kind == "metricstracker_parquet" else None)
    monkeypatch.setattr(runtime, "_now_iso", lambda: "2026-10-09T00:00:00Z")
    calls = []
    def native(request, **kwargs):
        import math
        assert len(request["series"]) == 1
        item = request["series"][0]
        assert len(item["x"]) <= 8192
        assert len(item["x"]) == len(item["y"])
        assert all(math.isfinite(v) for v in item["y"])
        calls.append(len(item["x"]))
        return {"schema_version": "plot_bundle.v1", "contract_id": "lo2cin4bt.plot_bundle.v1",
            **{k: v for k, v in request.items() if k not in {"series", "x_axis", "y_axis"}},
            "series": [{**item, "annotations": []}], "legend": [item["label"]],
            "axes": {"x": request["x_axis"], "y": request["y_axis"]}}
    monkeypatch.setattr("runtime_transport.rust_core_bridge.run_plot_bundle_via_cli", native)
    monkeypatch.setattr(pd, "read_parquet", lambda *a, **k: pytest.fail("must not read complete Parquet"))
    artifacts = runtime._write_backtest_chart_payloads(run_id, [metrics, canonical])
    index = runtime._read_json_artifact(Path(artifacts[0]["path"]))
    store = SharedChartSeriesStore(runtime.registry)
    # Package publication is tested separately; validate the actual shared envelopes here.
    monkeypatch.setattr(runtime.registry.result_packages, "verify_artifact_path", lambda *a, **k: None)
    payload = store.materialize_plot_bundle(run_id, index)
    expected = []
    for candidate_id, group in frame.groupby("Backtest_id", sort=False):
        expected.append({"series_id": candidate_id, "label": candidate_id, "annotations": [],
            "x": [str(v) for v in group["Time"].tolist()], "y": group["Equity_value"].tolist()})
    benchmark = {"series_id": "benchmark", "label": "Buy and Hold",
        "x": expected[0]["x"], "y": frame.iloc[:first_count]["BAH_Equity"].tolist()}
    benchmark = build_benchmark_projection(strategy_config, [benchmark])["benchmark_series"] or benchmark
    expected.append({**benchmark, "annotations": []})
    assert payload["series"] == expected
    assert payload["legend"] == [item["label"] for item in expected]
    assert payload["axes"] == {"x": "time", "y": "equity"}
    assert payload["source_hashes"] == ["a" * 64, "b" * 64]
    assert payload["artifact_source_refs"] == [str(canonical), str(metrics)]
    assert payload["generated_at"] == "2026-10-09T00:00:00Z"
    assert max(calls) <= 8192
    assert len(calls) == (3 if first_count == 3 else 5)


@pytest.mark.parametrize("damage", ["missing_canonical", "nonfinite", "all_null"])
def test_chart_bounded_reader_keeps_original_rejections(tmp_path, monkeypatch, damage):
    runtime = AppRuntimeService(tmp_path)
    metrics = tmp_path / "backtest_metrics.parquet"
    pd.DataFrame({"Time": ["2026-01-01"], "Equity_value": [None if damage == "all_null" else float("inf")]}).to_parquet(metrics, index=False)
    canonical = tmp_path / "canonical_result_bundle.json"
    canonical.write_text(json.dumps({"schema_version": "canonical_result_bundle.v1",
        "validation": {"status": "valid"}, "result_hashes": ["a" * 64]}))
    monkeypatch.setattr(runtime, "_select_primary_artifact", lambda artifacts, kind: metrics if kind == "metricstracker_parquet" else None)
    def native(request, **kwargs):
        assert request["series"][0]["y"] == [float("inf")]
        raise ValueError("plot values must be finite")
    monkeypatch.setattr("runtime_transport.rust_core_bridge.run_plot_bundle_via_cli", native)
    with pytest.raises(ValueError, match="validated canonical" if damage == "missing_canonical" else "finite"):
        runtime._write_backtest_chart_payloads("rejected-chart", [metrics] if damage == "missing_canonical" else [metrics, canonical])

@pytest.mark.parametrize("defect,error", [("missing", "manifest is missing"), ("mismatch", "manifest differs from source registry"), ("symlink", "contains a symbolic link")])
def test_sealed_bundle_reuse_io_guards(tmp_path, monkeypatch, defect, error):
    runtime = AppRuntimeService(tmp_path)
    bundle_id = "mdbv3-sha256-" + "a" * 64
    snapshot = runtime.registry.resolve_run_paths("source")["snapshot_dir"]
    bundle_root = snapshot / "market_data_bundle" / bundle_id
    bundle_root.mkdir(parents=True)
    manifest = bundle_root / "manifest.json"
    if defect != "missing":
        manifest.write_text("{}")
    entry = dict(run_id="source", status="completed", market_data_bundle_id=bundle_id,
                 market_data_bundle_hash="a" * 64, market_data_bundle_manifest=str(manifest))
    if defect == "mismatch":
        entry["market_data_bundle_manifest"] = str(bundle_root / "other.json")
    monkeypatch.setattr(runtime.registry, "load_registry_entry", lambda _: entry)
    if defect == "symlink":
        original = Path.is_symlink
        monkeypatch.setattr(Path, "is_symlink", lambda path: str(path).endswith("manifest.json") or original(path))
    destination = tmp_path / "not-created"
    with pytest.raises(ValueError, match=error):
        runtime._reuse_sealed_market_data_bundle(
            reference=dict(source_run_id="source", bundle_id=bundle_id, content_hash="a" * 64),
            engine_request={}, destination_root=destination)
    assert not destination.exists()


def test_config_catalog_uses_included_authority_and_visibility(tmp_path: Path, monkeypatch) -> None:
    from app.runtime.runtime_support import INCLUDED_STRATEGY_EXAMPLE_FILENAMES

    runtime = AppRuntimeService(tmp_path)
    folder = runtime.workspace["runs"]
    folder.mkdir(parents=True, exist_ok=True)
    official = sorted(INCLUDED_STRATEGY_EXAMPLE_FILENAMES)[0]
    authority = tmp_path / "backtester" / "contracts" / "strategy" / "examples"
    authority.mkdir(parents=True)
    (authority / official).write_text('{"platform":{"is_default":true}}', encoding="utf-8")
    payload = {"platform": {"is_default": True}}
    for name in (official, "user-copy.json", "hidden.json"):
        content = {"platform": {"visibility": "internal"}} if name == "hidden.json" else payload
        (folder / name).write_text(json.dumps(content), encoding="utf-8")
    rows = {Path(row["value"]).name: row for row in runtime.list_run_configs()}
    assert set(rows) == {official, "user-copy.json"}
    assert rows[official]["catalog_kind"] == "builtin"
    assert Path(rows[official]["value"]) == authority / official
    assert rows[official]["is_default"] is True
    assert rows["user-copy.json"]["catalog_kind"] == "custom"
    assert rows["user-copy.json"]["is_default"] is False
    assert "Default" not in rows["user-copy.json"]["badges"]
    monkeypatch.setenv("LO2CIN4BT_SHOW_HIDDEN_CONFIGS", "1")
    assert any(Path(row["value"]).name == "hidden.json" for row in runtime.list_run_configs())


def test_visibility_sidecar_exact_hash_and_safe_fallback(tmp_path: Path, monkeypatch, caplog) -> None:
    import hashlib
    from app.runtime.runtime_support import INCLUDED_STRATEGY_EXAMPLE_FILENAMES

    runtime = AppRuntimeService(tmp_path)
    folder = runtime.workspace["runs"]
    folder.mkdir(parents=True, exist_ok=True)
    official = sorted(INCLUDED_STRATEGY_EXAMPLE_FILENAMES)[0]
    authority = tmp_path / "backtester" / "contracts" / "strategy" / "examples"
    authority.mkdir(parents=True)
    (authority / official).write_text('{"platform":{"is_default":true}}', encoding="utf-8")
    raw = b'{"platform":{"is_default":true}}'
    for name in (official, "case.json", "other.json"):
        (folder / name).write_bytes(raw)
    sidecar = tmp_path / "workspace" / "config-visibility.json"
    def record(name, digest):
        return {"path": "runs/" + name, "sha256": digest, "visibility": "internal", "evidence": ["task"]}
    digest = hashlib.sha256(raw).hexdigest()
    sidecar.write_text(json.dumps({"schema_version": 1, "internal_configs": [record("case.json", digest), record(official, digest)]}), encoding="utf-8")
    def names():
        return {Path(row["value"]).name for row in runtime.list_run_configs()}
    assert names() == {official, "other.json"}
    monkeypatch.setenv("LO2CIN4BT_SHOW_HIDDEN_CONFIGS", "1")
    assert names() == {official, "case.json", "other.json"}
    monkeypatch.delenv("LO2CIN4BT_SHOW_HIDDEN_CONFIGS")
    (folder / "case.json").write_bytes(raw + b' ')
    assert names() == {official, "case.json", "other.json"}
    assert "stale" in caplog.text.lower()
    sidecar.write_text(json.dumps({"schema_version": 1, "internal_configs": [record("case.json", digest), record("../other.json", digest)]}), encoding="utf-8")
    assert names() == {official, "case.json", "other.json"}
    sidecar.unlink()
    assert names() == {official, "case.json", "other.json"}

@pytest.mark.parametrize("case", ["warmup", "financial_gap", "missing_prior", "extra_end", "legacy"])
def test_sealed_reuse_v5_financial_window_retains_raw_coverage(tmp_path, monkeypatch, case):
    runtime = AppRuntimeService(tmp_path)
    bundle_id = "mdbv3-sha256-" + "a" * 64
    root = runtime.registry.resolve_run_paths("source")["snapshot_dir"] / "market_data_bundle" / bundle_id
    root.mkdir(parents=True)
    manifest_path = root / "manifest.json"
    manifest_path.write_text("sealed fixture")
    (root / "raw.txt").write_text("retain full raw")
    entry = dict(run_id="source", status="completed", market_data_bundle_id=bundle_id,
                 market_data_bundle_hash="a" * 64, market_data_bundle_manifest=str(manifest_path))
    monkeypatch.setattr(runtime.registry, "load_registry_entry", lambda _: entry)
    manifest = {"bundle_id": bundle_id, "execution_stream": {"symbols": ["A", "B"],
        "bar_spec": {"unit": "day", "step": 1}, "calendar_id": "XNYS"},
        "calendars": {"XNYS": {"calendar_id": "XNYS"}}}
    rows = [("2020-01-01", "A"), ("2020-01-02", "A"), ("2020-01-02", "B"),
            ("2020-01-03", "A"), ("2020-01-03", "B")]
    if case == "financial_gap":
        rows.remove(("2020-01-03", "B"))
    if case == "missing_prior":
        rows = rows[1:]
    if case == "extra_end":
        rows += [("2020-01-04", "A"), ("2020-01-04", "B")]
    table = pd.DataFrame(rows, columns=["session_label", "symbol"])
    for field in ("open", "high", "low", "close", "volume"):
        table[field] = 1.0
    bundle = orchestration.MarketDataBundleV3(manifest_path)
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "read_manifest", lambda self: manifest)
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "validate_against_engine_request", lambda self, request: None)
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "_table", lambda self, name, columns=None: (table[columns] if columns else table).copy() if name == "execution_rows" else pd.DataFrame({"session_label": ["2020-01-02", "2020-01-03"]}))
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "content_hash", property(lambda self: "a" * 64))
    replay_calls = []
    def replay(*args):
        replay_calls.append(True)
        return {"status": "pass", "bundle_id": bundle_id, "content_hash": "a" * 64}
    monkeypatch.setattr(orchestration, "validate_market_data_bundle_v3_replay", replay)
    request = {"data_requirements": {"start_date": "2020-01-02", "end_date": "2020-01-04"},
        "simulation": {"cash_quantity_capability": {"schema_version": "cash_quantity_execution.v4" if case == "legacy" else "cash_quantity_execution.v5", "execution_timing": {"reference_policy": "previous_completed_close"}}}}
    reference = {"source_run_id": "source", "bundle_id": bundle_id, "content_hash": "a" * 64}
    destination = tmp_path / "destination"
    if case == "warmup":
        runtime._reuse_sealed_market_data_bundle(reference=reference, engine_request=request, destination_root=destination)
        assert (destination / "raw.txt").read_text() == "retain full raw"
        assert replay_calls == [True]
    else:
        with pytest.raises(ValueError, match="incomplete across symbols" if case in {"financial_gap", "legacy"} else "cash session coverage/reference differs"):
            runtime._reuse_sealed_market_data_bundle(reference=reference, engine_request=request, destination_root=destination)
        assert not destination.exists()
        assert not replay_calls

@pytest.mark.parametrize("missing_session", [False, True])
def test_sealed_reuse_v3_stock_sessions_exclude_weekends_and_reject_gaps(tmp_path, monkeypatch, missing_session):
    runtime = AppRuntimeService(tmp_path)
    bundle_id = "mdbv3-sha256-" + "a" * 64
    root = runtime.registry.resolve_run_paths("source")["snapshot_dir"] / "market_data_bundle" / bundle_id
    root.mkdir(parents=True)
    manifest_path = root / "manifest.json"
    manifest_path.write_text("sealed fixture")
    entry = dict(run_id="source", status="completed", market_data_bundle_id=bundle_id,
                 market_data_bundle_hash="a" * 64, market_data_bundle_manifest=str(manifest_path))
    monkeypatch.setattr(runtime.registry, "load_registry_entry", lambda _: entry)
    manifest = {"bundle_id": bundle_id, "execution_stream": {"bar_spec": {"unit": "day", "step": 1}, "calendar_id": "XNYS"},
                "calendars": {"XNYS": {"calendar_id": "XNYS"}}}
    dates = ["2024-07-05", "2024-07-08"]
    frame = pd.DataFrame({"QQQ": [1.] * (1 if missing_session else 2)}, index=pd.to_datetime(dates[:1] if missing_session else dates))
    bundle = SimpleNamespace(manifest_path=manifest_path, content_hash="a" * 64, read_manifest=lambda: manifest,
        validate_against_engine_request=lambda request: None, primary_frame=lambda **kwargs: frame,
        _table=lambda name: pd.DataFrame({"session_label": dates}))
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    monkeypatch.setattr(orchestration, "validate_market_data_bundle_v3_replay", lambda *args: {"status": "pass", "bundle_id": bundle_id, "content_hash": "a" * 64})
    request = {"data_requirements": {"start_date": "2024-07-05", "end_date": "2024-07-09"},
        "workflow": {"run_scope": "validation_train_window"}, "simulation": {"cash_quantity_capability": {"schema_version": "cash_quantity_execution.v3", "execution_timing": {"mode": "next_bar_open_proxy"}}}}
    reference = {"source_run_id": "source", "bundle_id": bundle_id, "content_hash": "a" * 64}
    destination = tmp_path / "destination"
    if missing_session:
        with pytest.raises(ValueError, match="cash session coverage/reference differs"):
            runtime._reuse_sealed_market_data_bundle(reference=reference, engine_request=request, destination_root=destination)
        assert not destination.exists()
    else:
        runtime._reuse_sealed_market_data_bundle(reference=reference, engine_request=request, destination_root=destination)
        assert (destination / "manifest.json").exists()

@pytest.mark.parametrize("defect", ["candidate_hash", "policy_ambiguity"])
def test_committed_stock_source_policy_rejects_mismatch_or_ambiguity(tmp_path, monkeypatch, defect):
    import backtester.EngineRequest_backtester as engine_request
    import app.runtime.result_package as packages
    runtime = AppRuntimeService(tmp_path)
    requests = [{"strategy": {"strategy_id": name}, "request_id": name, "request_hash": name + "hash",
                 "simulation": {"cash_quantity_capability": {"stock_price_basis_policy": {"schema_version": "stock_price_basis_policy.v2", "value": 1}}}}
                for name in ("one", "two")]
    candidates = [{"strategy_id": q["strategy"]["strategy_id"], "request_id": q["request_id"], "request_hash": q["request_hash"],
                   "source_bundle_id": "bundle", "source_content_hash": "hash", "run_validation": {"result_validation": {"status": "valid"}}} for q in requests]
    if defect == "candidate_hash":
        candidates[0]["request_hash"] = "wrong"
    else:
        requests[1]["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"]["value"] = 2
    class Store:
        def __init__(self, root): self.app_root = Path(root)
        def load_committed(self, run_id): return {"artifacts": [{"artifact_type": kind, "relative_path": kind} for kind in ("engine_request_collection.v2", "canonical_result_bundle_json")]}
        def read_verified_json_bytes(self, run_id, path):
            obj = requests if path.name == "engine_request_collection.v2" else {"validation": {"status": "valid"}, "candidates": candidates}
            return {}, json.dumps(obj).encode()
    monkeypatch.setattr(packages, "ResultPackageStore", Store)
    monkeypatch.setattr(engine_request, "validate_engine_request", lambda request: None)
    with pytest.raises(ValueError, match="differs|ambiguous"):
        runtime._committed_stock_source_policy("source", "bundle", "hash")

@pytest.mark.parametrize("case", ["v2", "v1", "missing_receipt", "binder_reject"])
def test_sealed_reuse_stock_authoring_binds_existing_receipt(tmp_path, monkeypatch, case):
    from backtester import StockPriceBasisConfig_backtester as basis
    runtime = AppRuntimeService(tmp_path)
    bundle_id = "mdbv3-sha256-" + "a" * 64
    parent = runtime.registry.resolve_run_paths("source")["snapshot_dir"] / "market_data_bundle"
    root = parent / bundle_id
    root.mkdir(parents=True)
    manifest_path = root / "manifest.json"
    manifest_path.write_text("sealed")
    if case != "missing_receipt":
        (parent / "stock_source_binding.json").write_text(json.dumps({"stock_price_basis_policy": {"schema_version": "stock_price_basis_policy.v3"}}))
    entry = dict(run_id="source", status="completed", market_data_bundle_id=bundle_id, market_data_bundle_hash="a" * 64, market_data_bundle_manifest=str(manifest_path))
    monkeypatch.setattr(runtime.registry, "load_registry_entry", lambda _: entry)
    manifest = {"bundle_id": bundle_id, "execution_stream": {"bar_spec": {"unit": "day", "step": 1}}}
    frame = pd.DataFrame({"A": [1., 2.]}, index=pd.date_range("2020-01-02", periods=2))
    bundle = SimpleNamespace(manifest_path=manifest_path, content_hash="a" * 64,
        read_manifest=lambda: manifest, validate_against_engine_request=lambda req: None,
        primary_frame=lambda **kwargs: frame, _execution_projection=lambda **kwargs: (None, None, frame.index))
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    monkeypatch.setattr(orchestration, "validate_market_data_bundle_v3_replay", lambda *args: {"status": "pass", "bundle_id": bundle_id, "content_hash": "a" * 64})
    calls = []
    def binder(req, binding, path):
        calls.append(binding)
        if case == "binder_reject":
            raise ValueError("receipt mismatch")
        req["request_hash"] = "bound-hash"
        req["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"] = binding
        return True
    monkeypatch.setattr(basis, "bind_request_source", binder)
    version = "v1" if case == "v1" else "v2"
    req = {"request_hash": "unbound", "data_requirements": {"start_date": "2020-01-02", "end_date": "2020-01-04"}, "simulation": {"cash_quantity_capability": {"stock_price_basis_policy": {"schema_version": "stock_price_basis_authoring." + version}}}}
    ref = {"source_run_id": "source", "bundle_id": bundle_id, "content_hash": "a" * 64}
    dest = tmp_path / "out" / bundle_id
    if case in {"v1", "v2"}:
        runtime._reuse_sealed_market_data_bundle(reference=ref, engine_request=req, destination_root=dest)
        assert len(calls) == 1 and req["request_hash"] == "bound-hash"
        receipt = json.loads((dest.parent / "stock_source_binding.json").read_text())
        assert receipt["request_hash"] == "bound-hash"
    else:
        with pytest.raises(ValueError, match="binding receipt missing" if case == "missing_receipt" else "receipt mismatch"):
            runtime._reuse_sealed_market_data_bundle(reference=ref, engine_request=req, destination_root=dest)
        assert len(calls) == (case == "binder_reject")
        assert not (dest.parent / "stock_source_binding.json").exists()

@pytest.mark.parametrize('case', ['loader_error', 'admission_reject'])
def test_wfa_config_failure_closes_registry_with_identity(tmp_path, monkeypatch, case):
    from backtester.ExecutionCapabilityPreflight_backtester import ExecutionCapabilityPreflightError
    runtime = AppRuntimeService(tmp_path)
    path = tmp_path / 'input-wfa.json'
    path.write_text(json.dumps({'schema_version': 'wfa_run'}))
    monkeypatch.setattr(runtime, '_new_run_id', lambda: 'wfa-fail')
    class Loader:
        def __init__(self, *, repo_root): pass
        def load_required(self, _):
            if case == 'loader_error':
                raise ValueError('loader original failure')
            return SimpleNamespace(
                frozen=SimpleNamespace(wrapper=SimpleNamespace(raw=lambda: {})),
                backtester_config={'strategy_run_config': {}},
                wfa_config={},
            )
    class Engine:
        @staticmethod
        def admission_request(*args, **kwargs):
            raise ExecutionCapabilityPreflightError('cash_output_not_admitted', 'admission original failure', details={})
    monkeypatch.setattr(runtime, '_wfa_dependencies', lambda: (Loader, object, Engine))
    result = runtime.run_wfa_config(str(path), lambda *_: None)
    assert result['status'] == 'failed'
    registry = runtime.registry.load_registry_entry('wfa-fail')
    stage = runtime.registry.load_stage_status('wfa-fail')
    assert registry['status'] == 'failed' and registry['config_filename'] == path.name
    assert next(x for x in stage['stages'] if x['stage'] == 'config_validation')['status'] == 'failed'
    expected = {'loader_error':'loader original failure','admission_reject':'admission original failure'}[case]
    assert expected in json.dumps(result)
    if case == 'admission_reject':
        assert result['failure']['error_code'] == 'cash_output_not_admitted'


def test_wfa_loader_resets_last_error_per_call(tmp_path, monkeypatch):
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
    path = tmp_path / 'wfa.json'
    path.write_text(json.dumps({'schema_version':'wfa_run'}))
    loader = ConfigLoader()
    def fail(*_): raise ValueError('specific source failure')
    monkeypatch.setattr(loader, 'load_required', fail)
    assert loader.load_config(str(path)) is None and 'specific source failure' in loader.last_error
    monkeypatch.setattr(loader, 'load_required', lambda *_: SimpleNamespace())
    assert loader.load_config(str(path)) is not None and loader.last_error is None

@pytest.mark.parametrize("case", ["extended", "escape", "symlink"])
def test_wfa_publisher_checks_extended_source_ownership(tmp_path, monkeypatch, case):
    runtime = AppRuntimeService(tmp_path)
    parent = runtime.registry.resolve_run_paths("parent")["snapshot_dir"]
    parent.mkdir(parents=True, exist_ok=True)
    manifest = (parent if case != "escape" else tmp_path) / "manifest.json"
    manifest.write_text("{}")
    from runtime_contracts.windows_path_io import io_path
    bundle = SimpleNamespace(bundle_id="bundle", content_hash="hash")
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    calls = []
    monkeypatch.setattr(runtime, "_publish_cash_wfa_child", lambda *args: calls.append(args))
    if case == "symlink":
        original = Path.is_symlink
        monkeypatch.setattr(Path, "is_symlink", lambda path: path.name == "manifest.json" or original(path))
    payload = {"metadata": {"cash_train_batches": [{"owner": {}, "children": []}],
        "market_data_bundle_manifest": io_path(manifest), "market_data_bundle_id": "bundle", "market_data_bundle_hash": "hash"}}
    if case == "extended":
        runtime._stage_wfa_native_children("parent", payload)
        assert calls and calls[0][-1]["manifest_relative_path"] == "manifest.json"
    else:
        with pytest.raises(ValueError):
            runtime._stage_wfa_native_children("parent", payload)
        assert not calls

def test_wfa_post_native_publication_failure_closes_parent(tmp_path, monkeypatch):
    runtime = AppRuntimeService(tmp_path)
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader

    config = (
        Path(__file__).resolve().parents[1] / "backtester/contracts/strategy/examples"
        / "wfa-run-qqq-yfinance-daily-sma-cross-example.json"
    )
    monkeypatch.setattr(runtime, "_new_run_id", lambda: "wfa-publish-failure")
    class Engine:
        def __init__(self, *args, **kwargs): pass
        @staticmethod
        def admission_request(*args, **kwargs): return {}
        def run(self): return {"market_data_bundle": {"manifest_path": "fixture"}}
    bundle = SimpleNamespace(
        manifest_path=Path("fixture"),
        content_hash="hash",
        read_manifest=lambda: {"schema_version": "v3", "bundle_id": "bundle"},
        primary_frame=lambda **kwargs: pd.DataFrame(),
        artifact_paths=lambda: [],
    )
    monkeypatch.setattr(runtime, "_wfa_dependencies", lambda: (ConfigLoader, object, Engine))
    monkeypatch.setattr(runtime, "_wfa_results_have_successful_windows", lambda results: True)
    monkeypatch.setattr(runtime, "_is_unified_wfa_payload", lambda results: True)
    monkeypatch.setattr(runtime, "_export_unified_wfa_payload", lambda *args, **kwargs: None)
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    monkeypatch.setattr(runtime, "_stage_wfa_native_children", lambda *args: (_ for _ in ()).throw(ValueError("publication source mismatch")))
    result = runtime.run_wfa_config(str(config), lambda *_: None)
    assert result["status"] == "failed" and "publication source mismatch" in json.dumps(result), result
    assert runtime.registry.load_registry_entry("wfa-publish-failure")["status"] == "failed"
    stage = runtime.registry.load_stage_status("wfa-publish-failure")
    assert next(item for item in stage["stages"] if item["stage"] == "app_export")["status"] == "failed"

@pytest.mark.parametrize("workflow", ["walk_forward_analysis", "rolling_validation"])
def test_wfa_display_count_uses_full_domain_not_legacy_caps(workflow):
    from app.runtime.run_orchestration import _RunOrchestrationMixin
    strategy={"platform":{"workflow_id":"parameter_matrix"},"parameter_domains":{"a":[1,2,3],"b":[4,5]},"combo_limits":{"execution_selection":[{"a":1,"b":4}]}}
    config={"platform":{"workflow_id":workflow},"backtester":{"strategy_run_config":strategy},"optimizer":{"candidate_limit":2,"n_trials":1},"max_candidates":1}
    assert _RunOrchestrationMixin._display_parameter_candidate_count(config)==6
    assert _RunOrchestrationMixin._display_parameter_candidate_count(strategy)==1


@pytest.mark.parametrize("case", ["close", "open", "gap", "extra", "cadence", "convention", "timezone"])
def test_sealed_reuse_continuous_minute_coverage(tmp_path, monkeypatch, case):
    runtime = AppRuntimeService(tmp_path)
    bundle_id = "mdbv3-sha256-" + "a" * 64
    root = runtime.registry.resolve_run_paths("source")["snapshot_dir"] / "market_data_bundle" / bundle_id
    root.mkdir(parents=True)
    manifest_path = root / "manifest.json"
    manifest_path.write_text("sealed fixture")
    entry = dict(run_id="source", status="completed", market_data_bundle_id=bundle_id,
                 market_data_bundle_hash="a" * 64, market_data_bundle_manifest=str(manifest_path))
    monkeypatch.setattr(runtime.registry, "load_registry_entry", lambda _: entry)
    convention = "bar_open" if case == "open" else "unknown" if case == "convention" else "bar_close"
    manifest = {"bundle_id": bundle_id, "execution_stream": {"symbols": ["BTCUSDT"],
        "bar_spec": {"unit": "minute", "step": 2 if case == "cadence" else 1},
        "calendar_id": "CRYPTO_24_7", "timezone": "Europe/London" if case == "timezone" else "UTC",
        "timestamp_semantics": {"timestamp_convention": convention}},
        "calendars": {"CRYPTO_24_7": {"calendar_id": "CRYPTO_24_7", "timezone": "UTC"}}}
    start = pd.Timestamp("2026-09-15T00:00:00Z")
    index = pd.date_range(start, periods=3, freq="min") if case == "open" else pd.date_range(start + pd.Timedelta(minutes=1), periods=3, freq="min")
    if case == "gap":
        index = index.delete(1)
    if case == "extra":
        index = index.insert(0, start)
    frame = pd.DataFrame({"BTCUSDT": [1.] * len(index)}, index=index)
    calls = []
    bundle = SimpleNamespace(manifest_path=manifest_path, content_hash="a" * 64,
        read_manifest=lambda: manifest, validate_against_engine_request=lambda request: calls.append("validate"),
        primary_frame=lambda: frame)
    monkeypatch.setattr(orchestration.MarketDataBundleV3, "open", lambda path: bundle)
    monkeypatch.setattr(orchestration, "validate_market_data_bundle_v3_replay", lambda *args: (calls.append("replay") or {"status": "pass", "bundle_id": bundle_id, "content_hash": "a" * 64}))
    monkeypatch.setattr(orchestration, "_autorunner_data_loader_cls", lambda: pytest.fail("provider must not be used"))
    request = {"data_requirements": {"start_date": "2026-09-15T00:00:00Z", "end_date": "2026-09-15T00:03:00Z"}, "simulation": {}}
    ref = {"source_run_id": "source", "bundle_id": bundle_id, "content_hash": "a" * 64}
    destination = tmp_path / "out" / bundle_id
    if case in {"open", "close"}:
        runtime._reuse_sealed_market_data_bundle(reference=ref, engine_request=request, destination_root=destination)
        assert calls == ["validate", "validate", "replay"]
        assert (destination / "manifest.json").exists()
    else:
        with pytest.raises(ValueError, match="sealed_bundle_reuse"):
            runtime._reuse_sealed_market_data_bundle(reference=ref, engine_request=request, destination_root=destination)
        assert not destination.exists()
