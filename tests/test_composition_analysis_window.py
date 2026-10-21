"""PHASE 23-A control-plane tests; no financial calculation or Rust execution."""

from __future__ import annotations

import copy
import hashlib
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.composition_routes import composition_router
from app.runtime.composition_saved_results import (
    COMPOSITION_OUTPUT_IDENTITY_ALGORITHM,
    INT64_MAX,
    INT64_MIN,
    PARENT_REQUIRED_ROLES,
    SavedCompositionError,
    SavedCompositionResults,
)
from app.runtime.composition_service import CompositionService, validate_composition_job
from app.runtime.composition_sources import CompositionSources
from app.runtime.registry import AppRegistry
from runtime_transport import EngineServiceError


def _hash(path):
    return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()


def _save_parent(registry: AppRegistry, run_id: str = "saved-composition"):
    directory = registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts" / "composition"
    directory.mkdir(parents=True, exist_ok=True)
    times = [1000, 2000, 3000, 4000]
    records, artifacts = {}, []
    for role in sorted(PARENT_REQUIRED_ROLES):
        path = directory / f"{role}.parquet"
        if role == "composition_equity":
            rows = [{"time_ms": value, "equity": 100.0 + index} for index, value in enumerate(times)]
        elif role == "composition_sleeves":
            rows = [{"time_ms": value, "source_index": 0, "sleeve_value": 100.0 + index} for index, value in enumerate(times)]
        else:
            rows = [{"time_ms": 2000, "source_index": 0}]
        pq.write_table(pa.Table.from_pylist(rows), path)
        record = {
            "file": path.name,
            "content_hash": _hash(path),
            "size_bytes": path.stat().st_size,
            "row_count": len(rows),
        }
        records[role] = record
        artifacts.append(
            {
                "path": path,
                "artifact_type": role,
                "schema_version": "strategy_composition_tables.v1",
                "row_count": len(rows),
                "candidate_id": "composition",
            }
        )
    manifest = {
        "schema_version": "strategy_composition_bundle.v1",
        "status": "artifacts_ready",
        "run_id": run_id,
        "validation": {"status": "valid"},
        "config": {"schema_version": "strategy_composition.v1"},
        "identities": [
            {
                "run_id": "source-a",
                "candidate_id": "example:single_backtest:fixed",
                "result_hash": "sha256:" + "1" * 64,
                "parameter_hash": "sha256:" + "2" * 64,
                "data_version": "mdbv3-sha256-" + "3" * 64,
            }
        ],
        "weights_bps": [10000],
        "start_time_ms": times[0],
        "end_time_ms": times[-1],
        "observation_count": len(times),
        "metric_contract_version": "composition_metrics.v2",
        "artifacts": records,
    }
    manifest_path = directory / "manifest.json"
    manifest_path.write_text(json.dumps(manifest, sort_keys=True, separators=(",", ":")), encoding="utf-8")
    artifacts.insert(
        0,
        {
            "path": manifest_path,
            "artifact_type": "composition_manifest",
            "schema_version": manifest["schema_version"],
            "row_count": 1,
            "candidate_id": "composition",
        },
    )
    registry.publish_result_package(
        run_id=run_id,
        workflow="strategy_composition",
        candidates=[{"candidate_id": "composition"}],
        artifacts=artifacts,
    )


def _job(saved: SavedCompositionResults):
    identity = saved.selection("saved-composition")["saved_composition_identity"]
    return {
        "schema_version": "strategy_composition_job.v2",
        "name": "Saved window",
        "execution_mode": "analyze_saved",
        "saved_composition_identity": identity,
        "analysis_window": {"start_time_ms": 1500, "end_time_ms": 3500},
        "calculation": {
            "schema_version": "strategy_composition_analysis.v2",
            "risk_free_rate_annual": 0.04,
            "minimum_acceptable_return_annual": 0.0,
            "interval_boundary": "left_open_right_closed",
            "initial_allocation_fee_policy": "no_initial_allocation_fee",
        },
    }


@pytest.fixture
def admitted(tmp_path, monkeypatch):
    registry = AppRegistry(tmp_path)
    _save_parent(registry)
    with registry.result_dependencies._transaction() as connection:
        connection.execute(
            "INSERT INTO result_dependencies VALUES (?, ?, ?, ?, 'retained')",
            (
                "saved-composition",
                "source-a",
                "example:single_backtest:fixed",
                "sha256:" + "1" * 64,
            ),
        )
    monkeypatch.setattr(
        CompositionSources,
        "describe",
        lambda self, run_id, candidate_id, weight_bps, expected_identity=None: {
            "identity": expected_identity,
            "weight_bps": weight_bps,
            "tables": {
                "execution_equity_curve": {"content_hash": "sha256:" + "4" * 64},
                "asset_pnl_ledger": {"content_hash": "sha256:" + "5" * 64},
            },
        },
    )
    saved = SavedCompositionResults(registry)
    return registry, saved, _job(saved)


def test_v1_contract_remains_strict_and_v2_is_discriminated(admitted):
    _, _, job = admitted
    validate_composition_job(job)
    changed = copy.deepcopy(job)
    changed["unknown"] = True
    with pytest.raises(ValueError, match="Invalid saved composition analysis job"):
        validate_composition_job(changed)
    changed = copy.deepcopy(job)
    changed["schema_version"] = "strategy_composition_job.v1"
    with pytest.raises(ValueError, match="Invalid composition job config"):
        validate_composition_job(changed)


@pytest.mark.parametrize(
    "mutate,message",
    [
        (lambda job: job["analysis_window"].update(start_time_ms=3501), "Invalid inclusive UTC"),
        (lambda job: job["calculation"].update(initial_allocation_fee_policy="charge_entry"), "Invalid saved analysis"),
        (lambda job: job["calculation"].update(minimum_acceptable_return_annual=float("nan")), "Invalid saved analysis"),
    ],
)
def test_window_rates_and_fee_policy_are_strict(admitted, mutate, message):
    _, _, job = admitted
    mutate(job)
    with pytest.raises(ValueError, match=message):
        validate_composition_job(job)


@pytest.mark.parametrize(
    "field,value",
    [
        ("start_time_ms", INT64_MIN - 1),
        ("end_time_ms", INT64_MAX + 1),
    ],
)
def test_analysis_window_rejects_values_outside_signed_int64(admitted, field, value):
    _, _, job = admitted
    job["analysis_window"][field] = value
    with pytest.raises(SavedCompositionError) as raised:
        validate_composition_job(job)
    assert raised.value.code == "composition_analysis_window_invalid"
    assert raised.value.status == 400


@pytest.mark.parametrize(
    "field",
    ["risk_free_rate_annual", "minimum_acceptable_return_annual"],
)
def test_enormous_json_integer_rate_is_typed_bad_request(admitted, field):
    _, _, job = admitted
    job["calculation"][field] = 10**10000
    with pytest.raises(SavedCompositionError) as raised:
        validate_composition_job(job)
    assert raised.value.code == "composition_analysis_calculation_invalid"
    assert raised.value.status == 400


def test_output_identity_is_a_versioned_manifest_projection(admitted):
    _, saved, _ = admitted
    _, manifest, record = saved._parent("saved-composition")
    projected = saved._output_hash(manifest)
    assert COMPOSITION_OUTPUT_IDENTITY_ALGORITHM == "strategy_composition_output_identity.v1"
    assert projected.startswith("sha256:")
    assert projected != record["content_hash"]


def test_admission_echoes_effective_saved_rows_and_verified_roles(admitted):
    _, saved, job = admitted
    descriptor = saved.admit(job)
    assert descriptor["requested_window"] == {"start_time_ms": 1500, "end_time_ms": 3500}
    assert descriptor["effective_window"] == {"start_time_ms": 2000, "end_time_ms": 3000}
    assert set(descriptor["parent_roles"]) == PARENT_REQUIRED_ROLES
    assert descriptor["calculation"]["interval_boundary"] == "left_open_right_closed"
    assert descriptor["calculation"]["initial_allocation_fee_policy"] == "no_initial_allocation_fee"


def test_single_saved_row_window_is_admitted_without_python_return_invention(admitted):
    _, saved, job = admitted
    job["analysis_window"] = {"start_time_ms": 2500, "end_time_ms": 3500}
    descriptor = saved.admit(job)
    assert descriptor["effective_window"] == {
        "start_time_ms": 3000,
        "end_time_ms": 3000,
    }
    assert descriptor["calculation"]["initial_allocation_fee_policy"] == (
        "no_initial_allocation_fee"
    )
    assert "metrics" not in descriptor


def test_empty_saved_window_is_typed_insufficient(admitted):
    _, saved, job = admitted
    job["analysis_window"] = {"start_time_ms": 5000, "end_time_ms": 6000}
    with pytest.raises(SavedCompositionError) as raised:
        saved.admit(job)
    assert raised.value.code == "analysis_window_insufficient"


@pytest.mark.parametrize("field", ["composition_output_hash", "manifest_content_hash", "result_package_hash"])
def test_parent_identity_tamper_is_rejected(admitted, field):
    _, saved, job = admitted
    job["saved_composition_identity"][field] = "sha256:" + "f" * 64
    with pytest.raises(SavedCompositionError, match="identity changed"):
        saved.admit(job)


def test_missing_pinned_source_ledger_fails_closed(admitted, monkeypatch):
    _, saved, job = admitted
    monkeypatch.setattr(
        CompositionSources,
        "describe",
        lambda *args, **kwargs: (_ for _ in ()).throw(ValueError("asset_pnl_ledger missing")),
    )
    with pytest.raises(SavedCompositionError) as raised:
        saved.admit(job)
    assert raised.value.code == "saved_composition_boundary_evidence_insufficient"


def test_parent_must_retain_exact_source_ledger_identity(admitted):
    registry, saved, job = admitted
    with registry.result_dependencies._transaction() as connection:
        connection.execute(
            "UPDATE result_dependencies SET state='reserved' WHERE dependent_run_id=?",
            ("saved-composition",),
        )
    with pytest.raises(SavedCompositionError) as raised:
        saved.admit(job)
    assert raised.value.code == "saved_composition_boundary_evidence_insufficient"


def test_parent_package_change_during_role_admission_fails_closed(admitted, monkeypatch):
    registry, saved, job = admitted
    original = saved._verified_role
    changed = False

    def mutate_after_role(run_id, package, manifest, role):
        nonlocal changed
        descriptor = original(run_id, package, manifest, role)
        if not changed:
            changed = True
            package_path = registry.result_packages.commit_path(run_id)
            package_path.write_bytes(package_path.read_bytes() + b"\n")
        return descriptor

    monkeypatch.setattr(saved, "_verified_role", mutate_after_role)
    with pytest.raises(SavedCompositionError) as raised:
        saved.admit(job)
    assert raised.value.code == "saved_composition_parent_changed"


def test_v2_reserves_parent_and_calls_only_typed_analysis_rpc(admitted, monkeypatch):
    registry, _, job = admitted
    calls = []
    monkeypatch.setattr(
        "app.runtime.composition_service.run_strategy_composition_files",
        lambda *args, **kwargs: pytest.fail("v1 allocation RPC must not run"),
    )
    import runtime_transport.rust_core_bridge as bridge

    monkeypatch.setattr(
        bridge,
        "run_strategy_composition_analysis_files",
        lambda request, progress_callback=None: calls.append(request)
        or {
            "schema_version": "strategy_composition_analysis_bundle_ref.v2",
            "status": "artifacts_ready",
            "run_id": request["run_id"],
        },
        raising=False,
    )
    with pytest.raises(SavedCompositionError) as raised:
        CompositionService(registry).run(job, lambda *_: None)
    assert raised.value.code == "composition_analysis_publication_invalid"
    assert len(calls) == 1
    assert calls[0]["parent"]["run_id"] == "saved-composition"
    assert calls[0]["effective_window"] == {"start_time_ms": 2000, "end_time_ms": 3000}
    assert registry.result_dependencies.dependents("saved-composition") == []
    failed = registry.load_registry_entry(calls[0]["run_id"])
    assert failed["status"] == "failed"
    assert not registry.result_packages.commit_path(calls[0]["run_id"]).exists()


def test_analysis_parent_pin_allows_nested_parent_without_changing_v1_reserve(admitted):
    registry, saved, job = admitted
    descriptor = saved.reserve_parent("analysis-child", job)
    assert descriptor["parent"]["run_id"] == "saved-composition"
    assert registry.result_dependencies.dependents("saved-composition") == ["analysis-child"]
    registry.result_dependencies.release_reservation("analysis-child")


def test_http_selection_and_idempotent_analysis_submission(admitted):
    registry, _, job = admitted

    class Scheduler:
        server_session_id = "session-23a"

        def __init__(self):
            self.calls = []

        def submit_batch(self, module, paths):
            self.calls.append((module, paths))
            return {"batch_id": "analysis-batch", "status": "queued"}

        def get_batch(self, batch_id):
            return {"batch_id": batch_id, "status": "queued"}

    class Service:
        repo_root = registry.repo_root
        scheduler = Scheduler()

        def __init__(self):
            self.registry = registry

    service = Service()
    app = FastAPI()
    app.include_router(composition_router(service))
    client = TestClient(app)
    selected = client.get(
        "/api/app/compositions/analysis/sources/saved-composition/selection"
    )
    assert selected.status_code == 200
    assert "path" not in selected.text
    headers = {"Idempotency-Key": "analysis-intent"}
    first = client.post("/api/app/compositions/analysis", json=job, headers=headers)
    second = client.post("/api/app/compositions/analysis", json=job, headers=headers)
    assert first.status_code == second.status_code == 200
    assert first.json()["batch_id"] == second.json()["batch_id"] == "analysis-batch"
    assert len(service.scheduler.calls) == 1


def test_http_enormous_rate_returns_typed_400_without_scheduler_call(admitted):
    registry, _, job = admitted

    class Scheduler:
        server_session_id = "session-23a"
        calls = []

        def submit_batch(self, module, paths):
            self.calls.append((module, paths))
            return {"batch_id": "unexpected", "status": "queued"}

    class Service:
        repo_root = registry.repo_root
        scheduler = Scheduler()

        def __init__(self):
            self.registry = registry

    app = FastAPI()
    service = Service()
    app.include_router(composition_router(service))
    job["calculation"]["risk_free_rate_annual"] = 10**400
    response = TestClient(app).post(
        "/api/app/compositions/analysis",
        json=job,
        headers={"Idempotency-Key": "enormous-rate"},
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "composition_analysis_calculation_invalid"
    assert service.scheduler.calls == []


def test_analysis_rpc_reports_capability_error_without_v1_fallback(monkeypatch):
    import runtime_transport.rust_core_bridge as bridge

    monkeypatch.setattr(
        bridge._ENGINE_SERVICE_CLIENT,
        "request",
        lambda command, payload, timeout: {"operations": ["strategy_composition_files"]},
    )
    monkeypatch.setattr(
        bridge._ENGINE_SERVICE_CLIENT,
        "execute",
        lambda *args, **kwargs: pytest.fail("unsupported v2 operation must not execute"),
    )
    with pytest.raises(EngineServiceError) as raised:
        bridge.run_strategy_composition_analysis_files({"schema_version": "v2"})
    assert raised.value.code == "composition_analysis_engine_unavailable"


@pytest.mark.parametrize("timestamp,has_row", [(3000, True), (3500, False)])
def test_equal_requested_bounds_select_state_or_typed_empty(admitted, timestamp, has_row):
    _, saved, job = admitted
    job["analysis_window"] = {"start_time_ms": timestamp, "end_time_ms": timestamp}
    if has_row:
        descriptor = saved.admit(job)
        assert descriptor["effective_window"] == job["analysis_window"]
        assert descriptor["calculation"]["initial_allocation_fee_policy"] == "no_initial_allocation_fee"
        assert "metrics" not in descriptor
    else:
        with pytest.raises(SavedCompositionError) as raised:
            saved.admit(job)
        assert raised.value.code == "analysis_window_insufficient"


def test_reconfigure_rejects_conflicting_risk_free_rate_as_typed_400(admitted):
    _, _, saved_job = admitted
    job = {
        "schema_version": "strategy_composition_job.v2", "name": "Reconfigure",
        "execution_mode": "reconfigure_new",
        "analysis_window": saved_job["analysis_window"],
        "calculation": saved_job["calculation"],
        "config": {"schema_version": "strategy_composition.v1", "mode": "initial_only",
                   "rebalance_schedule": None, "rebalance_fee_bps": 0,
                   "risk_free_rate_annual": 0.12, "rolling_window": 3,
                   "rolling_pairs": [], "valuation_mode": "unconverted_return_index"},
        "sources": [{"identity": {"run_id": "source-a", "candidate_id": "example:single_backtest:fixed",
                    "result_hash": "a"*64, "parameter_hash": "b"*64, "data_version": "fixture"},
                    "weight_bps": 10000}],
    }
    job["calculation"]["risk_free_rate_annual"] = 0.04
    with pytest.raises(SavedCompositionError) as raised:
        validate_composition_job(job)
    assert raised.value.code == "composition_analysis_calculation_invalid"
    assert raised.value.status == 400
    job["config"]["risk_free_rate_annual"] = 0.04
    validate_composition_job(job)


def test_analysis_reopen_routes_are_verified_read_only(admitted, monkeypatch):
    registry, _, job = admitted
    run = "analysis-reopen"
    directory = registry.build_run_paths(run)["snapshot_dir"] / "managed_artifacts" / "composition_analysis"
    directory.mkdir(parents=True)
    records, artifacts = {}, []
    for role, rows in {
        "composition_analysis_equity": [{"time_ms": 3000, "equity": 100.0, "period_return": None}],
        "composition_analysis_trade_attribution": [{"source_index": 0, "trade_id": "proof-cycle", "net_pnl": 1.25}],
    }.items():
        path = directory / (role + ".parquet")
        pq.write_table(pa.Table.from_pylist(rows), path)
        records[role] = {"file": path.name, "content_hash": _hash(path), "size_bytes": path.stat().st_size, "row_count": len(rows)}
        artifacts.append({"path": path, "artifact_type": role, "schema_version": "strategy_composition_analysis_tables.v2", "row_count": len(rows), "candidate_id": "composition"})
    manifest = {"schema_version": "strategy_composition_analysis_bundle.v2", "run_id": run,
        "status": "artifacts_ready", "execution_mode": "analyze_saved", "validation": {"status": "valid"},
        "parent": job["saved_composition_identity"], "requested_window": job["analysis_window"],
        "effective_window": {"start_time_ms": 3000, "end_time_ms": 3000}, "return_interval_count": 0,
        "metrics": {"total_return": {"value": None, "unavailable_reason": "no_return_observations"}},
        "metric_definitions": {}, "correlations": [], "rolling_correlations": [],
        "parent_package": {"relative_path": "private-parent-path"},
        "parent_manifest": {"relative_path": "private-manifest-path"},
        "consumed_parent_roles": {"private": {"relative_path": "private-role-path"}}, "artifacts": records}
    path = directory / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    artifacts.append({"path": path, "artifact_type": "composition_analysis_manifest", "schema_version": manifest["schema_version"], "row_count": 1, "candidate_id": "composition"})
    registry.publish_result_package(run_id=run, workflow="strategy_composition_analysis", candidates=[{"candidate_id": "composition"}], artifacts=artifacts)
    registry.write_registry_entry({"run_id": run, "module": "composition", "workflow": "strategy_composition_analysis", "status": "completed", "semantic_label": "Saved analysis", "created_at": "2026-09-09T00:00:00Z"})
    before = {p: _hash(p) for p in directory.rglob("*") if p.is_file()}
    class Scheduler:
        def submit_batch(self, *args, **kwargs): pytest.fail("reopen must never enqueue")
    class Service:
        repo_root = registry.repo_root
        scheduler = Scheduler()
        def __init__(self): self.registry = registry
    app = FastAPI()
    app.include_router(composition_router(Service()))
    client = TestClient(app)
    for _ in range(2):
        response = client.get(f"/api/app/compositions/{run}")
        assert response.status_code == 200, response.text
        body = response.json()
        assert body["metrics"] == manifest["metrics"]
        assert "private-" not in response.text
        chart = client.get(f"/api/app/compositions/{run}/charts")
        assert chart.status_code == 200, chart.text
        assert chart.json()["equity"][0]["time_ms"] == 3000
        assert chart.json()["source_observations"] == 1
        table = client.get(f"/api/app/compositions/{run}/tables/composition_analysis_trade_attribution")
        assert table.status_code == 200, table.text
        assert table.json()["rows"][0]["net_pnl"] == 1.25
        catalog = client.get("/api/app/compositions/catalog?kind=results")
        assert catalog.status_code == 200, catalog.text
        assert any(row["run_id"] == run and row["workflow"] == "strategy_composition_analysis" for row in catalog.json()["rows"])
    assert before == {p: _hash(p) for p in directory.rglob("*") if p.is_file()}
    table_path = directory / "composition_analysis_equity.parquet"
    table_path.write_bytes(table_path.read_bytes() + b"tamper")
    assert client.get(f"/api/app/compositions/{run}/charts").status_code == 422
