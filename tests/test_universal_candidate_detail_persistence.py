from __future__ import annotations

import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.api.app import create_app
from app.api.backtest_detail_contract import (
    BacktestDetailContractService,
    BacktestDetailUnavailableError,
)
from app.api.shared_chart_series import SharedChartSeriesStore
from app.api.service import AppAPIService
from app.api.payload_builders.payload_support import PARAMETER_HEATMAP_SCHEMA_VERSION
from app.runtime.candidate_detail_locator import (
    CandidateDetailLocatorError,
    validate_candidate_detail_locator,
)
from app.runtime.runtime import AppRuntimeService
from app.runtime.registry import AppRegistry


def _write_tiny_detail(
    registry: AppRegistry,
    run_id: str,
    candidate_id: str,
) -> Path:
    paths = registry.build_run_paths(run_id)
    result_hash = (candidate_id.encode("utf-8").hex() * 64)[:64]
    safe_id = candidate_id.replace(":", "_")
    canonical_path = paths["snapshot_dir"] / f"canonical-{safe_id}.json"
    canonical_path.write_text(
        json.dumps(
            {
                "schema_version": "canonical_result_bundle.v1",
                "validation": {"status": "valid"},
                "result_hashes": [result_hash],
            }
        ),
        encoding="utf-8",
    )
    payload = {
        "schema_version": "backtest_detail_bundle.v3",
        "contract_id": "lo2cin4bt.backtest_detail_bundle.v3",
        "run_id": run_id,
        "backtest_id": candidate_id,
        "result_type": "single_asset",
        "ohlc": [
            {
                "time": "2024-01-01",
                "open": 100.0,
                "high": 101.0,
                "low": 99.0,
                "close": 100.5,
            }
        ],
        "source_hashes": [result_hash],
        "artifact_source_refs": [str(canonical_path)],
    }
    path = paths["chart_payload_dir"] / f"backtest_detail_{safe_id}.json"
    store = SharedChartSeriesStore(registry)
    store.write_json(path, store.compact_backtest_detail(run_id, payload))
    return path


def test_new_matrix_persistence_writes_locator_for_every_candidate_and_reopens(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id = "tiny-matrix-run"
    candidate_ids = [
        "tiny_strategy:parameter_matrix:candidate_1",
        "tiny_strategy:parameter_matrix:candidate_2",
    ]
    runtime = AppRuntimeService(tmp_path)
    path = runtime._write_portfolio_matrix_summary(  # pylint: disable=protected-access
        run_id,
        {
            "portfolio_matrix_summary": {
                "schema_version": "portfolio_matrix_summary.v1",
                "variant_count": len(candidate_ids),
                "row_count": len(candidate_ids),
                "coverage": "all_candidates",
                "rows": [
                    {
                        "backtest_id": candidate_id,
                        "total_return": 0.01,
                        **(
                            {"candidate_detail_artifact": {"schema_version": "v1"}}
                            if candidate_id == candidate_ids[1]
                            else {}
                        ),
                    }
                    for candidate_id in candidate_ids
                ],
            }
        },
    )

    assert path is not None
    persisted = json.loads(path.read_text(encoding="utf-8"))
    for candidate_id in candidate_ids:
        locator = next(
            row["candidate_detail_locator"]
            for row in persisted["rows"]
            if row["backtest_id"] == candidate_id
        )
        assert validate_candidate_detail_locator(
            locator, run_id=run_id, candidate_id=candidate_id
        )["reader"] == "shared_backtest_detail_reader.v1"

    registry = AppRegistry(tmp_path)
    detail_paths = [
        _write_tiny_detail(registry, run_id, candidate_id)
        for candidate_id in candidate_ids
    ]
    registry.result_packages.publish(
        run_id=run_id,
        workflow="matrix",
        candidates=[{"candidate_id": candidate_id} for candidate_id in candidate_ids],
        artifacts=[
            {
                "path": path,
                "artifact_type": "backtest_detail_index",
                "schema_version": "backtest_detail_index.v2",
                "row_count": 1,
                "candidate_id": candidate_id,
            }
            for candidate_id, path in zip(candidate_ids, detail_paths)
        ],
    )
    paths = registry.build_run_paths(run_id)
    (paths["chart_payload_dir"] / "parameter_heatmap_payload.json").write_text(
        json.dumps(
            {
                "schema_version": PARAMETER_HEATMAP_SCHEMA_VERSION,
                "run_id": run_id,
                "rows": [
                    {
                        "backtest_id": candidate_id,
                        "candidate_detail_locator": next(
                            row["candidate_detail_locator"]
                            for row in persisted["rows"]
                            if row["backtest_id"] == candidate_id
                        ),
                    }
                    for candidate_id in candidate_ids
                ],
            }
        ),
        encoding="utf-8",
    )
    overview_path = paths["snapshot_dir"] / "tiny_metrics_overview.json"
    overview_path.write_text(
        json.dumps(
            {
                "strategy_summary": {
                    "time_context": {"stream": "daily"},
                },
                "annualization": {"periods_per_year": 252},
                "rows": [
                    {
                        "backtest_id": candidate_id,
                        "projected_session_count": 1,
                        "projected_return_interval_count": 0,
                    }
                    for candidate_id in candidate_ids
                ],
            }
        ),
        encoding="utf-8",
    )
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: {})
    fresh_reader = AppAPIService(tmp_path)
    fresh_reader.metrics_contract_payload.load = lambda _run_id: json.loads(
        overview_path.read_text(encoding="utf-8")
    )

    for candidate_id in candidate_ids:
        with pytest.raises(Exception, match="committed result package"):
            fresh_reader.parameter_matrix_candidate_detail(run_id, candidate_id)


def test_new_single_run_result_reopens_after_fresh_reader(tmp_path: Path) -> None:
    run_id = "tiny-single-run"
    candidate_id = "tiny_strategy:single_backtest:fixed"
    registry = AppRegistry(tmp_path)
    detail_path = _write_tiny_detail(registry, run_id, candidate_id)
    shared_artifacts = []
    for shared_path in registry.resolve_run_paths(run_id)["shared_series_dir"].rglob("*.json"):
        shared_payload = json.loads(shared_path.read_text(encoding="utf-8"))
        shared_artifacts.append(
            {
                "path": shared_path,
                "artifact_type": "chart_shared_series_json",
                "schema_version": str(shared_payload["schema_version"]),
                "row_count": 1,
            }
        )
    registry.result_packages.publish(
        run_id=run_id,
        workflow="single",
        candidates=[{"candidate_id": candidate_id}],
        artifacts=[
            {
                "path": detail_path,
                "artifact_type": "backtest_detail_index",
                "schema_version": "backtest_detail_index.v2",
                "row_count": 1,
                "candidate_id": candidate_id,
            },
            *shared_artifacts,
        ],
    )

    fresh_reader = BacktestDetailContractService(AppRegistry(tmp_path))
    detail = fresh_reader.load(run_id, candidate_id)

    assert detail["run_id"] == run_id
    assert detail["backtest_id"] == candidate_id
    assert detail["schema_version"] == "backtest_detail_bundle.v3"


def test_invalid_locator_is_rejected_before_shared_reader_fallback(
    tmp_path: Path,
) -> None:
    with pytest.raises(CandidateDetailLocatorError, match="reader") as error:
        validate_candidate_detail_locator(
            {
                "schema_version": "candidate_detail_locator.v1",
                "contract_id": "lo2cin4bt.candidate_detail_locator.v1",
                "run_id": "tiny-run",
                "candidate_id": "tiny-candidate",
                "reader": "strategy_specific_reader",
                "source": "managed_rust_result_tables",
                "status": "source_tables_ready",
            },
            run_id="tiny-run",
            candidate_id="tiny-candidate",
        )

    assert error.value.code == "artifact_locator_invalid"


def test_insufficient_legacy_matrix_detail_route_returns_structured_non_500(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: {})
    app = create_app(tmp_path)
    monkeypatch.setattr(
        app.state.app_service,
        "parameter_matrix_candidate_detail",
        lambda _run_id, _candidate_id: (_ for _ in ()).throw(
            BacktestDetailUnavailableError(
                "detail_unavailable", "detail_unavailable: legacy source is insufficient"
            )
        ),
    )

    response = TestClient(app).get(
        "/api/app/metrics/tiny-run/parameter-matrix/candidates/tiny-candidate/detail"
    )

    assert response.status_code == 409
    assert response.json() == {
        "error": {
            "code": "detail_unavailable",
            "message": "detail_unavailable: legacy source is insufficient",
        }
    }
