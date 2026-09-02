from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

from app.api.candidate_detail_contract import CandidateDetailContractService
from app.runtime.candidate_detail_locator import (
    CandidateDetailLocatorError,
    load_candidate_detail_index,
)
from app.runtime.result_package import ResultPackageStore
from backtester.UnifiedBacktestRunner_backtester import (
    UnifiedBacktestRunnerBacktester,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
PROFILE_ROOT = Path(r"D:\Company\reports\trading\lo2cin4bt\_evidence\400-matrix-performance")
PROFILE_CONFIG = REPO_ROOT / "workspace/runs/strategy-run-btcusdt-binance-daily-price-n-m-sma-matrix.json"
PROFILE_BUNDLE = REPO_ROOT / (
    "outputs/app/run_snapshots/20260821_90ce0b272ad4/market_data_bundle/"
    "mdbv3-sha256-246621a4ddedf34d7db85df296ea7c99e8aafe6e17d5eb1f91c57b9233832a3e/manifest.json"
)
PROFILE_ENGINE = REPO_ROOT / "rust/lo2cin4bt_core/target/release/engine_service_cli.exe"


class _Registry:
    def __init__(self, snapshot_dir: Path):
        self.snapshot_dir = snapshot_dir
        self.result_packages = ResultPackageStore(snapshot_dir)

    def resolve_run_paths(self, run_id: str):
        return {"snapshot_dir": self.snapshot_dir}


@pytest.mark.parametrize(
    "profile_id",
    ["selection_timing_portfolio", "allocation_portfolio"],
)
def test_shared_locator_profiles_use_managed_target_and_fail_closed_outside(
    tmp_path: Path, profile_id: str
) -> None:
    """Every shared locator profile must stay inside its run-managed root."""
    managed = tmp_path / "managed_artifacts"
    managed.mkdir()
    run_id = f"locator-{profile_id}"
    candidate_id = f"{profile_id}:single_backtest:fixed"
    table_path = managed / f"{profile_id}_equity.parquet"
    pd.DataFrame(
        [{"Backtest_id": candidate_id, "Time": "2026-01-01", "Equity_value": 100.0}]
    ).to_parquet(table_path, index=False)
    manifest_path = managed / f"{profile_id}_candidate_detail_locator.json"
    manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "contract_id": "lo2cin4bt.candidate_detail_locator_manifest.v1",
                "reader": "shared_backtest_detail_reader.v1",
                "source": "managed_rust_result_tables",
                "status": "source_tables_ready",
                "run_id": run_id,
                "result_table_kernel": "rust_arrow_parquet_bundle.v1",
                "candidate_count": 1,
                "table_paths": {"equity_curve": [str(table_path)]},
                "candidates": [
                    {
                        "candidate_index": 0,
                        "candidate_id": candidate_id,
                        "tables": {"equity_curve": {"path": str(table_path)}},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    manifest_payload = manifest_path.read_text(encoding="utf-8")

    runner = UnifiedBacktestRunnerBacktester()
    bundle = {"locator_path": str(manifest_path), "run_id": run_id}
    metadata = runner._capture_shared_artifact_metadata(  # pylint: disable=protected-access
        artifact_bundle=bundle,
        managed_root=managed,
        expected_candidate_ids={candidate_id},
    )
    assert Path(metadata["index_path"]).parent == managed.resolve()
    assert load_candidate_detail_index(metadata, managed_root=managed)["tables"]

    outside_manifest = tmp_path / "repo-root" / manifest_path.name
    outside_manifest.parent.mkdir()
    outside_manifest.write_text(manifest_payload, encoding="utf-8")
    with pytest.raises(CandidateDetailLocatorError) as error:
        runner._capture_shared_artifact_metadata(  # pylint: disable=protected-access
            artifact_bundle={"locator_path": str(outside_manifest), "run_id": run_id},
            managed_root=managed,
            expected_candidate_ids={candidate_id},
        )
    assert error.value.code == "artifact_unavailable"
    assert error.value.to_payload()["stage"] == "backtester"
    assert error.value.to_payload()["details"]["substage"] == "artifact_handoff"


def test_missing_locator_does_not_resolve_to_current_repo_root(tmp_path: Path) -> None:
    """A missing producer field must fail as missing, never as Path('.')."""
    runner = UnifiedBacktestRunnerBacktester()
    with pytest.raises(
        CandidateDetailLocatorError, match="missing its shared artifact locator"
    ):
        runner._capture_shared_artifact_metadata(  # pylint: disable=protected-access
            artifact_bundle={"run_id": "missing-locator"},
            managed_root=tmp_path / "managed_artifacts",
            expected_candidate_ids={"selection_timing_portfolio:single_backtest:fixed"},
        )


def test_shared_locator_rejects_missing_equity_before_index_publication(
    tmp_path: Path,
) -> None:
    managed = tmp_path / "managed_artifacts"
    managed.mkdir()
    holdings = managed / "holdings.parquet"
    pd.DataFrame([{"Backtest_id": "candidate", "Weight": 1.0}]).to_parquet(
        holdings, index=False
    )
    locator = managed / "missing_equity_candidate_detail_locator.json"
    locator.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "run_id": "missing-equity",
                "candidate_count": 1,
                "table_paths": {"holdings": [str(holdings)]},
                "candidates": [
                    {
                        "candidate_index": 0,
                        "candidate_id": "candidate",
                        "tables": {"holdings": {"path": str(holdings)}},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    runner = UnifiedBacktestRunnerBacktester()
    with pytest.raises(CandidateDetailLocatorError) as error:
        runner._capture_shared_artifact_metadata(  # noqa: SLF001
            artifact_bundle={
                "locator_path": str(locator),
                "run_id": "missing-equity",
            },
            managed_root=managed,
            expected_candidate_ids={"candidate"},
        )

    assert error.value.code == "artifact_required_table_missing"
    assert locator.exists()
    assert not list(managed.glob("*_candidate_detail_index.parquet"))


@pytest.mark.parametrize("candidate_count", [2, 20])
def test_shared_locator_reopens_first_and_last_candidate_without_eager_json(
    tmp_path: Path, candidate_count: int
) -> None:
    run_id = f"shared-locator-{candidate_count}"
    candidate_ids = [
        f"btc_strategy:parameter_matrix:candidate_{index:02d}"
        for index in range(candidate_count)
    ]
    managed = tmp_path / "managed_artifacts"
    managed.mkdir(parents=True)
    table_paths = {}
    for table_name, rows in {
        "equity_curve": [
            {
                "Backtest_id": candidate_id,
                "Time": "2026-01-01",
                "Session_label": "2026-01-01",
                "Equity_value": 100.0 + index,
                "Portfolio_return": 0.0,
            }
            for index, candidate_id in enumerate(candidate_ids)
        ],
        "execution_equity_curve": [],
        "holdings": [],
        "rebalance_audit": [],
        "rebalance_trades": [],
        "risk_gate_events": [],
        "settlements": [],
        "bar_time_audit": [
            {
                "Backtest_id": candidate_id,
                "Section": "mappings",
                "Row_index": 0,
                "Payload": json.dumps({"candidate_id": candidate_id}),
            }
            for candidate_id in candidate_ids
        ],
    }.items():
        path = managed / f"{table_name}.parquet"
        frame = pd.DataFrame(rows)
        if "Backtest_id" not in frame.columns:
            frame = pd.DataFrame({"Backtest_id": []})
        if table_name in {"equity_curve", "bar_time_audit"} and len(frame) > 1:
            part_a = managed / f"{table_name}.part-a.parquet"
            part_b = managed / f"{table_name}.part-b.parquet"
            frame.iloc[:1].to_parquet(part_a, index=False)
            frame.iloc[1:].to_parquet(part_b, index=False)
            table_paths[table_name] = [str(part_a), str(part_b)]
        else:
            frame.to_parquet(path, index=False)
            table_paths[table_name] = str(path)

    manifest_path = managed / "candidate_detail_locator.json"
    manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "contract_id": "lo2cin4bt.candidate_detail_locator_manifest.v1",
                "reader": "shared_backtest_detail_reader.v1",
                "source": "managed_rust_result_tables",
                "status": "source_tables_ready",
                "run_id": run_id,
                "result_table_kernel": "rust_arrow_parquet_bundle.v1",
                "candidate_count": candidate_count,
                "table_paths": table_paths,
                "candidates": [
                    {"candidate_id": candidate_id, "tables": {}}
                    for candidate_id in candidate_ids
                ],
            }
        ),
        encoding="utf-8",
    )
    descriptors = [
        {
            "schema_version": "candidate_artifact_descriptor.v1",
            "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
            "artifact_type": "backtest_candidate_detail",
            "storage_mode": "shared_columnar",
            "locator_schema": "candidate_detail_locator_manifest.v1",
            "run_id": run_id,
            "candidate_id": candidate_id,
            "request_id": f"request-{index}",
            "request_hash": f"hash-{index}",
            "locator_path": str(manifest_path),
        }
        for index, candidate_id in enumerate(candidate_ids)
    ]
    matrix = {
        "run_id": run_id,
        "result": {"run_id": run_id},
        "rows": [
            {
                "backtest_id": candidate_id,
                "semantic_combo": {"n": str(index + 1)},
                "total_return": 0.1,
                "sharpe": 1.0,
                "result_validation": {
                    "schema_version": "result_validation_report.v1",
                    "status": "valid",
                    "result_schema_version": "rust_shared_result_tables.v1",
                    "result_hash": "shared-table-result",
                    "checks": [],
                    "errors": [],
                    "warnings": [],
                    "table_row_counts": {},
                },
                "candidate_detail_artifact": descriptor,
            }
            for candidate_id, descriptor, index in zip(
                candidate_ids, descriptors, range(candidate_count)
            )
        ],
    }
    _Registry(tmp_path).result_packages.publish(
        run_id=run_id,
        workflow="matrix",
        candidates=[{"candidate_id": candidate_id} for candidate_id in candidate_ids],
        artifacts=[
            {
                "path": artifact_path,
                "artifact_type": (
                    "candidate_detail_locator"
                    if artifact_path == manifest_path
                    else "shared_result_table"
                ),
                "schema_version": (
                    "candidate_detail_locator_manifest.v1"
                    if artifact_path == manifest_path
                    else "rust_shared_result_table.v1"
                ),
                "row_count": (
                    1
                    if artifact_path == manifest_path
                    else len(pd.read_parquet(artifact_path))
                ),
            }
            for artifact_path in [
                manifest_path,
                *[
                    Path(value)
                    for values in table_paths.values()
                    for value in (values if isinstance(values, list) else [values])
                ],
            ]
        ],
    )

    service = CandidateDetailContractService(_Registry(tmp_path))
    for candidate_id in (candidate_ids[0], candidate_ids[-1]):
        detail = service.load(run_id, candidate_id, matrix)
        assert detail["source"] == "shared_columnar_result_tables"
        assert detail["timeline"]["result_tables"]["equity_curve"][0]["Backtest_id"] == candidate_id
        assert detail["bar_time_audit"]["mappings"][0]["candidate_id"] == candidate_id
        assert not list((managed / "candidate_artifacts_cache").glob("*.json"))

    summary = json.dumps(matrix, ensure_ascii=False)
    assert len(summary.encode("utf-8")) < 100_000
    assert not list(managed.glob("candidate_artifacts/*.json"))

    cache_path, cache_descriptor = service.resolve_download(
        run_id, candidate_ids[0], matrix
    )
    assert cache_path.is_file()
    assert cache_descriptor["storage_mode"] == "on_demand_cache"


def _canonical_json(value: object) -> object:
    if isinstance(value, str) and value[:1] in {"[", "{"}:
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = value
        if parsed is not value:
            return _canonical_json(parsed)
    if isinstance(value, dict):
        return {str(key): _canonical_json(item) for key, item in sorted(value.items())}
    if isinstance(value, list):
        return [_canonical_json(item) for item in value]
    if hasattr(value, "item"):
        try:
            return _canonical_json(value.item())
        except (ValueError, TypeError):
            pass
    if isinstance(value, float) and pd.isna(value):
        return None
    return value


def _benchmark_fields(value: object, path: str = "") -> dict[str, object]:
    found: dict[str, object] = {}
    if isinstance(value, dict):
        for key, item in value.items():
            child_path = f"{path}.{key}" if path else str(key)
            if "benchmark" in str(key).lower():
                found[child_path] = _canonical_json(item)
            found.update(_benchmark_fields(item, child_path))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            found.update(_benchmark_fields(item, f"{path}[{index}]"))
    return found


def _persisted_rows(rows: object, candidate_id: str) -> object:
    if not isinstance(rows, list):
        return rows
    return [
        {
            "Backtest_id": candidate_id,
            **row,
        }
        if isinstance(row, dict) and "Backtest_id" not in row
        else row
        for row in rows
    ]


@pytest.mark.parametrize("candidate_count", [2, 20])
def test_shared_locator_matches_legacy_full_output_row_by_row(
    tmp_path: Path, candidate_count: int
) -> None:
    """The shared tables must reproduce every persisted candidate field and row."""
    if not PROFILE_ENGINE.is_file() or not PROFILE_BUNDLE.is_file():
        pytest.skip("sealed direct-engine fixture is unavailable")

    sys.path.insert(0, str(PROFILE_ROOT))
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from dataloader.market_data_bundle import MarketDataBundleV3
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    import runtime_transport.rust_core_bridge as rust_core_bridge

    rust_core_bridge._ENGINE_SERVICE_BIN = PROFILE_ENGINE
    rust_core_bridge._rust_source_newer_than = lambda _binary: False
    normalized = normalize_strategy_run_config(
        json.loads(PROFILE_CONFIG.read_text(encoding="utf-8"))
    )
    runner = UnifiedBacktestRunnerBacktester()
    portfolio_config = runner._portfolio_config_from_normalized(normalized)
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config, raw_config=normalized
    )[:candidate_count]
    base_request = build_engine_request(
        json.loads(PROFILE_CONFIG.read_text(encoding="utf-8")),
        request_id=f"equality-base-{candidate_count}",
    )
    requests = runner._resolved_engine_requests_for_variants(
        engine_request=base_request, variants=variants
    )
    bundle = MarketDataBundleV3.open(PROFILE_BUNDLE)
    plan = build_matrix_workload_plan(
        candidate_count=candidate_count,
        row_count=3287,
        symbol_count=1,
        route="parameter_matrix",
        result_materialization="full",
        artifact_retention=candidate_count,
    ).to_dict()
    _ENGINE_SERVICE_CLIENT.close(graceful=False)
    _ENGINE_SERVICE_CLIENT.start()
    try:
        full_response = _ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
            requests,
            bundle.read_manifest(),
            market_data_bundle_root=str(bundle.manifest_path.parent),
            result_materialization="full",
            timeout=None,
            workload_plan=plan,
        )
        managed = tmp_path / "managed_artifacts"
        managed.mkdir()
        run_id = f"equality_{candidate_count}"
        shared_response = _ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
            requests,
            bundle.read_manifest(),
            market_data_bundle_root=str(bundle.manifest_path.parent),
            artifact_output_dir=str(managed),
            artifact_run_id=run_id,
            result_materialization="summary_only",
            timeout=None,
            workload_plan=plan,
        )
    finally:
        _ENGINE_SERVICE_CLIENT.close(graceful=False)

    full_result = full_response["result"]
    shared_result = shared_response["result"]
    full_candidates = full_result["results"]
    shared_candidates = shared_result["results"]
    descriptors = shared_result.get("candidate_artifact_index")
    if descriptors is None:
        descriptors = shared_response["result"]["result"]["candidate_artifact_index"]
    assert [item["candidate_id"] for item in full_candidates] == [
        item["candidate_id"] for item in shared_candidates
    ]
    assert [item["candidate_id"] for item in shared_candidates] == [
        item["candidate_id"] for item in descriptors
    ]
    full_audits = full_response.get("bar_time_audits")
    assert isinstance(full_audits, list)

    matrix = {
        "run_id": run_id,
        "result": {"run_id": run_id},
        "rows": [
            {
                **candidate,
                "backtest_id": candidate["candidate_id"],
                "semantic_combo": candidate.get("resolved_params", {}),
                "candidate_detail_artifact": descriptor,
            }
            for candidate, descriptor in zip(shared_candidates, descriptors)
        ],
    }
    _Registry(tmp_path).result_packages.publish(
        run_id=run_id,
        workflow="matrix",
        candidates=[{"candidate_id": item["candidate_id"]} for item in shared_candidates],
        artifacts=[],
    )
    service = CandidateDetailContractService(_Registry(tmp_path))
    for full_candidate, shared_candidate in zip(full_candidates, shared_candidates):
        candidate_id = full_candidate["candidate_id"]
        detail = service.load(run_id, candidate_id, matrix)
        for key in (
            "candidate_id",
            "resolved_params",
            "final_equity",
            "total_return",
            "cagr",
            "sharpe",
            "max_drawdown",
            "intraday_max_drawdown",
            "average_turnover",
            "average_gross_exposure",
            "exposure_ratio",
            "days",
            "active_rebalances",
            "nonzero_return_days",
            "result_validation",
        ):
            assert _canonical_json(detail["result"][key]) == _canonical_json(
                full_candidate[key]
            ), f"{candidate_id}: result field mismatch: {key}"

        full_tables = full_candidate["timeline"]["result_tables"]
        shared_tables = detail["timeline"]["result_tables"]
        for table_name in (
            "equity_curve",
            "execution_equity_curve",
            "holdings",
            "rebalance_audit",
            "rebalance_trades",
            "risk_gate_events",
            "settlements",
        ):
            assert _canonical_json(shared_tables.get(table_name, [])) == _canonical_json(
                _persisted_rows(full_tables.get(table_name, []), candidate_id)
            ), f"{candidate_id}: table row mismatch: {table_name}"

            full_audit = next(
                item["audit"]
                for item in full_audits
                if item["candidate_id"] == candidate_id
            )
            full_audit = {"candidate_id": candidate_id, **full_audit}
        assert _canonical_json(detail["bar_time_audit"]) == _canonical_json(full_audit), (
            f"{candidate_id}: bar-time audit mismatch"
        )
        assert _benchmark_fields(full_candidate) == _benchmark_fields(detail), (
            f"{candidate_id}: benchmark field mismatch"
        )
