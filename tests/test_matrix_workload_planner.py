from __future__ import annotations

import ast
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest


def test_shared_locator_list_of_parts_validates_all_tables_without_reading_parquet(
    tmp_path: Path,
) -> None:
    from app.runtime.candidate_detail_locator import (
        CandidateDetailLocatorError,
        resolve_shared_locator_table_paths,
    )

    managed_root = tmp_path / "managed"
    managed_root.mkdir()
    table_names = (
        "bar_time_audit",
        "equity_curve",
        "execution_equity_curve",
        "holdings",
        "rebalance_audit",
        "rebalance_trades",
        "risk_gate_events",
        "settlements",
    )
    table_paths = {}
    for table_name in table_names:
        parts = []
        for candidate_index in range(2):
            path = managed_root / f"candidate_{candidate_index}_{table_name}.parquet"
            path.write_bytes(b"parquet-placeholder")
            parts.append(str(path))
        table_paths[table_name] = parts

    resolved = resolve_shared_locator_table_paths(
        table_paths,
        managed_root=managed_root,
        allow_scalar=False,
    )
    assert set(resolved) == set(table_names)
    assert all(len(parts) == 2 for parts in resolved.values())

    outside = tmp_path / "outside.parquet"
    outside.write_bytes(b"outside")
    invalid_shapes = [
        {**table_paths, "equity_curve": str(outside)},
        {**table_paths, "equity_curve": [str(outside)]},
        {**table_paths, "equity_curve": [str(managed_root / "missing.parquet")]},
        {**table_paths, "equity_curve": {"path": table_paths["equity_curve"][0]}},
    ]
    for invalid in invalid_shapes:
        with pytest.raises(CandidateDetailLocatorError):
            resolve_shared_locator_table_paths(
                invalid,
                managed_root=managed_root,
                allow_scalar=False,
            )


@pytest.mark.parametrize("materialization", ["summary_only", "full", "full_invalid"])
def test_summary_only_accepts_rust_durable_artifact_bundle_with_locator_index(
    tmp_path: Path, monkeypatch: Any, materialization: str
) -> None:
    """Rust may return the transport bundle metadata alongside compact rows.

    The detailed parquet files stay on disk; this test deliberately provides
    only their paths and checks that Python does not materialize their content.
    """
    from contextlib import nullcontext
    invalid_native_proof = materialization == "full_invalid"
    if invalid_native_proof:
        materialization = "full"
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from utils.filename_utils import artifact_run_id_from_canonical_id
    import runtime_transport.rust_core_bridge as rust_core_bridge

    output_dir = tmp_path / "managed"
    output_dir.mkdir()
    locator_path = output_dir / "candidate_detail_locator.json"
    table_names = (
        "bar_time_audit", "equity_curve", "execution_equity_curve", "holdings",
        "rebalance_audit", "rebalance_trades", "risk_gate_events", "settlements",
    )
    candidate_ids = [
        f"matrix:parameter_matrix:candidate_{index}" for index in range(2 if materialization == "full" else 24)
    ]
    table_paths = {table_name: [] for table_name in table_names}
    candidate_tables = {}
    for candidate_index, candidate_id in enumerate(candidate_ids):
        candidate_tables[candidate_id] = {}
        for table_name in table_names:
            path = output_dir / f"candidate_{candidate_index}_{table_name}.parquet"
            path.write_bytes(b"parquet-placeholder")
            table_paths[table_name].append(str(path))
            candidate_tables[candidate_id][table_name] = {"path": str(path)}
    locator_path.write_text(json.dumps({
        "schema_version": "candidate_detail_locator_manifest.v1",
        "run_id": artifact_run_id_from_canonical_id("matrix:parameter_matrix:fixed"),
        "candidate_count": len(candidate_ids),
        "candidates": [
            {"candidate_index": index, "candidate_id": candidate_id,
             "tables": candidate_tables[candidate_id]}
            for index, candidate_id in enumerate(candidate_ids)
        ],
        "table_paths": table_paths,
    }), encoding="utf-8")
    requests = [
        {
            "request_id": f"request-{index}",
            "request_hash": "a" * 64,
        }
        for index in range(len(candidate_ids))
    ]
    descriptors = [
        {
            "schema_version": "candidate_artifact_descriptor.v1",
            "candidate_id": candidate_id,
            "request_id": request["request_id"],
            "request_hash": request["request_hash"],
            "storage_mode": "shared_columnar",
            "locator_schema": "candidate_detail_locator_manifest.v1",
            "locator_path": str(locator_path),
            "bundle_paths": {table_name: parts[0] for table_name, parts in table_paths.items()},
            "bundle_parts": table_paths,
        }
        for candidate_id, request in zip(candidate_ids, requests)
    ]
    items = [
        {
            "candidate_id": candidate_id,
            "final_equity": 1.0,
            "total_return": 0.0,
            "active_rebalances": 0,
            "average_turnover": 0.0,
            "average_gross_exposure": 0.0,
            "days": 1,
            "result_validation": {
                "schema_version": "result_validation_report.v1",
                "status": "valid",
                "result_hash": "b" * 64,
            },
        }
        for candidate_id in candidate_ids
    ]
    batch = {
        "execution_mode": "grouped",
        "shape": "signal_timeline",
        "result": {
            "results": items,
            "candidate_artifact_index": descriptors,
            "artifact_bundle": {
                "schema_version": "rust_portfolio_result_bundle.v1",
                "artifact_type": "rust_single_asset_signal_matrix_bundle",
                "run_id": artifact_run_id_from_canonical_id("matrix:parameter_matrix:fixed"),
                "candidate_count": len(candidate_ids),
                "bundle_paths": {table_name: parts[0] for table_name, parts in table_paths.items()},
                "bundle_parts": table_paths,
            },
        },
    }

    class _FakeClient:
        def execute_engine_request_batch(self, *_args: Any, **_kwargs: Any) -> dict[str, Any]:
            assert _kwargs["artifact_run_id"] == artifact_run_id_from_canonical_id(
                "matrix:parameter_matrix:fixed"
            )
            assert _kwargs["result_materialization"] == materialization
            return batch

    if materialization == "full":
        batch["shape"] = "reset_timer"
        if invalid_native_proof:
            batch["result"]["results"][0]["result_validation"]["status"] = "invalid"
        batch["result"].pop("candidate_artifact_index")
        batch["result"]["artifact_bundle"]["locator_path"] = str(locator_path)

    locator_reads = 0
    run_level_path_set_calls = 0
    candidate_path_validation_calls = 0
    from runtime_contracts import candidate_detail_locator as locator_io
    original_read_text = locator_io.io_read_text

    def count_locator_reads(path: Path, *args: Any, **kwargs: Any) -> str:
        nonlocal locator_reads
        if path.resolve() == locator_path.resolve():
            locator_reads += 1
        return original_read_text(path, *args, **kwargs)

    monkeypatch.setattr(locator_io, "io_read_text", count_locator_reads)
    original_build_path_set = UnifiedBacktestRunnerBacktester._build_shared_approved_path_set
    original_validate_candidate_refs = UnifiedBacktestRunnerBacktester._validate_shared_candidate_table_refs

    def count_run_level_path_set(self: Any, context: dict[str, Any]) -> frozenset[Path]:
        nonlocal run_level_path_set_calls
        run_level_path_set_calls += 1
        return original_build_path_set(context)

    def count_candidate_path_validation(
        self: Any, candidate_ref: Any, approved_paths: frozenset[Path]
    ) -> set[Path]:
        nonlocal candidate_path_validation_calls
        candidate_path_validation_calls += 1
        return original_validate_candidate_refs(candidate_ref, approved_paths)

    monkeypatch.setattr(
        UnifiedBacktestRunnerBacktester,
        "_build_shared_approved_path_set",
        count_run_level_path_set,
    )
    monkeypatch.setattr(
        UnifiedBacktestRunnerBacktester,
        "_validate_shared_candidate_table_refs",
        count_candidate_path_validation,
    )
    monkeypatch.setattr(rust_core_bridge, "_ENGINE_SERVICE_CLIENT", _FakeClient())
    runner = UnifiedBacktestRunnerBacktester()
    persisted_reports = []
    if materialization == "full":
        def save_native_proof(**kwargs: Any) -> list[str]:
            for item in kwargs["items"]:
                persisted_reports.append(runner._required_result_validation(item["result_validation"]))
            return []
        monkeypatch.setattr(runner, "_export_rust_direct_signal_bundle_metadata", save_native_proof)
        monkeypatch.setattr(runner, "_multi_asset_result_from_rust_compact",
                            lambda **kwargs: pytest.fail("Full matrix must not build dense objects"))
        monkeypatch.setattr(pd, "read_parquet",
                            lambda *args, **kwargs: pytest.fail("No complete table read"))
    variants = [
        {"config": {"strategy_id": candidate_id}}
        for candidate_id in candidate_ids
    ]
    runner._resolved_engine_requests_for_variants = (  # type: ignore[method-assign]
        lambda **_kwargs: requests
    )
    bundle = SimpleNamespace(
        manifest_path=tmp_path / "bundle" / "manifest.json",
        read_manifest=lambda: {"schema_version": "market_data_bundle.v3"},
    )
    bundle.manifest_path.parent.mkdir()
    bundle.manifest_path.write_text("{}", encoding="utf-8")
    engine_request = {
        "workflow": {"workflow_id": "parameter_matrix"},
        "data_requirements": {"symbols": ["BTCUSDT"]},
        "strategy": {
            "decision_plan": {
                "allocation": {"method": "position_state"},
                "signals": {"entry": {}, "exit": {}},
            }
        },
        "simulation": {
            "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}}
        },
    }

    rejection = pytest.raises(ValueError) if invalid_native_proof else nullcontext()
    with rejection:
        result = runner._try_run_portfolio_rust_batch(
            variants=variants,
            market_data={},
            market_data_bundle=bundle,  # type: ignore[arg-type]
            engine_request=engine_request,
            portfolio_config={},
            cache_dir=None,
            export_config={"output_dir": str(output_dir), "rust_direct_artifacts": True},
            run_id_base="matrix:parameter_matrix:fixed",
            result_materialization=materialization,
            workload_plan={},
        )
    if invalid_native_proof:
        return

    assert result is not None
    results, rows, exported_files = result
    assert results == []
    assert all(row["result_materialization"] == materialization for row in rows)
    if materialization == "full":
        assert len(persisted_reports) == 2
        assert all(report["status"] == "valid" for report in persisted_reports)
    assert len(rows) == len(candidate_ids)
    assert all(row["artifact_available"] for row in rows)
    assert table_paths["equity_curve"][0] in exported_files
    assert locator_reads == 1
    assert run_level_path_set_calls == 1
    assert candidate_path_validation_calls == len(candidate_ids)
    assert candidate_path_validation_calls < len(candidate_ids) * len(table_names)
    for row in rows:
        descriptor = row["candidate_detail_artifact"]
        assert "bundle_parts" not in descriptor
        assert "table_paths" not in descriptor
        assert "bundle_paths" not in descriptor
        assert descriptor["index_schema"] == "candidate_detail_index.v1"
        assert "locator_path" not in descriptor


@pytest.mark.parametrize(
    ("failure_mode", "expected_code"),
    [
        ("unreadable_locator", "artifact_unavailable"),
        ("candidate_identity_mismatch", "artifact_identity_mismatch"),
    ],
)
def test_summary_only_grouped_handoff_preserves_typed_locator_failure(
    tmp_path: Path,
    monkeypatch: Any,
    failure_mode: str,
    expected_code: str,
) -> None:
    """Exercise the production grouped path, not the direct locator helper."""
    from app.runtime.candidate_detail_locator import CandidateDetailLocatorError
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from utils.filename_utils import artifact_run_id_from_canonical_id
    import runtime_transport.rust_core_bridge as rust_core_bridge

    output_dir = tmp_path / "managed"
    output_dir.mkdir()
    run_id_base = "matrix:parameter_matrix:fixed"
    storage_run_id = artifact_run_id_from_canonical_id(run_id_base)
    expected_candidate_ids = ["matrix:parameter_matrix:a", "matrix:parameter_matrix:b"]
    locator_candidate_ids = (
        ["matrix:parameter_matrix:x", "matrix:parameter_matrix:y"]
        if failure_mode == "candidate_identity_mismatch"
        else expected_candidate_ids
    )
    equity_paths: list[str] = []
    for index in range(2):
        path = output_dir / f"candidate_{index}_equity_curve.parquet"
        path.write_bytes(b"parquet-placeholder")
        equity_paths.append(str(path))
    locator_path = output_dir / "candidate_detail_locator.json"
    if failure_mode == "candidate_identity_mismatch":
        locator_path.write_text(
            json.dumps(
                {
                    "schema_version": "candidate_detail_locator_manifest.v1",
                    "run_id": storage_run_id,
                    "candidate_count": 2,
                    "table_paths": {"equity_curve": equity_paths},
                    "candidates": [
                        {
                            "candidate_index": index,
                            "candidate_id": candidate_id,
                            "tables": {
                                "equity_curve": {"path": equity_paths[index]}
                            },
                        }
                        for index, candidate_id in enumerate(locator_candidate_ids)
                    ],
                }
            ),
            encoding="utf-8",
        )

    requests = [
        {"request_id": f"request-{index}", "request_hash": "a" * 64}
        for index in range(2)
    ]
    descriptors = [
        {
            "schema_version": "candidate_artifact_descriptor.v1",
            "candidate_id": candidate_id,
            "request_id": request["request_id"],
            "request_hash": request["request_hash"],
            "storage_mode": "shared_columnar",
            "locator_schema": "candidate_detail_locator_manifest.v1",
            "locator_path": str(locator_path),
        }
        for candidate_id, request in zip(expected_candidate_ids, requests)
    ]
    batch = {
        "execution_mode": "grouped",
        "shape": "signal_timeline",
        "result": {
            "results": [
                {
                    "candidate_id": candidate_id,
                    "final_equity": 1.0,
                    "total_return": 0.0,
                    "active_rebalances": 0,
                    "average_turnover": 0.0,
                    "average_gross_exposure": 0.0,
                    "days": 1,
                    "result_validation": {
                        "schema_version": "result_validation_report.v1",
                        "status": "valid",
                        "result_hash": "b" * 64,
                    },
                }
                for candidate_id in expected_candidate_ids
            ],
            "candidate_artifact_index": descriptors,
            "artifact_bundle": {
                "schema_version": "rust_portfolio_result_bundle.v1",
                "artifact_type": "rust_single_asset_signal_matrix_bundle",
                "run_id": storage_run_id,
                "candidate_count": 2,
                "bundle_paths": {"equity_curve": equity_paths[0]},
                "bundle_parts": {"equity_curve": equity_paths},
            },
        },
    }

    class _FakeClient:
        def execute_engine_request_batch(
            self, *_args: Any, **_kwargs: Any
        ) -> dict[str, Any]:
            return batch

    monkeypatch.setattr(rust_core_bridge, "_ENGINE_SERVICE_CLIENT", _FakeClient())
    runner = UnifiedBacktestRunnerBacktester()
    runner._resolved_engine_requests_for_variants = (  # type: ignore[method-assign]
        lambda **_kwargs: requests
    )
    bundle = SimpleNamespace(
        manifest_path=tmp_path / "bundle" / "manifest.json",
        read_manifest=lambda: {"schema_version": "market_data_bundle.v3"},
    )
    bundle.manifest_path.parent.mkdir()
    bundle.manifest_path.write_text("{}", encoding="utf-8")
    engine_request = {
        "data_requirements": {"symbols": ["BTCUSDT"]},
        "strategy": {
            "decision_plan": {
                "allocation": {"method": "position_state"},
                "signals": {"entry": {}, "exit": {}},
            }
        },
        "simulation": {
            "fill_model": {"cost": {"transaction_cost": 0.0, "slippage": 0.0}}
        },
    }

    with pytest.raises(CandidateDetailLocatorError) as error:
        runner._try_run_portfolio_rust_batch(  # noqa: SLF001
            variants=[
                {"config": {"strategy_id": candidate_id}}
                for candidate_id in expected_candidate_ids
            ],
            market_data={},
            market_data_bundle=bundle,  # type: ignore[arg-type]
            engine_request=engine_request,
            portfolio_config={},
            cache_dir=None,
            export_config={
                "output_dir": str(output_dir),
                "rust_direct_artifacts": True,
            },
            run_id_base=run_id_base,
            result_materialization="summary_only",
            workload_plan={},
        )

    payload = error.value.to_payload()
    assert payload["error_code"] == expected_code
    assert payload["stage"] == "backtester"
    assert payload["details"]["substage"] == "artifact_handoff"


def test_shared_candidate_index_metadata_stays_constant_and_discovers_all_candidates(
    tmp_path: Path,
) -> None:
    from app.runtime.candidate_detail_locator import (
        load_candidate_detail_index,
        write_candidate_detail_index,
    )

    metadata_sizes: list[int] = []
    for candidate_count in (2, 20):
        managed_root = tmp_path / f"managed-{candidate_count}"
        managed_root.mkdir()
        locator_path = managed_root / "matrix_candidate_detail_locator.json"
        candidate_refs: dict[str, dict[str, Any]] = {}
        approved_paths: list[str] = []
        for index in range(candidate_count):
            candidate_id = f"matrix:parameter_matrix:candidate_{index}"
            table_path = managed_root / f"candidate-{index}-equity.parquet"
            pd.DataFrame(
                {"Backtest_id": [candidate_id], "Equity_value": [100.0 + index]}
            ).to_parquet(table_path, index=False)
            approved_paths.append(str(table_path))
            candidate_refs[candidate_id] = {
                "candidate_index": index,
                "tables": {"equity_curve": {"path": str(table_path), "row_count": 1}},
            }
        locator_path.write_text("{}", encoding="utf-8")
        metadata = write_candidate_detail_index(
            {
                "storage_run_id": "matrix_storage",
                "candidate_count": candidate_count,
                "locator_path": str(locator_path),
                "candidate_refs": candidate_refs,
                "approved_paths": approved_paths,
            },
            managed_root=managed_root,
        )
        encoded = json.dumps({"shared_artifact_metadata": metadata}, sort_keys=True)
        metadata_sizes.append(len(encoded))
        assert encoded.count("index_path") == 1
        assert "candidate_refs" not in encoded
        assert "table_paths" not in encoded
        for candidate_id in candidate_refs:
            discovered = load_candidate_detail_index(
                metadata,
                managed_root=managed_root,
                candidate_id=candidate_id,
            )
            assert set(discovered["tables"]) == {"equity_curve"}
        if candidate_count == 2:
            with pytest.raises(Exception, match="hash does not match"):
                load_candidate_detail_index(
                    {**metadata, "index_content_hash": "sha256:" + "0" * 64},
                    managed_root=managed_root,
                )
            with pytest.raises(Exception, match="is missing"):
                load_candidate_detail_index(
                    {**metadata, "index_path": str(managed_root / "missing.parquet")},
                    managed_root=managed_root,
                )
            outside = tmp_path / "outside-index.parquet"
            Path(metadata["index_path"]).replace(outside)
            with pytest.raises(Exception, match="escapes managed artifacts"):
                load_candidate_detail_index(
                    {**metadata, "index_path": str(outside)},
                    managed_root=managed_root,
                )
    assert abs(metadata_sizes[1] - metadata_sizes[0]) < 8


def test_server_detail_reader_auto_reads_each_candidate_from_parquet_index(
    tmp_path: Path,
) -> None:
    from app.api.candidate_detail_contract import CandidateDetailContractService
    from app.runtime.candidate_detail_locator import write_candidate_detail_index
    from app.runtime.result_package import ResultPackageStore

    run_id = "run-index-reader"
    snapshot_dir = tmp_path / "snapshot"
    managed_root = snapshot_dir / "managed_artifacts"
    managed_root.mkdir(parents=True)
    locator_path = managed_root / "matrix_candidate_detail_locator.json"
    locator_path.write_text("{}", encoding="utf-8")
    candidate_refs: dict[str, dict[str, Any]] = {}
    rows: list[dict[str, Any]] = []
    for index in range(2):
        candidate_id = f"matrix:parameter_matrix:candidate_{index}"
        table_path = managed_root / f"candidate-{index}-equity.parquet"
        pd.DataFrame(
            {"Backtest_id": [candidate_id], "Equity_value": [101.0 + index]}
        ).to_parquet(table_path, index=False)
        candidate_refs[candidate_id] = {
            "candidate_index": index,
            "tables": {"equity_curve": {"path": str(table_path), "row_count": 1}},
        }
        rows.append(
            {
                "backtest_id": candidate_id,
                "candidate_detail_artifact": {
                    "schema_version": "candidate_artifact_descriptor.v1",
                    "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                    "artifact_type": "backtest_candidate_detail",
                    "storage_mode": "shared_columnar",
                    "run_id": run_id,
                    "storage_run_id": "matrix_storage",
                    "candidate_id": candidate_id,
                    "index_schema": "candidate_detail_index.v1",
                    "index_ref": {"candidate_id": candidate_id, "candidate_index": index},
                },
            }
        )
    metadata = write_candidate_detail_index(
        {
            "storage_run_id": "matrix_storage",
            "candidate_count": 2,
            "locator_path": str(locator_path),
            "candidate_refs": candidate_refs,
        },
        managed_root=managed_root,
    )
    package_store = ResultPackageStore(tmp_path)
    package_store.publish(
        run_id=run_id,
        workflow="parameter_matrix",
        candidates=[{"candidate_id": row["backtest_id"]} for row in rows],
        artifacts=[
            {
                "path": metadata["index_path"],
                "artifact_type": "candidate_detail_index",
                "schema_version": "candidate_detail_index.v1",
                "row_count": 2,
            },
            *[
                {
                    "path": table["path"],
                    "artifact_type": "equity_curve",
                    "schema_version": "candidate_equity_curve.v1",
                    "row_count": 1,
                }
                for candidate in candidate_refs.values()
                for table in candidate["tables"].values()
            ],
        ],
    )

    class _Registry:
        result_packages = package_store

        @staticmethod
        def resolve_run_paths(_run_id: str) -> dict[str, Path]:
            return {"snapshot_dir": snapshot_dir}

    service = CandidateDetailContractService(_Registry())  # type: ignore[arg-type]
    matrix_payload = {
        "run_id": run_id,
        "rows": rows,
        "shared_artifact_metadata": metadata,
    }
    for row in rows:
        candidate_id = row["backtest_id"]
        detail = service.load(run_id, candidate_id, matrix_payload)
        assert detail["status"] == "available"
        assert detail["candidate_id"] == candidate_id
        assert detail["result"]["final_equity"] in {101.0, 102.0}


def test_summary_only_artifact_bundle_validation_remains_fail_closed(
    tmp_path: Path,
) -> None:
    from app.runtime.candidate_detail_locator import CandidateDetailLocatorError
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from utils.filename_utils import artifact_run_id_from_canonical_id

    output_root = tmp_path / "managed"
    output_root.mkdir()
    table_path = output_root / "equity_curve.parquet"
    table_path.write_bytes(b"parquet-placeholder")
    outside_path = tmp_path / "outside.parquet"
    outside_path.write_bytes(b"not-managed")
    variants = [{"config": {"strategy_id": "matrix:parameter_matrix:candidate_0"}}]
    descriptors = [{}]
    base_bundle = {
        "schema_version": "rust_portfolio_result_bundle.v1",
        "artifact_type": "rust_single_asset_signal_matrix_bundle",
        "run_id": artifact_run_id_from_canonical_id("matrix-run"),
        "candidate_count": 1,
        "bundle_paths": {"equity_curve": str(table_path)},
    }

    invalid_bundles = [
        ({}, "durable artifact metadata", "artifact_locator_missing"),
        (
            {**base_bundle, "candidate_count": 2},
            "candidate count",
            "artifact_identity_mismatch",
        ),
        (
            {**base_bundle, "run_id": "other-run"},
            "run identity",
            "artifact_identity_mismatch",
        ),
        (
            {**base_bundle, "bundle_paths": {"equity_curve": str(outside_path)}},
            "escapes",
            "artifact_path_escape",
        ),
    ]
    for bundle, message, expected_code in invalid_bundles:
        with pytest.raises(CandidateDetailLocatorError, match=message) as error:
            UnifiedBacktestRunnerBacktester._validate_summary_only_artifact_bundle(
                artifact_bundle=bundle,
                descriptors=descriptors,
                variants=variants,
                run_id_base="matrix-run",
                storage_run_id=artifact_run_id_from_canonical_id("matrix-run"),
                output_root=output_root,
            )
        payload = error.value.to_payload()
        assert payload["error_code"] == expected_code
        assert payload["stage"] == "backtester"
        assert payload["details"]["substage"] == "artifact_handoff"


def test_full_matrix_captures_one_bounded_shared_locator_reference(
    tmp_path: Path,
) -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    managed_root = tmp_path / "managed"
    managed_root.mkdir()
    candidate_id = "matrix:single_backtest:fixed"
    storage_run_id = "matrix_single_backtest_fixed_storage"
    equity_path = managed_root / "candidate_equity_curve.parquet"
    equity_path.write_bytes(b"parquet-placeholder")
    locator_path = managed_root / "candidate_detail_locator.json"
    locator_path.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "run_id": storage_run_id,
                "candidate_count": 1,
                "candidates": [
                    {
                        "candidate_index": 0,
                        "candidate_id": candidate_id,
                        "tables": {"equity_curve": {"path": str(equity_path)}},
                    }
                ],
                "table_paths": {"equity_curve": [str(equity_path)]},
            }
        ),
        encoding="utf-8",
    )
    runner = UnifiedBacktestRunnerBacktester()

    metadata = runner._capture_shared_artifact_metadata(  # noqa: SLF001
        artifact_bundle={
            "schema_version": "rust_portfolio_result_bundle.v1",
            "run_id": storage_run_id,
            "candidate_count": 1,
            "locator_path": str(locator_path),
        },
        managed_root=managed_root,
        expected_candidate_ids={candidate_id},
    )

    assert metadata["schema_version"] == "shared_matrix_artifact_metadata.v2"
    assert Path(metadata["index_path"]).is_file()
    assert metadata["index_schema"] == "candidate_detail_index.v1"
    assert metadata["candidate_count"] == 1
    assert "table_paths" not in metadata
    assert "candidate_refs" not in metadata
    assert not locator_path.exists()


def test_workload_plan_describes_single_candidate_without_special_cases() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    plan = build_matrix_workload_plan(
        candidate_count=1,
        row_count=100,
        symbol_count=1,
        route="custom_route",
        result_materialization="full",
        artifact_retention=None,
    )

    assert plan.candidate_count == 1
    assert plan.estimated_candidate_row_work == 100
    assert plan.capacity_decision == "run"
    assert plan.route == "custom_route"
    assert plan.to_dict()["schema_version"] == "matrix_workload_plan.v1"
    assert plan.chunk_recommendation_status == "enforced_phase_2b"
    assert plan.policy["provenance"]["observed_run_id"] == "20260817_663a17bcc3cf"
    assert (
        plan.policy["provenance"]["interpretation"]
        == "deterministic admission policy, not measured throughput"
    )


def test_workload_plan_scales_candidate_row_work_for_twenty_candidates() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    plan = build_matrix_workload_plan(
        candidate_count=20,
        row_count=3287,
        symbol_count=1,
        route="signal_timeline",
        result_materialization="full",
        artifact_retention=20,
    )

    assert plan.estimated_candidate_row_work == 20 * 3287
    assert plan.recommended_chunk_size < 20
    assert plan.artifact_retention == 20


def test_workload_plan_handles_four_hundred_full_candidates_without_300_second_fallback() -> (
    None
):
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    plan = build_matrix_workload_plan(
        candidate_count=400,
        row_count=3287,
        symbol_count=1,
        route="parameter_matrix",
        result_materialization="full",
        artifact_retention=400,
    )

    assert plan.estimated_candidate_row_work == 400 * 3287
    assert plan.capacity_decision == "run"
    assert plan.estimated_deadline_seconds > 300
    assert plan.effective_deadline_seconds is None
    assert plan.policy["estimate_only"] is True
    assert plan.recommended_chunk_size < 400


def test_workload_estimate_does_not_reject_unbounded_work_before_service_start() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    plan = build_matrix_workload_plan(
        candidate_count=1_000_000,
        row_count=1_000_000,
        symbol_count=10,
        route="arbitrary_batch",
        result_materialization="full",
        artifact_retention="all",
    )

    assert plan.capacity_decision == "run"
    assert plan.effective_deadline_seconds is None
    assert plan.estimated_deadline_seconds > plan.policy["max_effective_deadline_seconds"]


def test_summary_only_is_less_expensive_than_full_artifacts() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    common: dict[str, Any] = {
        "candidate_count": 20,
        "row_count": 3287,
        "symbol_count": 2,
        "route": "generic_batch",
        "artifact_retention": None,
    }
    full = build_matrix_workload_plan(**common, result_materialization="full")
    summary = build_matrix_workload_plan(
        **common,
        result_materialization="summary_only",
    )

    assert summary.estimated_deadline_seconds < full.estimated_deadline_seconds
    assert summary.recommended_chunk_size >= full.recommended_chunk_size


def test_retention_subset_reduces_materialization_budget() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    all_results = build_matrix_workload_plan(
        candidate_count=400,
        row_count=3287,
        symbol_count=1,
        route="matrix",
        result_materialization="full",
        artifact_retention=None,
    )
    retained_subset = build_matrix_workload_plan(
        candidate_count=400,
        row_count=3287,
        symbol_count=1,
        route="matrix",
        result_materialization="full",
        artifact_retention=20,
    )

    assert retained_subset.artifact_retention == 20
    assert (
        retained_subset.estimated_deadline_seconds
        < all_results.estimated_deadline_seconds
    )


def test_explicit_timeout_is_informational_and_not_an_upper_bound() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    plan = build_matrix_workload_plan(
        candidate_count=400,
        row_count=3287,
        symbol_count=1,
        route="matrix",
        result_materialization="full",
        artifact_retention=400,
        explicit_timeout_seconds=1200,
    )
    assert plan.timeout_source == "informational_estimate"
    assert plan.explicit_timeout_seconds == 1200
    assert plan.effective_deadline_seconds is None

    short = build_matrix_workload_plan(
        candidate_count=400,
        row_count=3287,
        symbol_count=1,
        route="matrix",
        result_materialization="full",
        artifact_retention=400,
        explicit_timeout_seconds=60,
    )
    assert short.capacity_decision == "run"
    assert short.explicit_timeout_seconds == 60


def test_plan_has_no_btc_or_fixed_400_assumption() -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan

    plan = build_matrix_workload_plan(
        candidate_count=7,
        row_count=123,
        symbol_count=3,
        route="user_defined_route",
        result_materialization="summary_only",
        artifact_retention=2,
    )

    assert plan.estimated_candidate_row_work == 7 * 123 * 3
    assert "BTC" not in str(plan.to_dict()).upper()
    assert plan.candidate_count != 400


def test_default_profiles_choose_only_supported_materialization_modes() -> None:
    """The focused authority suite owns materialization capability acceptance."""
    source = Path("backtester/UnifiedBacktestRunner_backtester.py").read_text(
        encoding="utf-8"
    )
    assert "preflight_execution_capability(" in source

def test_managed_signal_matrix_uses_summary_only_without_dropping_candidate_artifacts(
    tmp_path: Path, monkeypatch: Any
) -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    runner = UnifiedBacktestRunnerBacktester()
    variants = [
        {
            "config": {
                "execution": {"matrix_result_retention": 2},
                "strategy_id": f"candidate:parameter_matrix:candidate_{index}",
            }
        }
        for index in range(2)
    ]
    fixtures = json.loads(
        (
            Path(__file__).parents[1]
            / "backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
        ).read_text(encoding="utf-8")
    )
    signal_request = next(
        request
        for request in fixtures["requests"]
        if request["strategy"]["strategy_profile_id"]
        == "selection_timing_portfolio"
    )
    signal_request["workflow"]["workflow_id"] = "parameter_matrix"
    signal_request["data_requirements"]["symbols"] = ["FIXTURE"]
    signal_request.get("simulation", {}).pop("cash_quantity_capability", None)
    decision = signal_request["strategy"]["decision_plan"]
    decision["allocation"]["method"] = "position_state"
    decision["signals"] = {
        "entry": {"op": "gt", "field": "close", "value": 0},
        "exit": {"op": "gt", "field": "close", "value": 1},
    }
    calls: list[str] = []

    def fake_rust_batch(**kwargs: Any) -> tuple[list[Any], list[dict[str, Any]], list[str]]:
        calls.append(str(kwargs["result_materialization"]))
        rows = [
            {
                "strategy_id": f"candidate:parameter_matrix:candidate_{index}",
                "candidate_id": f"candidate:parameter_matrix:candidate_{index}",
                "backtest_id": f"candidate:parameter_matrix:candidate_{index}",
                "sharpe": float(index),
                "result_materialization": kwargs["result_materialization"],
                "candidate_detail_artifact": {
                    "artifact_type": "backtest_candidate_detail"
                },
            }
            for index in range(2)
        ]
        return [], rows, []

    monkeypatch.setattr(runner, "_try_run_portfolio_rust_batch", fake_rust_batch)
    _, _, summary = runner._run_portfolio_variant_batch(
        variants=variants,
        market_data={},
        market_data_bundle=None,
        engine_request=signal_request,
        export_config={
            "output_dir": str(tmp_path),
            "rust_direct_artifacts": True,
        },
        run_id_base="managed-signal-matrix",
        cache_dir=None,
        portfolio_config={"execution": {"matrix_result_retention": 2}},
    )

    assert calls == ["summary_only"]
    assert summary["row_count"] == 2
    assert summary["rows"][0]["candidate_detail_artifact"]["artifact_type"] == (
        "backtest_candidate_detail"
    )


def test_transport_client_has_no_reverse_dependency_on_backtester() -> None:
    source_path = (
        Path(__file__).parents[1] / "runtime_transport" / "engine_service_client.py"
    )
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    imported_modules = {
        node.module
        for node in ast.walk(tree)
        if isinstance(node, ast.ImportFrom) and node.module is not None
    }
    imported_modules.update(
        alias.name
        for node in ast.walk(tree)
        if isinstance(node, ast.Import)
        for alias in node.names
    )
    assert not any(
        module == "backtester" or module.startswith("backtester.")
        for module in imported_modules
    )


def test_engine_client_preserves_direct_legacy_batch_timeout(monkeypatch: Any) -> None:
    from runtime_transport.engine_service_client import EngineServiceClient

    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type, return-value]
        availability_check=lambda: True,
    )
    calls: list[dict[str, Any]] = []

    def capture(command: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        calls.append({"command": command, "payload": payload, "kwargs": kwargs})
        return {"status": "captured"}

    monkeypatch.setattr(client, "request", capture)
    result = client.execute_engine_request_batch(
        [{"request_id": "legacy-candidate"}],
        {"schema_version": "market_data_bundle.v3"},
        market_data_bundle_root="C:/bundle",
        timeout=123,
    )

    assert result == {"status": "captured"}
    assert calls[0]["kwargs"]["timeout"] == 123
    assert "workload_context" not in calls[0]["kwargs"]


def test_engine_client_does_not_turn_plan_into_wall_clock_deadline(
    monkeypatch: Any,
) -> None:
    from runtime_transport.matrix_workload_planner import build_matrix_workload_plan
    from runtime_transport.engine_service_client import EngineServiceClient

    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type, return-value]
        availability_check=lambda: True,
    )
    calls: list[dict[str, Any]] = []

    def capture(command: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        calls.append({"command": command, "payload": payload, "kwargs": kwargs})
        return {"status": "captured"}

    monkeypatch.setattr(client, "request", capture)
    plan = build_matrix_workload_plan(
        candidate_count=400,
        row_count=3287,
        symbol_count=1,
        route="parameter_matrix",
        result_materialization="full",
        artifact_retention=400,
    )

    result = client.execute_engine_request_batch(
        [{"request_id": "candidate-a"}],
        {"schema_version": "market_data_bundle.v3"},
        market_data_bundle_root="C:/bundle",
        workload_plan=plan.to_dict(),
    )

    assert result == {"status": "captured"}
    assert calls[0]["kwargs"]["timeout"] is None
    assert calls[0]["kwargs"]["workload_context"]["workload_plan"] == plan.to_dict()


def test_typed_timeout_error_remains_subprocess_compatible() -> None:
    from runtime_transport.engine_service_client import EngineServiceTimeoutError

    error = EngineServiceTimeoutError(
        "engine_service_cli",
        321,
        context={"workload_plan": {"candidate_count": 400}},
    )

    assert isinstance(error, subprocess.TimeoutExpired)
    assert error.code == "client_timeout"
    assert error.context["workload_plan"]["candidate_count"] == 400


def test_engine_client_exposes_targeted_cancel_for_timeout_recovery(
    monkeypatch: Any,
) -> None:
    from runtime_transport.engine_service_client import EngineServiceClient

    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type,return-value]
        availability_check=lambda: True,
    )
    calls: list[dict[str, Any]] = []

    def capture(command: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        calls.append({"command": command, "payload": payload, "kwargs": kwargs})
        return {"accepted": True}

    monkeypatch.setattr(client, "request", capture)
    assert client.cancel_request("python-active-request", timeout=3) is True
    assert calls == [
        {
            "command": "cancel",
            "payload": {"target_request_id": "python-active-request"},
            "kwargs": {
                "timeout": 3,
                "cancel_on_timeout": False,
                "_expected_process": None,
            },
        }
    ]


def test_engine_client_keeps_overall_and_idle_heartbeat_timeouts_separate(
    monkeypatch: Any,
) -> None:
    from runtime_transport.engine_service_client import EngineServiceClient

    client = EngineServiceClient(
        lambda: None,  # type: ignore[arg-type,return-value]
        availability_check=lambda: True,
    )
    calls: list[dict[str, Any]] = []

    def capture(command: str, payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        calls.append({"command": command, "payload": payload, "kwargs": kwargs})
        return {"captured": True}

    monkeypatch.setattr(client, "request", capture)
    client.execute_engine_request_batch(
        [{"request_id": "candidate-a"}],
        {"schema_version": "market_data_bundle.v3"},
        market_data_bundle_root="C:/bundle",
        timeout=600,
        idle_heartbeat_timeout=30,
    )
    assert calls[0]["kwargs"]["timeout"] == 600
    assert calls[0]["kwargs"]["idle_heartbeat_timeout"] == 30


def test_runner_derives_plan_from_engine_request_and_loaded_rows() -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    runner = UnifiedBacktestRunnerBacktester()
    variants = [
        {"config": {"resolved_params": {"left": index}}} for index in range(400)
    ]
    rows = pd.DataFrame({"close": [1.0] * 3287})
    plan = runner._build_workload_plan(
        variants=variants,
        market_data={"ASSET": rows},
        engine_request={
            "workflow": {"workflow_id": "custom_matrix"},
            "strategy": {"strategy_profile_id": "custom_profile"},
            "data_requirements": {"symbols": ["ASSET"]},
            "simulation": {"fill_model": {}},
        },
        portfolio_config={},
        result_materialization="full",
    )

    assert plan["route"] == "rust_runtime_route_authority"
    assert plan["candidate_count"] == 400
    assert plan["row_count"] == 3287
    assert plan["estimated_deadline_seconds"] > 300
    assert plan["effective_deadline_seconds"] is None


def test_runner_forwards_plan_into_matrix_summary() -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    runner = UnifiedBacktestRunnerBacktester()
    plan = {
        "schema_version": "matrix_workload_plan.v1",
        "candidate_count": 2,
        "effective_deadline_seconds": 60,
    }
    variants = [
        {"config": {"strategy_id": "candidate-a"}},
        {"config": {"strategy_id": "candidate-b"}},
    ]
    calls: list[dict[str, Any]] = []

    def fake_batch(**kwargs: Any) -> tuple[list[Any], list[dict[str, Any]], list[str]]:
        calls.append(kwargs)
        return [], [{"strategy_id": "candidate-a"}, {"strategy_id": "candidate-b"}], []

    runner._try_run_portfolio_rust_batch = fake_batch  # type: ignore[method-assign]
    _results, _exported, summary = runner._run_portfolio_variant_batch(
        variants=variants,
        market_data={},
        export_config={},
        run_id_base="custom_matrix",
        cache_dir=None,
        portfolio_config={"workload_plan": plan},
        market_data_bundle=None,
        engine_request=None,
    )

    assert calls[0]["workload_plan"] == plan
    assert summary["workload_plan"] == plan


def test_native_metadata_is_persisted_before_eager_result_builder(monkeypatch: Any) -> None:
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester

    runner = UnifiedBacktestRunnerBacktester()
    events = []
    monkeypatch.setattr(runner, "_export_rust_direct_signal_bundle_metadata",
                        lambda **kwargs: events.append("metadata") or [])

    def fail_builder(item: Any, config: Any) -> Any:
        events.append("builder")
        raise RuntimeError("injected materialization failure")

    with pytest.raises(RuntimeError, match="injected materialization failure"):
        runner._build_rust_direct_bundle_outputs(
            artifact_bundle={}, variants=[{"config": {}}], items=[{}],
            cost_rate=0.0, result_builder=fail_builder,
        )
    assert events == ["metadata", "builder"]
