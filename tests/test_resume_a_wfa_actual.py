"""Bounded actual WFA integration for the sealed Rust route."""

import json

import pandas as pd
import pytest

from tests.test_unified_portfolio_wfa_runner import (
    _canonical_strategy_config,
    _typed_daily_data,
    _wfa_runner,
    _xnys_sessions,
)


@pytest.mark.parametrize("start_mode", ["cold_start", "prehistory"])
def test_resume_a_wfa_actual_two_candidate_matrix_and_oos(start_mode: str) -> None:
    runner_mod = __import__(
        "validation_workflow.UnifiedPortfolioWFARunner_validation_workflow",
        fromlist=["dummy"],
    )
    dates = _xnys_sessions("2023-01-02", 40)
    close = pd.DataFrame(
        {
            "QQQ": [
                100.0 + index * 0.2 + (index % 7) * 0.3 for index in range(len(dates))
            ]
        },
        index=dates,
    )
    open_ = close * 1.001
    strategy_config = {
        "schema_version": "strategy_run",
        "platform": {
            "strategy_mode_id": "multi_asset_portfolio",
            "strategy_profile_id": "selection_timing_portfolio",
            "strategy_preset_id": "single_asset_signal",
            "workflow_id": "walk_forward_analysis",
        },
        "data": _typed_daily_data(),
        "universe": {"symbols": ["QQQ"]},
        "computed_fields": [],
        "signals": {
            "entry": {"field": "close", "op": "gt", "value": 100.0},
            "exit": {"field": "close", "op": "le", "value": 100.0},
        },
        "allocation": {"method": "position_state", "target_weight": 1.0},
        "fill_model": {
            "timing": "timeline",
            "actions": [
                {
                    "signal": "entry",
                    "offset_bars": 1,
                    "price": "open",
                    "action": "enter",
                },
                {"signal": "exit", "offset_bars": 1, "price": "open", "action": "exit"},
            ],
            "cost": {"transaction_cost": 0.0, "slippage": 0.0},
        },
        "parameter_domains": {"threshold": [100, 101]},
        "risk": {"max_positions": 1, "max_gross_exposure": 1.0, "allow_short": False},
        "metadata": {"strategy_id": "resume_a_wfa_two_mode_actual"},
    }
    strategy_config["data"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": start_mode,
    }
    strategy_config = _canonical_strategy_config(strategy_config)

    runner = _wfa_runner(
        runner_mod,
        market_data={"close": close, "open": open_},
        strategy_config=strategy_config,
        wfa_config={
            "windowing": {
                "train_size": 20,
                "test_size": 5,
                "step_size": 20,
                "target_window_count": 1,
            },
            "optimizer": {"objectives": ["sharpe"]},
        },
    )
    result = runner.run()

    assert result.metadata["train_backend_counts"] == {
        "signal_rust_engine_request_batch": 1
    }
    assert result.metadata["candidate_count"] == 2
    assert result.metadata["window_count"] == 1
    assert result.selected_optimum["selection_rank"].tolist() == [1]
    assert result.selected_optimum["params_json"].tolist() == [
        json.dumps({"threshold": 100})
    ]
    assert set(result.candidate_diagnostics["train_backend"].tolist()) == {
        "signal_rust_engine_request_batch"
    }
    assert len(result.window_backtests) == 1
    assert result.window_backtests[0]["oos_result"] is not None


def test_package4_perpetual_full_consumer_contract(tmp_path) -> None:
    """Read actual short-fold native artifacts without another financial run."""
    import copy
    import os
    from pathlib import Path
    from types import SimpleNamespace
    import pyarrow.parquet as pq
    from backtester.ExecutionCapabilityPreflight_backtester import (
        preflight_execution_capability,
    )
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
        UnifiedPortfolioWFARunner,
    )

    evidence = os.environ.get("LO2CIN4BT_PACKAGE4_FOLD_RESULT")
    requests_path = os.environ.get("LO2CIN4BT_PACKAGE4_REQUESTS")
    if not evidence or not requests_path:
        pytest.skip(
            "requires existing native short-fold evidence; never builds implicitly"
        )
    native = json.loads(Path(evidence).read_text(encoding="utf-8-sig"))
    raw = json.loads(Path(requests_path).read_text(encoding="utf-8-sig"))
    request = copy.deepcopy(raw[0] if isinstance(raw, list) else raw["requests"][0])
    for workflow in ("walk_forward_analysis", "rolling_validation"):
        for scope in ("validation_train_window", "validation_test_window"):
            request["workflow"].update(workflow_id=workflow, run_scope=scope)
            capability = preflight_execution_capability(
                request, candidate_count=2, direct_artifacts_enabled=True
            )
            assert capability.result_materialization == "full"
            with pytest.raises(ValueError):
                preflight_execution_capability(
                    request,
                    candidate_count=2,
                    direct_artifacts_enabled=True,
                    requested_materialization="summary_only",
                )
    runner = UnifiedPortfolioWFARunner.__new__(UnifiedPortfolioWFARunner)
    runner.selection_constraints = {"enabled": False}
    runner.artifact_output_dir = tmp_path
    runner._metrics_annualization = {}
    request["workflow"]["window"].update(start="2025-04-01", end="2025-04-10")
    paths = {role: ref["path"] for role, ref in native["artifacts"].items()}
    equity = pq.read_table(paths["execution_equity_curve"]).to_pandas()
    fills = pq.read_table(paths["perpetual_fills"]).to_pandas()
    result = SimpleNamespace(
        account_model="usdt_perpetual",
        strategy_id=native["candidate_id"],
        native_result=native,
        native_request=request,
        equity_curve=equity,
        fills=fills,
        artifact_paths=paths,
        config={"strategy_id": native["candidate_id"]},
        validation_report={},
    )
    metrics = runner._metrics(
        equity,
        evaluation_start=pd.Timestamp("2025-04-01"),
        evaluation_end=pd.Timestamp("2025-04-10"),
        candidate_id=native["candidate_id"],
        native_result=result,
    )
    assert metrics["total_return"] == native["summary"]["performance"]["Total_return"]
    assert len(fills) == 0 and equity["Equity_value"].nunique() == 1
    snapshot = runner._portfolio_snapshot(result)
    assert snapshot["active_rebalance_count"] is None and snapshot["allocation"] is None
    assert snapshot["native_summary"] == native["summary"]
    assert runner._risk_gate_summary(result)["event_count"] is None
    runner._strategy_max_lookback_days = lambda *_: 2
    viability = runner._candidate_viability(
        candidate={"config": {}, "params": {}}, train_result=result, train_size=10
    )
    assert (
        runner._required_viability({"viability": viability})["active_rebalance_count"]
        is None
    )
    assert viability["passed"]
    runner.selection_constraints = {"enabled": True, "min_is_active_rebalances": 1}
    with pytest.raises(ValueError, match="lacks native evidence"):
        runner._validate_perpetual_consumer_requirements(
            supported_effective_context=False
        )
    runner.selection_constraints = {"enabled": False}
    with pytest.raises(ValueError, match="as-of batch"):
        runner._validate_perpetual_consumer_requirements(
            supported_effective_context=True
        )
    with pytest.raises(ValueError, match="window mismatch"):
        runner._metrics(
            equity,
            evaluation_start=pd.Timestamp("2025-04-02"),
            evaluation_end=pd.Timestamp("2025-04-10"),
            candidate_id=native["candidate_id"],
            native_result=result,
        )
    assert all(Path(path).is_file() for path in paths.values())


@pytest.mark.parametrize("perpetual", [False, True])
def test_package4_full_caller_preserves_artifact_boundary(
    tmp_path, monkeypatch, perpetual
):
    """Exercise the real Full caller; transport sentinel performs no accounting."""
    from types import SimpleNamespace
    import validation_workflow.UnifiedPortfolioWFARunner_validation_workflow as mod

    runner = mod.UnifiedPortfolioWFARunner.__new__(mod.UnifiedPortfolioWFARunner)
    runner.artifact_output_dir = tmp_path
    runner._candidate_artifact_indexes = []
    runner.selection_constraints = {"enabled": False}
    runner.market_data_bundle = object()
    runner._candidate_engine_config = lambda *a, **k: {}
    runner._candidate_engine_request = lambda *a, **k: {
        "simulation": {"perpetual_execution_spec": {}} if perpetual else {},
        "request_hash": "a" * 64,
    }
    runner._effective_context_route_supported = lambda *_: False
    sentinel = SimpleNamespace(transport_sentinel=True)
    seen = []

    def batch(_self, **kwargs):
        seen.append(kwargs)
        assert kwargs.get("result_materialization", "full") == "full"
        if perpetual:
            from utils.filename_utils import artifact_run_id_from_canonical_id

            root = (
                tmp_path
                / artifact_run_id_from_canonical_id("boundary:" + "a" * 64)
                / "chunk_001"
            )
            assert kwargs["export_config"]["output_dir"] == str(root)
            root.mkdir(parents=True)
            index = root / "candidate_detail_index.parquet"
            index.write_bytes(b"transport index sentinel; no financial values")
            return [sentinel], [], [str(index)]
        assert kwargs["export_config"] == {}
        return [sentinel], [], []

    monkeypatch.setattr(
        mod.UnifiedBacktestRunnerBacktester, "try_run_rust_matrix_batch", batch
    )
    out = runner._run_candidates_with_rust(
        candidates=[
            {"candidate_id": "boundary:walk_forward_analysis:fixed", "params": {}}
        ],
        market_data={},
        run_id_base="boundary",
        run_scope="validation_train_window",
        evaluation_start=pd.Timestamp("2025-04-01"),
        evaluation_end=pd.Timestamp("2025-04-10"),
    )
    assert out == [sentinel] and len(seen) == 1
    assert len(runner._candidate_artifact_indexes) == int(perpetual)
    if perpetual:
        assert (tmp_path / runner._candidate_artifact_indexes[0]).is_file()


@pytest.mark.parametrize("workflow", ["walk_forward_analysis", "rolling_validation"])
@pytest.mark.parametrize("start_mode", ["cold_start", "prehistory"])
def test_package4_actual_perpetual_workflow(
    tmp_path, monkeypatch, workflow, start_mode
):
    import os
    from pathlib import Path
    from backtester.EngineRequest_backtester import strategy_run_from_engine_request
    from dataloader.market_data_bundle import MarketDataBundleV3
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
        UnifiedPortfolioWFARunner,
    )
    from runtime_transport import rust_core_bridge as bridge

    identity_path = os.environ.get("LO2CIN4BT_PACKAGE4_SOURCE_IDENTITY")
    requests_path = os.environ.get("LO2CIN4BT_PACKAGE4_REQUESTS")
    if (
        not identity_path
        or not requests_path
        or os.environ.get("LO2CIN4BT_PACKAGE4_ACTUAL") != "1"
    ):
        pytest.skip(
            "explicit pinned final release and original sealed public source required"
        )
    # This exact command boundary fails if the bridge would try an implicit build.
    original_command = bridge._rust_bin_command

    def pinned_command(binary, bin_name, **kwargs):
        command = original_command(binary, bin_name, **kwargs)
        assert Path(command[0]).resolve() == bridge._ENGINE_SERVICE_BIN.resolve(), (
            "implicit compilation prohibited"
        )
        return command

    monkeypatch.setattr(bridge, "_rust_bin_command", pinned_command)
    identity = json.loads(Path(identity_path).read_text(encoding="utf-8-sig"))
    request = json.loads(Path(requests_path).read_text(encoding="utf-8-sig"))[0]
    config = strategy_run_from_engine_request(request)
    config["platform"]["workflow_id"] = workflow
    config["metadata"]["strategy_id"] = "package4_actual_perpetual"
    config["data"].update(
        start_date="2025-04-01",
        end_date="2025-04-15" if workflow == "walk_forward_analysis" else "2025-04-25",
    )
    config["data"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": start_mode,
    }
    config["computed_fields"][0]["period"] = {"param_ref": "N"}
    config["parameter_domains"] = {"N": [3, 5]}
    bundle = MarketDataBundleV3.open(identity["manifest"])
    from app.runtime.runtime import AppRuntimeService

    runtime = AppRuntimeService(tmp_path / "reader-state")
    public_run_id = workflow + "_" + start_mode
    managed = (
        runtime.registry.build_run_paths(public_run_id)["snapshot_dir"]
        / "managed_artifacts"
    )
    managed.mkdir(parents=True, exist_ok=True)
    runner = UnifiedPortfolioWFARunner(
        market_data_bundle=bundle,
        strategy_config=config,
        wfa_config={
            "workflow_id": workflow,
            "windowing": {
                "train_size": 10,
                "test_size": 5,
                "step_size": 10,
                "target_window_count": 1,
            },
            "optimizer": {"objectives": ["total_return"]},
        },
        artifact_output_dir=managed,
    )
    expected_folds = 1 if workflow == "walk_forward_analysis" else 2
    assert runner._evaluation_interval_metadata["effective_start"] == "2025-04-01"
    assert runner._evaluation_interval_metadata["effective_end"] == (
        "2025-04-15" if workflow == "walk_forward_analysis" else "2025-04-25"
    )
    assert len(runner._windows()) == expected_folds, (
        "fixture must be bounded before any financial calls"
    )
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    original_batch = UnifiedBacktestRunnerBacktester._try_run_perpetual_validation_batch
    captured = []

    def capture_batch(*args, **kwargs):
        returned = original_batch(*args, **kwargs)
        captured.extend(
            {
                "native_result": item.native_result,
                "native_request": item.native_request,
                "native_report": item.validation_report["result_validation"],
                "index": item.shared_artifact_metadata,
            }
            for item in returned[0]
        )
        return returned

    monkeypatch.setattr(
        UnifiedBacktestRunnerBacktester,
        "_try_run_perpetual_validation_batch",
        capture_batch,
    )
    result = runner.run()
    executed = [
        {
            "native_result": fold["oos_result"].native_result,
            "native_request": fold["oos_result"].native_request,
            "native_report": fold["oos_result"].validation_report["result_validation"],
            "index": fold["oos_result"].shared_artifact_metadata,
        }
        for fold in result.window_backtests
    ]
    (tmp_path / "workflow_native_execution.json").write_text(
        json.dumps(
            {
                "workflow": workflow,
                "start_mode": start_mode,
                "native_sha256": __import__("hashlib")
                .sha256(
                    __import__(
                        "runtime_contracts.windows_path_io", fromlist=["read_bytes"]
                    ).read_bytes(bridge._ENGINE_SERVICE_BIN)
                )
                .hexdigest(),
                "metadata": result.metadata,
                "selected_params": result.selected_optimum["params_json"].tolist(),
                "folds": executed,
                "all_native_results": captured,
            },
            default=str,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    from runtime_contracts.windows_path_io import is_file as native_is_file

    assert result.metadata["candidate_count"] == 2 and result.metadata[
        "window_count"
    ] == (1 if workflow == "walk_forward_analysis" else 2)
    assert result.metadata["train_backend_counts"] == {
        "rust_perpetual_account": result.metadata["window_count"]
    }
    assert len(runner._candidate_artifact_indexes) >= 2
    for relative in runner._candidate_artifact_indexes:
        assert native_is_file(managed / relative)
    native_result = result.window_backtests[0]["oos_result"]
    assert native_result.account_model == "usdt_perpetual"
    assert native_result.validation_report["result_validation"]["status"] == "valid"
    assert all(native_is_file(p) for p in native_result.artifact_paths.values())
    assert "Weight_BTCUSDT" not in native_result.equity_curve.columns
    assert (
        result.selected_optimum.iloc[0]["oos_total_return"]
        == native_result.native_result["summary"]["performance"]["Total_return"]
    )
    if start_mode == "cold_start":
        # Each fresh account waits for the indicator; no fills before readiness.
        curve = native_result.equity_curve
        assert curve["Equity_value"].iloc[:3].nunique() == 1
        cutoff = (
            pd.Timestamp(
                native_result.native_request["workflow"]["window"]["start"], tz="UTC"
            )
            + pd.Timedelta(days=2)
        ).value
        assert all(
            int(value) >= cutoff for value in native_result.fills["event_time_ns"]
        )
    from runtime_contracts.candidate_detail_locator import load_candidate_detail_index

    fold_records = []
    for fold in result.window_backtests:
        actual = fold["oos_result"]
        indexed = load_candidate_detail_index(
            actual.shared_artifact_metadata,
            managed_root=managed,
            candidate_id=actual.strategy_id,
        )
        assert set(indexed["tables"]) == set(actual.native_result["artifacts"])
        for role, ref in actual.native_result["artifacts"].items():
            assert indexed["tables"][role]["path"] == ref["path"]
            assert indexed["tables"][role]["row_count"] == ref["row_count"]
            from runtime_contracts.windows_path_io import read_bytes as io_read_bytes

            assert (
                "sha256:"
                + __import__("hashlib").sha256(io_read_bytes(ref["path"])).hexdigest()
                == ref["sha256"]
            )
        fold_records.append(
            {
                "candidate_id": actual.strategy_id,
                "request_hash": actual.native_request["request_hash"],
                "score_window": actual.native_request["workflow"]["window"],
                "selected_params": actual.native_request["workflow"][
                    "resolved_parameters"
                ],
                "native_checks": actual.validation_report["result_validation"][
                    "checks"
                ],
                "index": actual.shared_artifact_metadata,
            }
        )
    summary = _package4_native_reader(
        runtime,
        public_run_id,
        managed,
        native_result.native_result,
        native_result.validation_report["result_validation"],
        native_result.shared_artifact_metadata,
    )
    saved = {
        "workflow": workflow,
        "start_mode": start_mode,
        "selected_params": result.selected_optimum["params_json"].tolist(),
        "metadata": result.metadata,
        "native_result": native_result.native_result,
        "native_request": native_result.native_request,
        "artifact_indexes": runner._candidate_artifact_indexes,
        "fold_records": fold_records,
        "native_reader_summary": summary,
    }
    (tmp_path / "workflow_acceptance.json").write_text(
        json.dumps(saved, default=str, ensure_ascii=False, indent=2), encoding="utf-8"
    )


def _package4_native_reader(runtime, run_id, managed, native, report, metadata):
    from pathlib import Path
    import hashlib
    from backtester.PerpetualResult_backtester import publication_artifacts
    from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
    from runtime_contracts.windows_path_io import read_bytes as io_read_bytes
    from app.api.perpetual_detail_contract import PerpetualDetailContractService

    indexed = load_candidate_detail_index(
        metadata, managed_root=managed, candidate_id=native["candidate_id"]
    )
    assert set(indexed["tables"]) == set(native["artifacts"])
    for role, ref in native["artifacts"].items():
        assert indexed["tables"][role]["path"] == ref["path"]
        assert indexed["tables"][role]["row_count"] == ref["row_count"]
        assert (
            "sha256:" + hashlib.sha256(io_read_bytes(ref["path"])).hexdigest()
            == ref["sha256"]
        )
    owner, refs = publication_artifacts(
        native, report, Path(native["journal_path"]).parent.parent
    )
    refs[Path(metadata["index_path"])] = "candidate_detail_index.v1"
    specs = [
        {
            "path": path,
            "artifact_type": kind,
            "schema_version": runtime._result_artifact_schema(path, kind),
            "row_count": runtime.registry.result_packages.count_rows(path),
            **({"candidate_id": owner} if kind != "candidate_detail_index.v1" else {}),
        }
        for path, kind in refs.items()
    ]
    from runtime_contracts.windows_path_io import is_file as native_is_file

    if not native_is_file(runtime.registry.result_packages.commit_path(run_id)):
        runtime.registry.publish_result_package(
            run_id=run_id,
            workflow="rolling_validation"
            if "rolling" in run_id
            else "walk_forward_analysis",
            candidates=[{"candidate_id": owner}],
            artifacts=specs,
        )
    summary = PerpetualDetailContractService(runtime.registry).load_summary(
        run_id, owner, metadata=metadata
    )
    assert summary["summary"] == native["summary"]
    return summary


def test_package4_cached_rolling_reader():
    """Reuse completed native execution; no RPC or account calculation."""
    import os
    from pathlib import Path
    from app.runtime.runtime import AppRuntimeService

    evidence = os.environ.get("LO2CIN4BT_PACKAGE4_CACHED_EXECUTION")
    if not evidence:
        pytest.skip("existing completed native workflow checkpoint required")
    path = Path(evidence)
    saved = json.loads(path.read_text(encoding="utf-8"))
    runtime = AppRuntimeService(path.parent / "reader-state")
    run_id = saved["workflow"] + "_" + saved["start_mode"]
    managed = (
        runtime.registry.resolve_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
    )
    fold = saved["folds"][0]
    summary = _package4_native_reader(
        runtime,
        run_id,
        managed,
        fold["native_result"],
        fold["native_report"],
        fold["index"],
    )
    from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
    from runtime_contracts.windows_path_io import read_bytes as io_read_bytes
    import hashlib

    for entry in saved["folds"]:
        assert len(entry["native_report"]["checks"]) == 6
        native = entry["native_result"]
        indexed = load_candidate_detail_index(
            entry["index"], managed_root=managed, candidate_id=native["candidate_id"]
        )
        assert set(indexed["tables"]) == set(native["artifacts"])
        for role, ref in native["artifacts"].items():
            assert indexed["tables"][role]["path"] == ref["path"]
            assert indexed["tables"][role]["row_count"] == ref["row_count"]
            assert (
                "sha256:" + hashlib.sha256(io_read_bytes(ref["path"])).hexdigest()
                == ref["sha256"]
            )
    (path.parent / "workflow_reader_acceptance_all_folds.json").write_text(
        json.dumps(
            {
                "reader_summary": summary,
                "folds": saved["folds"],
                "native_sha256": saved["native_sha256"],
                "status": "PASS; reused completed financial run",
            },
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )


def test_package4_prehistory_insufficient_rejects_before_account(tmp_path):
    import os
    from pathlib import Path
    from backtester.EngineRequest_backtester import strategy_run_from_engine_request
    from dataloader.market_data_bundle import MarketDataBundleV3
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
        UnifiedPortfolioWFARunner,
    )
    from runtime_contracts.windows_path_io import io_path

    if os.environ.get("LO2CIN4BT_PACKAGE4_ACTUAL") != "1":
        pytest.skip("explicit existing release/source required")
    identity = json.loads(
        Path(os.environ["LO2CIN4BT_PACKAGE4_SOURCE_IDENTITY"]).read_text(
            encoding="utf-8-sig"
        )
    )
    request = json.loads(
        Path(os.environ["LO2CIN4BT_PACKAGE4_REQUESTS"]).read_text(encoding="utf-8-sig")
    )[0]
    config = strategy_run_from_engine_request(request)
    config["platform"]["workflow_id"] = "walk_forward_analysis"
    config["data"].update(start_date="2025-04-01", end_date="2025-04-15")
    config["data"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": "prehistory",
    }
    config["computed_fields"][0]["period"] = {"param_ref": "N"}
    config["parameter_domains"] = {"N": [1000]}
    runner = UnifiedPortfolioWFARunner(
        market_data_bundle=MarketDataBundleV3.open(identity["manifest"]),
        strategy_config=config,
        wfa_config={
            "windowing": {"train_size": 10, "test_size": 5, "step_size": 10},
            "optimizer": {"objectives": ["total_return"]},
        },
        artifact_output_dir=tmp_path,
    )
    assert len(runner._windows()) == 1
    with pytest.raises(Exception, match="prehistory_dependency_not_ready") as error:
        runner.run()
    assert not list(Path(io_path(tmp_path)).rglob("period.sqlite"))
    (tmp_path / "insufficient_prehistory_acceptance.json").write_text(
        json.dumps(
            {
                "status": "PASS",
                "error": str(error.value),
                "journal_count": 0,
                "score_window": {"start": "2025-04-01", "end": "2025-04-15"},
            },
            indent=2,
        ),
        encoding="utf-8",
    )


def test_package4_future_mutation_preserves_finance_and_selection(
    tmp_path, monkeypatch
):
    """Synthetic future mutation, sealed through the existing native transaction."""
    import copy
    import hashlib
    import os
    from decimal import Decimal
    from pathlib import Path
    import pyarrow as pa
    import pyarrow.parquet as pq
    from backtester.EngineRequest_backtester import strategy_run_from_engine_request
    from dataloader import market_data_bundle as bundles
    from dataloader.market_data_loader import market_data_spec_from_requirements
    from runtime_contracts.windows_path_io import io_path, read_text
    from runtime_transport import rust_core_bridge as bridge
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
        UnifiedPortfolioWFARunner,
    )
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    if os.environ.get("LO2CIN4BT_PACKAGE4_ACTUAL") != "1":
        pytest.skip("explicit existing final release/source required")
    identity = json.loads(
        Path(os.environ["LO2CIN4BT_PACKAGE4_SOURCE_IDENTITY"]).read_text(
            encoding="utf-8-sig"
        )
    )
    request = json.loads(
        Path(os.environ["LO2CIN4BT_PACKAGE4_REQUESTS"]).read_text(encoding="utf-8-sig")
    )[0]
    baseline = json.loads(
        Path(os.environ["LO2CIN4BT_PACKAGE4_MUTATION_BASELINE"]).read_text(
            encoding="utf-8"
        )
    )
    source = bundles.MarketDataBundleV3.open(identity["manifest"])
    manifest = source.read_manifest()
    mutation = Path(os.environ["LO2CIN4BT_PACKAGE4_MUTATION_ROOT"])
    mutation.mkdir(parents=True, exist_ok=False)
    table = pq.read_table(
        io_path(
            bundles._resolve_v3_bundle_table_path(
                source.manifest_path, manifest, "execution_rows"
            )
        )
    )
    rows = table.to_pandas()
    changed = rows["session_label"].astype(str) >= "2025-05-01"
    for name in ("open", "high", "low", "close"):
        rows.loc[changed, name] = (rows.loc[changed, name] * 1.03).round(2)
    raw = mutation / "future_execution.parquet"
    for name in ("open", "high", "low", "close"):
        index = table.schema.get_field_index(name)
        table = table.set_column(
            index,
            table.schema.field(index),
            pa.array(rows[name], type=table.schema.field(index).type),
        )
    pq.write_table(table, raw)
    descriptor = copy.deepcopy(manifest["execution_stream"]["account_inputs"])
    pack = json.loads(
        read_text(source.manifest_path.parent / descriptor["path"], encoding="utf-8")
    )
    cutoff = pd.Timestamp("2025-05-01", tz="UTC").value // 1_000_000
    mark_count = funding_count = 0
    for mark in pack["marks"]:
        if mark["open_time_ms"] >= cutoff:
            for name in ("open", "high", "low", "close"):
                mark[name] = str(
                    (Decimal(mark[name]) * Decimal("1.03")).quantize(Decimal("0.01"))
                )
            mark_count += 1
    for funding in pack["funding"]:
        if funding["funding_time_ms"] >= cutoff:
            funding["rate"] = format(Decimal(funding["rate"]) + Decimal("0.00001"), "f")
            funding_count += 1
    encoded = json.dumps(pack, separators=(",", ":"), ensure_ascii=False).encode()
    (mutation / descriptor["path"]).write_bytes(encoded)
    descriptor.update(
        content_hash=hashlib.sha256(encoded).hexdigest(), byte_count=len(encoded)
    )
    timeline = source.load_execution_timeline()
    windows = [
        bundles.SessionWindow(
            str(row.session_label),
            row.bar_open_timestamp.isoformat(),
            row.bar_close_timestamp.isoformat(),
        )
        for row in timeline.itertuples()
    ]
    artifact = bundles._execution_ingress_artifact_from_published_path(
        ingress_path=raw,
        session_windows=windows,
        provider_id="binance",
        connector_id="package4_future_mutation_fixture.v1",
        stream_id="execution_day",
    )
    source_identity = dict(artifact.source_identity)
    source_identity.update(market_type="usdt_perpetual", account_inputs=descriptor)
    seal_request = bundles._atomic_seal_request_from_artifacts(artifact, [])
    execution = seal_request["execution_artifact"]
    execution["source_identity"] = source_identity
    without_accounting = {
        key: value for key, value in execution.items() if key != "metadata_accounting"
    }

    def encode_metadata(value):
        return len(
            json.dumps(
                value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
            ).encode("utf-8")
        )

    reserved_bytes = encode_metadata(without_accounting) + sum(
        encode_metadata(row) for row in execution["session_windows"]
    )
    execution["metadata_accounting"]["reserved_encoded_bytes"] = reserved_bytes
    seal_request["aggregate_metadata"]["reserved_encoded_bytes"] = reserved_bytes
    spec = market_data_spec_from_requirements(
        request["data_requirements"], request["strategy"]["stream_binding"]
    )
    sealed = bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
        seal_request,
        draft_manifest=bundles.build_v3_atomic_draft_manifest(spec, seal_request),
        output_root=mutation / "sealed",
    )
    mutated = bundles.MarketDataBundleV3.open(
        Path(sealed["bundle_root"]) / "manifest.json"
    )
    assert (
        mutated.bundle_id != source.bundle_id and mark_count > 0 and funding_count > 0
    )
    config = strategy_run_from_engine_request(request)
    config["platform"]["workflow_id"] = "walk_forward_analysis"
    config["metadata"]["strategy_id"] = "package4_actual_perpetual"
    config["data"].pop("sealed_bundle_reuse", None)
    config["data"].update(start_date="2025-04-01", end_date="2025-04-15")
    config["data"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": "prehistory",
    }
    config["computed_fields"][0]["period"] = {"param_ref": "N"}
    config["parameter_domains"] = {"N": [3, 5]}
    runner = UnifiedPortfolioWFARunner(
        market_data_bundle=mutated,
        strategy_config=config,
        wfa_config={
            "windowing": {"train_size": 10, "test_size": 5, "step_size": 10},
            "optimizer": {"objectives": ["total_return"]},
        },
        artifact_output_dir=tmp_path,
    )
    assert (
        runner._evaluation_interval_metadata["effective_start"] == "2025-04-01"
        and len(runner._windows()) == 1
    )
    captured = []
    original = UnifiedBacktestRunnerBacktester._try_run_perpetual_validation_batch

    def capture(*args, **kwargs):
        returned = original(*args, **kwargs)
        captured.extend(
            {
                "native_result": item.native_result,
                "native_request": item.native_request,
                "native_report": item.validation_report["result_validation"],
            }
            for item in returned[0]
        )
        return returned

    monkeypatch.setattr(
        UnifiedBacktestRunnerBacktester, "_try_run_perpetual_validation_batch", capture
    )
    result = runner.run()
    checkpoint = {
        "scope": "synthetic altered future market/mark/funding fixture; not public data acceptance",
        "source_original": source.bundle_id,
        "source_mutated": mutated.bundle_id,
        "mutation_start": "2025-05-01",
        "changed_market_rows": int(changed.sum()),
        "changed_marks": mark_count,
        "changed_funding": funding_count,
        "selected_params": result.selected_optimum["params_json"].tolist(),
        "all_native_results": captured,
    }
    (tmp_path / "future_mutation_native_execution.json").write_text(
        json.dumps(checkpoint, default=str, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    assert checkpoint["selected_params"] == baseline["selected_params"]
    assert len(captured) == len(baseline["all_native_results"]) == 3
    for old, new in zip(baseline["all_native_results"], captured, strict=True):
        assert (
            old["native_result"]["candidate_id"] == new["native_result"]["candidate_id"]
        )
        assert (
            old["native_request"]["workflow"]["window"]
            == new["native_request"]["workflow"]["window"]
        )
        assert (
            old["native_result"]["summary"]["performance"]
            == new["native_result"]["summary"]["performance"]
        )
        for role in (
            "execution_equity_curve",
            "perpetual_valuation_series",
            "perpetual_fills",
        ):
            left = pq.read_table(
                io_path(old["native_result"]["artifacts"][role]["path"])
            ).to_pandas()
            right = pq.read_table(
                io_path(new["native_result"]["artifacts"][role]["path"])
            ).to_pandas()
            columns = (
                [
                    "Equity_value",
                    "Portfolio_return",
                    "Trade_cost",
                    "Equity_atoms",
                    "Funding_net",
                ]
                if role == "execution_equity_curve"
                else [
                    name
                    for name in left.columns
                    if name.endswith("_atoms")
                    or name
                    in {
                        "side",
                        "event_time_ns",
                        "observation_time_ns",
                        "liquidation_required",
                    }
                ]
            )
            pd.testing.assert_frame_equal(
                left[columns], right[columns], check_exact=True
            )
        assert len(new["native_report"]["checks"]) == 6
    (tmp_path / "future_mutation_acceptance.json").write_text(
        json.dumps(
            {
                "status": "PASS",
                "same_selected_params": True,
                "same_all_candidate_native_performance": True,
                "same_prior_NAV_valuation_fills_financial_values": True,
                "source_original": source.bundle_id,
                "source_mutated": mutated.bundle_id,
                "mutation_start": "2025-05-01",
            },
            indent=2,
        ),
        encoding="utf-8",
    )
