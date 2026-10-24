from __future__ import annotations

import copy
import inspect
import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pandas as pd
import pytest


def test_package6_fresh_provider_app_workflows():
    import os
    import hashlib
    import time
    from runtime_contracts.windows_path_io import io_path, read_bytes, read_text
    from runtime_transport import rust_core_bridge as bridge
    from validation_workflow.WalkForwardEngine_validation_workflow import (
        WalkForwardEngine,
    )
    from validation_workflow.ConfigValidator_validation_workflow import ConfigValidator
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
    from app.api.service import AppAPIService

    filled = os.environ.get("LO2CIN4BT_FILLED_SEGMENTED_ACTUAL") == "1"
    if not filled and os.environ.get("LO2CIN4BT_PACKAGE6_ACTUAL") != "1":
        pytest.skip("explicit genuine provider / pinned native acceptance")
    evidence = Path(
        os.environ[
            "LO2CIN4BT_FILLED_SEGMENTED_EVIDENCE"
            if filled
            else "LO2CIN4BT_PACKAGE6_EVIDENCE"
        ]
    )
    native_sha = hashlib.sha256(read_bytes(bridge._ENGINE_SERVICE_BIN)).hexdigest()
    assert native_sha == (
        os.environ["LO2CIN4BT_FILLED_NATIVE_SHA256"]
        if filled
        else "328d78cd56368676fb78f0a5392fb9eb81bc26d8846f4ec609cfb4e2a223a995"
    )
    assert bridge._rust_bin_command(
        bridge._ENGINE_SERVICE_BIN, "engine_service_cli"
    ) == [str(bridge._ENGINE_SERVICE_BIN)]
    prepared = []
    start = "2025-01-01" if filled else "2025-04-01"
    for workflow, end, fold_count in [
        ("walk_forward_analysis", "2025-04-16", 1),
        ("rolling_validation", "2025-04-26", 2),
    ]:
        if filled:
            end = "2026-01-01"
        sizes = (
            (180, 180, 180)
            if filled and fold_count == 1
            else (120, 120, 120)
            if filled
            else (10, 5, 10)
        )
        config = json.loads(
            (
                Path(__file__).parent
                / "fixtures/perpetual/strategy-run-config-binding.json"
            ).read_text(encoding="utf-8")
        )
        config["data"].pop("evaluation_window", None)
        config["data"].pop("sealed_bundle_reuse", None)
        config["platform"]["workflow_id"] = workflow
        config["metadata"]["strategy_id"] = (
            "filled_segmented_perpetual" if filled else "package6_fresh_perpetual"
        )
        config["computed_fields"][0]["period"] = {"param_ref": "N"}
        config["parameter_domains"] = {"N": [20, 50] if filled else [3, 5]}
        config["data"].update(
            start_date=start,
            end_date=end,
            evaluation_policy={
                "contract_version": "evaluation-policy.v1",
                "start_mode": "cold_start",
            },
        )
        state = evidence / ("wfa" if fold_count == 1 else "rolling")
        assert not state.exists(), "fresh case must never replace an existing run"
        configs = (
            REPO_ROOT
            / "workspace/wfa"
            / ("filled_segmented_" + workflow + "_20261011_a1")
            if filled
            else REPO_ROOT / "workspace/runs" / ("package6_fresh_" + workflow + "_a2")
        )
        configs.mkdir(parents=True, exist_ok=False)
        strategy = configs / "strategy.json"
        strategy.write_text(json.dumps(config, indent=2), encoding="utf-8")
        state_strategy = state / strategy.relative_to(REPO_ROOT)
        state_strategy.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(strategy, state_strategy)
        wfa = {
            "schema_version": "wfa_run",
            "strategy_run_path": strategy.relative_to(REPO_ROOT).as_posix(),
            "engine": "unified_portfolio_wfa",
            "platform": {"workflow_id": workflow},
            "windowing": {
                "mode": "rolling",
                "size_mode": "count",
                "train_size": sizes[0],
                "test_size": sizes[1],
                "step_size": sizes[2],
                "target_window_count": 1,
            },
            "optimizer": {
                "type": "grid",
                "objectives": ["total_return"],
                "primary_objective": "total_return",
                "selection_constraints": {"enabled": False},
            },
            "acceptance": {"require_positive_oos": False},
            "outputs": {
                "selected_optimum": True,
                "candidate_diagnostics": True,
                "window_backtests": True,
            },
        }
        path = configs / "wfa.json"
        path.write_text(json.dumps(wfa, indent=2), encoding="utf-8")
        assert ConfigValidator().get_validation_errors(str(path)) == []
        assert ConfigLoader().load_config(str(path)) is not None
        request = WalkForwardEngine.admission_request(config, wfa)
        assert request["workflow"]["window"] == {
            "history_start": start,
            "start": start,
            "end": end,
        }
        assert request["data_requirements"]["provider_config"]["provider_options"] == {
            "market_type": "usdt_perpetual",
            "account_inputs": {
                "schema_version": "perpetual_account_inputs.v1",
                "mark_interval": "1h",
            },
        }
        planner = object.__new__(UnifiedPortfolioWFARunner)
        planner._evaluation_session_labels = (
            pd.date_range(start, end, freq="D", inclusive="left")
            .strftime("%Y-%m-%d")
            .tolist()
        )
        planner.wfa_config = wfa
        planner.strategy_config = config
        windows = planner._windows()
        assert len(windows) == fold_count
        prepared.append((workflow, state, path, fold_count, windows))
    (evidence / "pre-run-config-plan.json").write_text(
        json.dumps(
            {
                "native_sha256": native_sha,
                "expected_financial_candidates": 9,
                "expected_selected_folds": 3,
                "plans": [
                    {"workflow": w, "config": str(p), "state": str(s), "windows": wins}
                    for w, s, p, _, wins in prepared
                ],
            },
            default=str,
            indent=2,
        ),
        encoding="utf-8",
    )
    for workflow, state, path, fold_count, windows in prepared:
        runtime = AppRuntimeService(state)
        started = time.monotonic()
        completed = runtime.run_wfa_config(
            str(path),
            lambda stage, message: print(workflow, stage, message, flush=True),
        )
        checkpoint = {
            "completion": completed,
            "seconds": time.monotonic() - started,
            "native_sha256": native_sha,
            "state": str(state),
        }
        (evidence / (workflow + "_completion.json")).write_text(
            json.dumps(checkpoint, indent=2), encoding="utf-8"
        )
        assert completed["status"] == "completed", completed
        parent = completed["run_id"]
        manifest = runtime.registry.load_artifact_manifest(parent)
        selected = pd.read_parquet(
            io_path(
                next(
                    row["path"]
                    for row in manifest["artifacts"]
                    if row["artifact_type"] == "wfa_parquet"
                )
            )
        )
        assert (
            len(selected) == fold_count
            and selected["linked_backtest_run_id"].nunique() == fold_count
        )
        source = json.loads(
            read_text(
                runtime.registry.resolve_run_paths(parent)["snapshot_dir"]
                / "market_data_bundle_ref.json",
                encoding="utf-8",
            )
        )
        bundle = MarketDataBundleV3.open(source["manifest_path"])
        assert len(bundle.primary_frame()) == (
            365 if filled else 15 if fold_count == 1 else 25
        )
        sidecar = json.loads(
            read_text(
                next(
                    row["path"]
                    for row in manifest["artifacts"]
                    if row["artifact_type"] == "audit_sidecar"
                ),
                encoding="utf-8",
            )
        )
        expected_sizes = (
            (180, 180, 180)
            if filled and fold_count == 1
            else (120, 120, 120)
            if filled
            else (10, 5, 10)
        )
        assert (
            sidecar["windowing"]["effective_train_size"],
            sidecar["windowing"]["effective_test_size"],
            sidecar["windowing"]["effective_step_size"],
        ) == expected_sizes
        actual_windows = [
            {key: pd.Timestamp(value) for key, value in row.items()} for row in windows
        ]
        for actual, expected in zip(
            selected.to_dict("records"), actual_windows, strict=True
        ):
            for key in ("train_start", "train_end", "test_start", "test_end"):
                assert pd.Timestamp(actual[key]) == expected[key]
        natives = list(
            Path(
                io_path(runtime.registry.resolve_run_paths(parent)["snapshot_dir"])
            ).rglob("perpetual_backtest_result.v1.json")
        )
        for row in selected.to_dict("records"):
            natives.extend(
                Path(
                    io_path(
                        runtime.registry.resolve_run_paths(
                            row["linked_backtest_run_id"]
                        )["snapshot_dir"]
                    )
                ).rglob("perpetual_backtest_result.v1.json")
            )
        assert len(natives) == fold_count * 3
        api = AppAPIService(state)
        readback = []
        native_evidence = []
        for native_path in natives:
            native = json.loads(read_text(native_path, encoding="utf-8"))
            canonical = json.loads(
                read_text(
                    next(
                        p
                        for p in native_path.parent.parent.glob("*.json")
                        if json.loads(read_text(p, encoding="utf-8")).get(
                            "schema_version"
                        )
                        == "canonical_result_bundle.v1"
                    ),
                    encoding="utf-8",
                )
            )
            report = next(
                row["run_validation"]["result_validation"]
                for row in canonical["candidates"]
                if row["strategy_id"] == native["candidate_id"]
            )
            assert (
                report["status"] == "valid"
                and len(report["checks"]) == 6
                and all(row["status"] == "passed" for row in report["checks"])
            )
            native_evidence.append(
                {
                    "native_result": native,
                    "validation": report,
                    "financial_sha256": {
                        role: hashlib.sha256(read_bytes(ref["path"])).hexdigest()
                        for role, ref in native["artifacts"].items()
                    },
                }
            )
        for row in selected.to_dict("records"):
            child = row["linked_backtest_run_id"]
            candidate = row["linked_backtest_id"]
            readback.append(
                {
                    "selected": row,
                    "summary": api.backtest_detail(child, candidate),
                    "account": api.backtest_detail_section(
                        child, candidate, "perpetual_account_history"
                    ),
                    "fills": api.backtest_detail_section(
                        child, candidate, "perpetual_fills"
                    ),
                }
            )
        dashboard = api.wfa_dashboard(parent)
        (evidence / (workflow + "_formal-readback.json")).write_text(
            json.dumps(
                {
                    "completion": checkpoint,
                    "source": source,
                    "native": native_evidence,
                    "selected_folds": readback,
                    "dashboard": dashboard,
                },
                default=str,
                indent=2,
            ),
            encoding="utf-8",
        )
        if filled:
            fill_counts = [
                len(
                    pd.read_parquet(
                        io_path(
                            next(
                                item["native_result"]["artifacts"]["perpetual_fills"][
                                    "path"
                                ]
                                for item in native_evidence
                                if item["native_result"]["candidate_id"]
                                == row["selected"]["linked_backtest_id"]
                                and row["selected"]["linked_backtest_run_id"]
                                in item["native_result"]["artifacts"][
                                    "perpetual_fills"
                                ]["path"]
                            )
                        )
                    )
                )
                for row in readback
            ]
            assert sum(fill_counts) > 0, (workflow, fill_counts)
            (evidence / (workflow + "_compact-acceptance.json")).write_text(
                json.dumps(
                    {
                        "status": "pass",
                        "parent": parent,
                        "seconds": checkpoint["seconds"],
                        "native_sha256": native_sha,
                        "selected_folds": fold_count,
                        "fill_counts": fill_counts,
                        "native_validations": len(native_evidence),
                        "source": source,
                        "state": str(state),
                    },
                    indent=2,
                ),
                encoding="utf-8",
            )
            print(
                workflow,
                "PASS",
                checkpoint["seconds"],
                "fills",
                fill_counts,
                flush=True,
            )


@pytest.mark.parametrize("unavailable", [False, True])
def test_package5_chart_metric_availability(tmp_path, monkeypatch, unavailable):
    from runtime_transport import rust_core_bridge

    runtime = AppRuntimeService(tmp_path)
    paths = runtime.registry.build_run_paths("chart_availability")
    paths["chart_payload_dir"].mkdir(parents=True, exist_ok=True)
    source = tmp_path / "wfa.parquet"
    pd.DataFrame(
        {
            "window_id": [1, 2],
            "oos_calmar": [None, None],
            "oos_sharpe": [None, None],
            "oos_total_return": [0.0, None if unavailable else 0.1],
        }
    ).to_parquet(source)
    monkeypatch.setattr(runtime, "_select_primary_artifact", lambda *_: source)
    captured = []
    monkeypatch.setattr(
        rust_core_bridge,
        "run_plot_bundle_via_cli",
        lambda payload, **_: captured.append(payload) or payload,
    )
    if unavailable:
        with pytest.raises(ValueError, match="missing or non-finite"):
            runtime._write_wfa_chart_payloads("chart_availability", [source])
        assert not captured
    else:
        runtime._write_wfa_chart_payloads("chart_availability", [source])
        assert captured[0]["y_axis"] == "oos_total_return"
        assert captured[0]["series"][0]["y"] == [0.0, 0.1]
        assert captured[0]["artifact_source_refs"] == [str(source)]


@pytest.mark.parametrize("workflow", ["walk_forward_analysis", "rolling_validation"])
def test_package5_admission_preserves_validation_pair(workflow):
    from validation_workflow.WalkForwardEngine_validation_workflow import (
        WalkForwardEngine,
    )

    config = json.loads(
        (
            Path(__file__).parent
            / "fixtures/perpetual/strategy-run-config-binding.json"
        ).read_text(encoding="utf-8")
    )
    config["data"].pop("evaluation_window", None)
    config["platform"]["workflow_id"] = workflow
    config["computed_fields"][0]["period"] = {"param_ref": "N"}
    config["parameter_domains"] = {"N": [3, 5]}
    config["data"].update(start_date="2025-04-01", end_date="2025-04-15")
    request = WalkForwardEngine.admission_request(config, {"workflow_id": workflow})
    assert request["workflow"]["workflow_id"] == workflow
    assert request["workflow"]["run_scope"] == "validation_train_window"
    assert request["workflow"]["window"] == {
        "history_start": "2025-04-01",
        "start": "2025-04-01",
        "end": "2025-04-15",
    }
    with pytest.raises(ValueError, match="selection constraints"):
        WalkForwardEngine.admission_request(
            config,
            {
                "workflow_id": workflow,
                "optimizer": {
                    "selection_constraints": {
                        "enabled": True,
                        "min_is_active_rebalances": 1,
                    }
                },
            },
        )
    config["data"]["evaluation_window"] = {
        "history_start": "2025-04-01",
        "score_start": "2025-04-02",
        "score_end": "2025-04-10",
    }
    with pytest.raises(ValueError, match="evaluation_window"):
        WalkForwardEngine.admission_request(config, {"workflow_id": workflow})


@pytest.mark.parametrize("workflow", ["walk_forward_analysis", "rolling_validation"])
def test_package5_actual_app_workflow(tmp_path, monkeypatch, workflow):
    import os
    import hashlib
    from backtester.EngineRequest_backtester import strategy_run_from_engine_request
    from runtime_contracts.windows_path_io import io_path, read_bytes
    from runtime_transport import rust_core_bridge as bridge
    from app.runtime.registry import AppRegistry
    from app.api.service import AppAPIService

    if os.environ.get("LO2CIN4BT_PACKAGE5_ACTUAL") != "1":
        pytest.skip("explicit final binary and genuine saved source required")
    evidence = Path(os.environ["LO2CIN4BT_PACKAGE5_EVIDENCE"])
    identity = json.loads(
        (
            evidence.parent
            / "latest-included-default-acceptance-20261009/matched-public-n50-inputs/identity.json"
        ).read_text(encoding="utf-8-sig")
    )
    original_request = json.loads(
        (
            evidence.parent
            / "latest-included-default-acceptance-20261009/matched-public-n50-inputs/requests.json"
        ).read_text(encoding="utf-8-sig")
    )[0]
    config = strategy_run_from_engine_request(original_request)
    config["platform"]["workflow_id"] = workflow
    config["metadata"]["strategy_id"] = "package5_actual_perpetual"
    end = "2025-04-15" if workflow == "walk_forward_analysis" else "2025-04-25"
    config["data"].update(
        start_date="2025-04-01",
        end_date=end,
        evaluation_policy={
            "contract_version": "evaluation-policy.v1",
            "start_mode": "prehistory"
            if workflow == "rolling_validation"
            else "cold_start",
        },
        sealed_bundle_reuse={
            "source_run_id": identity["source_public_run_id"],
            "bundle_id": identity["bundle_id"],
            "content_hash": identity["bundle_id"].removeprefix("mdbv3-sha256-"),
        },
    )
    config["computed_fields"][0]["period"] = {"param_ref": "N"}
    config["parameter_domains"] = {"N": [3, 5]}
    attempt = os.environ.get("LO2CIN4BT_PACKAGE5_ATTEMPT", "a1")
    state = evidence / ("state_" + workflow + "_" + attempt)
    runtime = AppRuntimeService(state)
    source_manifest = Path(identity["manifest"].removeprefix("\\\\?\\"))
    original_state = Path(str(source_manifest).split("\\outputs\\app\\")[0])
    original_registry = AppRegistry(original_state)
    entry = original_registry.load_registry_entry(identity["source_public_run_id"])
    source_root = (
        runtime.registry.build_run_paths(identity["source_public_run_id"])[
            "snapshot_dir"
        ]
        / "market_data_bundle"
        / identity["bundle_id"]
    )
    shutil.copytree(io_path(source_manifest.parent), io_path(source_root))
    entry["market_data_bundle_manifest"] = str(source_root / "manifest.json")
    runtime.registry.write_registry_entry(entry)
    configs = REPO_ROOT / "workspace/runs" / ("package5_" + workflow + "_" + attempt)
    configs.mkdir()
    strategy_path = configs / "strategy.json"
    strategy_path.write_text(json.dumps(config), encoding="utf-8")
    state_strategy = state / strategy_path.relative_to(REPO_ROOT)
    state_strategy.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(strategy_path, state_strategy)
    wfa = {
        "schema_version": "wfa_run",
        "strategy_run_path": strategy_path.relative_to(REPO_ROOT).as_posix(),
        "engine": "unified_portfolio_wfa",
        "platform": {"workflow_id": workflow},
        "windowing": {
            "mode": "rolling",
            "size_mode": "count",
            "train_size": 10,
            "test_size": 5,
            "step_size": 10,
            "target_window_count": 1,
        },
        "optimizer": {
            "type": "grid",
            "objectives": ["total_return"],
            "primary_objective": "total_return",
            "selection_constraints": {"enabled": False},
        },
        "acceptance": {"require_positive_oos": False},
        "outputs": {
            "selected_optimum": True,
            "candidate_diagnostics": True,
            "window_backtests": True,
        },
    }
    wfa_path = configs / "wfa.json"
    wfa_path.write_text(json.dumps(wfa), encoding="utf-8")
    from validation_workflow.ConfigValidator_validation_workflow import ConfigValidator
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader

    assert ConfigValidator().get_validation_errors(str(wfa_path)) == []
    assert ConfigLoader().load_config(str(wfa_path)) is not None
    original_run = UnifiedPortfolioWFARunner.run

    def bounded_run(runner):
        assert runner._evaluation_interval_metadata["effective_start"] == "2025-04-01"
        assert runner._evaluation_interval_metadata["effective_end"] == end
        assert len(runner._windows()) == (
            1 if workflow == "walk_forward_analysis" else 2
        )
        result = original_run(runner)
        saved = {
            "metadata": result.metadata,
            "selected": result.selected_optimum.to_dict("records"),
            "windows": [
                {
                    "window_id": item["window_id"],
                    "objective": item["objective"],
                    "owner": item["oos_result"].app_artifact_owner,
                    "native_request": item["oos_result"].native_request,
                    "native_result": item["oos_result"].native_result,
                    "validation_report": item["oos_result"].validation_report,
                    "shared_artifact_metadata": item[
                        "oos_result"
                    ].shared_artifact_metadata,
                }
                for item in result.window_backtests
            ],
            "native_sha256": hashlib.sha256(
                read_bytes(bridge._ENGINE_SERVICE_BIN)
            ).hexdigest(),
        }
        (evidence / (workflow + "_finance_checkpoint.json")).write_text(
            json.dumps(saved, default=str, indent=2), encoding="utf-8"
        )
        return result

    monkeypatch.setattr(UnifiedPortfolioWFARunner, "run", bounded_run)
    completed = runtime.run_wfa_config(str(wfa_path), lambda *args: None)
    (evidence / (workflow + "_app_completion.json")).write_text(
        json.dumps(completed, indent=2), encoding="utf-8"
    )
    assert completed["status"] == "completed", completed
    parent = completed["run_id"]
    selected_paths = list(
        Path(io_path(runtime.registry.resolve_run_paths(parent)["snapshot_dir"])).rglob(
            "*selected_optimum*.parquet"
        )
    )
    assert selected_paths
    selected = pd.read_parquet(io_path(selected_paths[0]))
    assert len(selected) == (1 if workflow == "walk_forward_analysis" else 2)
    if workflow == "rolling_validation":
        assert len(set(selected["params_json"].astype(str))) == 1
        assert selected["linked_backtest_run_id"].nunique() == 2
        assert selected["linked_backtest_id"].nunique() == 1
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    api = AppAPIService(state)
    readback = []
    for row in selected.to_dict("records"):
        child = row["linked_backtest_run_id"]
        candidate = row["linked_backtest_id"]
        summary = api.backtest_detail(child, candidate)
        account = api.backtest_detail_section(
            child, candidate, "perpetual_account_history"
        )
        fills = api.backtest_detail_section(child, candidate, "perpetual_fills")
        readback.append(
            {
                "window_id": row["window_id"],
                "child_run_id": child,
                "candidate_id": candidate,
                "summary": summary,
                "account": account,
                "fills": fills,
            }
        )
    (evidence / (workflow + "_api_readback.json")).write_text(
        json.dumps(readback, default=str, indent=2), encoding="utf-8"
    )


@pytest.mark.parametrize("workflow", ["walk_forward_analysis", "rolling_validation"])
def test_package5_resume_saved_wfa_publication(monkeypatch, workflow):
    import os
    import hashlib
    import datetime
    import pyarrow.parquet as pq
    from runtime_contracts.windows_path_io import io_path, read_bytes, read_text
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from backtester.PerpetualResult_backtester import matrix_row
    from app.api.service import AppAPIService
    from runtime_transport import rust_core_bridge as bridge

    if os.environ.get("LO2CIN4BT_PACKAGE5_RESUME") != "1":
        pytest.skip("explicit saved-finance publication repair only")
    evidence = Path(os.environ["LO2CIN4BT_PACKAGE5_EVIDENCE"])
    state = evidence / (
        "state_walk_forward_analysis_a3"
        if workflow == "walk_forward_analysis"
        else "state_rolling_validation_a4"
    )
    parent = (
        "20261010_504a9117a572"
        if workflow == "walk_forward_analysis"
        else "20261010_50e4e9693ca4"
    )
    runtime = AppRuntimeService(state)
    original_paths = runtime.registry.resolve_run_paths(parent)
    saved_bundle = MarketDataBundleV3.open(
        io_path(
            original_paths["snapshot_dir"]
            / "market_data_bundle"
            / "mdbv3-sha256-cd3eba28870d285d4932201f0a1d1e02776fba3462bca94e904f2e52933c8e4f"
            / "manifest.json"
        )
    )

    def retained_source(**kwargs):
        assert kwargs["reference"]["bundle_id"] == saved_bundle.bundle_id
        saved_bundle.validate_against_engine_request(kwargs["engine_request"])
        return (
            saved_bundle,
            saved_bundle.read_manifest(),
            {"qualification": "retained validated whole sealed source"},
        )

    monkeypatch.setattr(runtime, "_reuse_sealed_market_data_bundle", retained_source)
    monkeypatch.setattr(runtime, "_new_run_id", lambda: parent)
    native_paths = list(
        Path(io_path(state / "outputs/app/run_snapshots")).rglob(
            "perpetual_backtest_result.v1.json"
        )
    )
    assert len(native_paths) == (3 if workflow == "walk_forward_analysis" else 6)
    financial_paths = [
        Path(ref["path"])
        for p in native_paths
        for ref in json.loads(read_text(p, encoding="utf-8"))["artifacts"].values()
    ]
    financial_hashes = {
        str(p): hashlib.sha256(read_bytes(p)).hexdigest() for p in financial_paths
    }

    def saved_batch(self, **kwargs):
        requests = self._resolved_engine_requests_for_variants(
            engine_request=kwargs["engine_request"], variants=kwargs["variants"]
        )
        results = []
        rows = []
        exported = []
        for variant, request in zip(kwargs["variants"], requests, strict=True):
            matches = [
                p
                for p in native_paths
                if json.loads(read_text(p, encoding="utf-8"))["request_hash"]
                == request["request_hash"]
            ]
            assert len(matches) == 1, "saved canonical request must match exactly"
            p = matches[0]
            native = json.loads(read_text(p, encoding="utf-8"))
            canonical_matches = [
                path
                for path in p.parent.parent.glob("*.json")
                if json.loads(read_text(path, encoding="utf-8")).get("schema_version")
                == "canonical_result_bundle.v1"
            ]
            assert len(canonical_matches) == 1
            canonical = canonical_matches[0]
            body = json.loads(read_text(canonical, encoding="utf-8"))
            report = next(
                row["run_validation"]["result_validation"]
                for row in body["candidates"]
                if row["strategy_id"] == native["candidate_id"]
            )
            index = p.parent.parent / "candidate_detail_index.parquet"
            first = pq.read_table(io_path(index)).slice(0, 1).to_pylist()[0]
            metadata = {
                "schema_version": "shared_matrix_artifact_metadata.v2",
                "storage_run_id": first["storage_run_id"],
                "candidate_count": first["candidate_count"],
                "index_schema": "candidate_detail_index.v1",
                "index_path": str(index).removeprefix("\\\\?\\"),
                "index_content_hash": "sha256:"
                + hashlib.sha256(read_bytes(index)).hexdigest(),
                "hash_algorithm": "sha256",
                "reader": "shared_backtest_detail_reader.v1",
            }
            from runtime_contracts.candidate_detail_locator import (
                load_candidate_detail_index,
            )

            load_candidate_detail_index(
                metadata,
                managed_root=Path(kwargs["export_config"]["output_dir"]),
                candidate_id=native["candidate_id"],
            )
            paths = {role: ref["path"] for role, ref in native["artifacts"].items()}
            equity = pq.read_table(io_path(paths["execution_equity_curve"])).to_pandas()
            result_config = copy.deepcopy(variant["config"])
            result_config["strategy_id"] = native["candidate_id"]
            results.append(
                SimpleNamespace(
                    strategy_id=native["candidate_id"],
                    config=result_config,
                    account_model="usdt_perpetual",
                    equity_curve=equity,
                    fills=pq.read_table(io_path(paths["perpetual_fills"])).to_pandas(),
                    native_result=native,
                    native_request=request,
                    validation_report={
                        "result_validation": report,
                        "accounting_fast_path": "rust_perpetual_account",
                    },
                    artifact_paths=paths,
                    shared_artifact_metadata=metadata,
                )
            )
            rows.append(matrix_row(native, report, variant["config"]))
            exported.extend(
                [
                    str(index).removeprefix("\\\\?\\"),
                    str(canonical).removeprefix("\\\\?\\"),
                    *paths.values(),
                    native["journal_path"],
                    str(p).removeprefix("\\\\?\\"),
                ]
            )
        return results, rows, list(dict.fromkeys(exported))

    monkeypatch.setattr(
        UnifiedBacktestRunnerBacktester,
        "_try_run_perpetual_validation_batch",
        saved_batch,
    )
    monkeypatch.setattr(
        bridge._ENGINE_SERVICE_CLIENT,
        "execute_engine_request_batch",
        lambda *a, **k: pytest.fail("finance recomputation prohibited"),
    )
    app_root = state / "outputs/app"
    company = Path(r"C:\Company")
    stamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S%f")
    recovery = company / ".trash" / stamp / app_root.relative_to(company)
    Path(io_path(recovery.parent)).mkdir(parents=True, exist_ok=True)
    shutil.move(io_path(app_root), io_path(recovery))
    shutil.copytree(io_path(recovery), io_path(app_root))
    (evidence / ("publication_resume_recovery_" + stamp + ".json")).write_text(
        json.dumps({"original": str(app_root), "recovery": str(recovery)}),
        encoding="utf-8",
    )
    config_dir = (
        "package5_walk_forward_analysis_a3"
        if workflow == "walk_forward_analysis"
        else "package5_rolling_validation_a4"
    )
    if runtime.registry.load_registry_entry(parent).get("status") == "completed":
        selected_path = next(
            item["path"]
            for item in runtime.registry.load_artifact_manifest(parent)["artifacts"]
            if item["artifact_type"] == "wfa_parquet"
        )
        selected = pd.read_parquet(io_path(selected_path))
        windows = []
        for row in selected.to_dict("records"):
            child = row["linked_backtest_run_id"]
            saved = json.loads(
                read_text(
                    runtime.registry.resolve_run_paths(child)["snapshot_dir"]
                    / "wfa_native_execution.json",
                    encoding="utf-8",
                )
            )
            native = saved["native_result"]
            metadata = saved["shared_artifact_metadata"]
            _unused_canonical = json.loads(
                read_text(
                    Path(metadata["index_path"]).parent
                    / "canonical_result_bundle.json",
                    encoding="utf-8",
                )
            )
            config = json.loads(
                (REPO_ROOT / "workspace/runs" / config_dir / "strategy.json").read_text(
                    encoding="utf-8"
                )
            )
            result = SimpleNamespace(
                account_model="usdt_perpetual",
                app_artifact_owner=runtime._wfa_oos_artifact_owner(
                    parent, saved["request"]
                ),
                native_request=saved["request"],
                native_result=native,
                validation_report={"result_validation": saved["validation_report"]},
                shared_artifact_metadata=metadata,
                config=config,
            )
            windows.append(
                {
                    "window_id": row["window_id"],
                    "objective": row["objective"],
                    "oos_result": result,
                }
            )
        runtime._publish_wfa_native_children(
            parent, {"selected_optimum": selected, "window_backtests": windows}
        )
        completed = {"run_id": parent, "status": "completed"}
    else:
        completed = runtime.run_wfa_config(
            str(REPO_ROOT / "workspace/runs" / config_dir / "wfa.json"), lambda *a: None
        )
        (evidence / (workflow + "_app_resume.json")).write_text(
            json.dumps(completed, indent=2), encoding="utf-8"
        )
    assert completed["status"] == "completed", completed
    selected_files = [
        Path(item["path"])
        for item in runtime.registry.load_artifact_manifest(parent)["artifacts"]
        if item["artifact_type"] == "wfa_parquet"
    ]
    selected = pd.read_parquet(io_path(selected_files[0]))
    assert len(selected) == (1 if workflow == "walk_forward_analysis" else 2)
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    api = AppAPIService(state)
    readback = []
    for row in selected.to_dict("records"):
        child = row["linked_backtest_run_id"]
        candidate = row["linked_backtest_id"]
        readback.append(
            {
                "window_id": row["window_id"],
                "run_id": child,
                "candidate_id": candidate,
                "summary": api.backtest_detail(child, candidate),
                "account": api.backtest_detail_section(
                    child, candidate, "perpetual_account_history"
                ),
                "fills": api.backtest_detail_section(
                    child, candidate, "perpetual_fills"
                ),
            }
        )
    if workflow == "rolling_validation":
        assert (
            selected["params_json"].nunique() == 1
            and selected["linked_backtest_run_id"].nunique() == 2
            and selected["linked_backtest_id"].nunique() == 1
        )
    assert financial_hashes == {
        str(p): hashlib.sha256(read_bytes(p)).hexdigest() for p in financial_paths
    }
    (evidence / (workflow + "_api_recovery_readback.json")).write_text(
        json.dumps(
            {
                "readback": readback,
                "financial_hashes_unchanged": financial_hashes,
                "qualification": "targeted saved-finance continuation; no automatic user-facing resume; 3 overrides source/native-read/original-parent-id",
            },
            default=str,
            indent=2,
        ),
        encoding="utf-8",
    )


from app.runtime.runtime import AppRuntimeService
from backtester.EngineRequest_backtester import canonical_candidate_id
from dataloader.market_data_bundle import MarketDataBundleV3
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
    UnifiedPortfolioWFARunner,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
V3_EXAMPLE = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-bundle-v3.example.json"
)
V3_TABLE_FIXTURES = (
    REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1" / "tables"
)


def _copy_v3_example_bundle(tmp_path: Path) -> MarketDataBundleV3:
    bundle_root = tmp_path / "market_data_bundle_v3"
    bundle_root.mkdir()
    shutil.copy2(V3_EXAMPLE, bundle_root / "manifest.json")
    shutil.copytree(V3_TABLE_FIXTURES, bundle_root / "tables")
    bundle = MarketDataBundleV3.open(bundle_root / "manifest.json")
    assert isinstance(bundle, MarketDataBundleV3)
    return bundle


def test_wfa_window_keeps_original_sealed_v3_bundle_and_window_for_rust(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import validation_workflow.UnifiedPortfolioWFARunner_validation_workflow as runner_module

    sealed_root = tmp_path / "sealed-v3"
    sealed_root.mkdir()
    sealed_manifest = sealed_root / "manifest.json"
    sealed_manifest.write_text("{}", encoding="utf-8")
    sealed_v3 = SimpleNamespace(
        manifest_path=sealed_manifest,
        read_manifest=lambda: {
            "schema_version": "market_data_bundle.v3",
            "lineage": {"adjustment_policy": "raw"},
        },
    )
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.market_data_bundle = sealed_v3
    candidate_id = canonical_candidate_id(
        "wfa_v3_contract_probe",
        "walk_forward_analysis",
    )
    window = {
        "history_start": "2023-12-01",
        "start": "2024-01-02",
        "end": "2024-01-31",
    }
    request = {
        "data_requirements": {},
        "strategy": {"stream_binding": {}},
        "workflow": {
            "workflow_id": "walk_forward_analysis",
            "run_scope": "validation_train_window",
            "window": window,
        },
    }
    runner._candidate_engine_config = lambda *_args, **_kwargs: {"execution": {}}
    runner._candidate_engine_request = lambda *_args, **_kwargs: request
    runner._semantic_combo_suffix = lambda _params: "fixed"

    captured: dict[str, Any] = {}

    def capture_rust_batch(_self: Any, **kwargs: Any) -> Any:
        captured.update(kwargs)
        return ([SimpleNamespace(strategy_id=candidate_id)], [], [])

    monkeypatch.setattr(
        runner_module.UnifiedBacktestRunnerBacktester,
        "try_run_rust_matrix_batch",
        capture_rust_batch,
    )

    results = runner._run_candidates_with_rust(
        candidates=[{"candidate_id": candidate_id, "params": {}, "config": {}}],
        market_data={
            "close": pd.DataFrame(
                {"AAA": [100.0]},
                index=pd.DatetimeIndex(["2024-01-02"]),
            )
        },
        run_id_base="wfa_v3_contract_probe",
        run_scope="validation_train_window",
        evaluation_start=pd.Timestamp("2024-01-02"),
        evaluation_end=pd.Timestamp("2024-01-31"),
    )

    assert results is not None and len(results) == 1
    assert captured["market_data_bundle"] is sealed_v3
    assert captured["market_data_bundle"].manifest_path.parent == sealed_root
    assert captured["engine_request"]["workflow"]["window"] == window


def test_app_bundle_protocol_reads_v3_seal_hash_and_all_nested_table_paths(
    tmp_path: Path,
) -> None:
    bundle = _copy_v3_example_bundle(tmp_path)
    manifest = bundle.read_manifest()

    relative_paths = {
        path.relative_to(bundle.manifest_path.parent).as_posix()
        for path in bundle.artifact_paths()
    }

    assert bundle.content_hash == manifest["seal"]["content_hash"]
    assert relative_paths == {
        "tables/eligibility_mapping.parquet",
        "tables/execution_rows.parquet",
        "tables/reference_market_direction.parquet",
        "tables/session_windows_xkrx.parquet",
        "tables/session_windows_xnys.parquet",
    }
    autorunner_source = inspect.getsource(AppRuntimeService.run_autorunner_config)
    wfa_source = inspect.getsource(AppRuntimeService.run_wfa_config)
    for source in (autorunner_source, wfa_source):
        assert "market_data_bundle.content_hash" in source
        assert "market_data_bundle.artifact_paths()" in source


def _matching_v3_engine_request() -> dict[str, Any]:
    manifest = json.loads(V3_EXAMPLE.read_text(encoding="utf-8"))
    execution = manifest["execution_stream"]
    return {
        "data_requirements": {
            "bundle_schema_version": "market_data_bundle.v3",
            "symbols": list(execution["symbols"]),
            "bar_time": {
                "session_model": {
                    "calendar_id": execution["calendar_id"],
                    "timezone": execution["timezone"],
                    "session_scope": execution["session_scope"],
                },
                "price_model": {"price_basis": execution["price_basis"]},
                "streams": [
                    {
                        "stream_id": execution["stream_id"],
                        "source": {"provider_id": execution["provider_id"]},
                        "bar_spec": copy.deepcopy(execution["bar_spec"]),
                        "timestamp_semantics": copy.deepcopy(
                            execution["timestamp_semantics"]
                        ),
                    }
                ],
            },
        },
        "strategy": {"stream_binding": {"execution_stream_id": execution["stream_id"]}},
    }


@pytest.mark.parametrize(
    ("requirement_key", "requirement"),
    [
        ("benchmark", {"symbol": "^GSPC"}),
        (
            "external_features",
            [{"feature_id": "missing_reference_feature"}],
        ),
    ],
)
def test_v3_binding_rejects_missing_benchmark_or_external_feature_reference(
    requirement_key: str,
    requirement: Any,
) -> None:
    bundle = MarketDataBundleV3.open(V3_EXAMPLE)
    request = _matching_v3_engine_request()
    request["data_requirements"][requirement_key] = requirement

    with pytest.raises(ValueError):
        bundle.validate_against_engine_request(request)


def test_v3_binding_accepts_the_exact_sealed_external_feature_reference() -> None:
    bundle = MarketDataBundleV3.open(V3_EXAMPLE)
    manifest = bundle.read_manifest()
    reference = manifest["reference_streams"][0]
    request = _matching_v3_engine_request()
    feature = copy.deepcopy(reference["feature_identity"])
    feature["availability"]["display_value"] = reference["feature_id"]
    request["data_requirements"]["external_features"] = [feature]

    bundle.validate_against_engine_request(request)


def test_v3_binding_accepts_the_exact_sealed_benchmark_source() -> None:
    bundle = MarketDataBundleV3.open(V3_EXAMPLE)
    reference = bundle.read_manifest()["reference_streams"][0]
    request = _matching_v3_engine_request()
    feature = copy.deepcopy(reference["feature_identity"])
    feature["availability"]["display_value"] = reference["feature_id"]
    request["data_requirements"]["external_features"] = [feature]
    request["data_requirements"]["benchmark"] = {
        "provider": reference["source"]["provider_id"],
        "symbol": reference["source"]["symbol"],
    }

    bundle.validate_against_engine_request(request)


def _assert_selected_summary_native():
    import os
    import hashlib
    from runtime_transport import rust_core_bridge as bridge

    assert (
        os.environ.get("CARGO_TARGET_DIR")
        and os.environ.get("LO2CIN4BT_RUST_PROFILE") == "release"
    ), "fixed native target/profile required; Cargo fallback prohibited"
    expected = os.environ.get("LO2CIN4BT_TEST_NATIVE_SHA256")
    assert (
        expected
        and hashlib.sha256(bridge._ENGINE_SERVICE_BIN.read_bytes()).hexdigest()
        == expected
    ), "fixed native SHA required"
    assert bridge._rust_bin_command(
        bridge._ENGINE_SERVICE_BIN, "engine_service_cli"
    ) == [str(bridge._ENGINE_SERVICE_BIN)], (
        "direct current native required; Cargo fallback prohibited"
    )


def test_selected_perpetual_child_saves_actual_strategy_config(tmp_path):
    _assert_selected_summary_native()
    from backtester.EngineRequest_backtester import build_engine_request

    runtime = AppRuntimeService(tmp_path)
    original = json.loads(
        (
            REPO_ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json"
        ).read_text()
    )
    original["data"].pop("evaluation_window", None)
    original["platform"]["workflow_id"] = "rolling_validation"
    original["computed_fields"][0]["period"] = {"param_ref": "N"}
    original["parameter_domains"] = {"N": [20, 50]}
    parent = "selected_summary_parent"

    class NotExecuted:
        account_model = "usdt_perpetual"

        @property
        def native_result(self):
            raise RuntimeError("native publication sentinel")

    for window_id, period, start, end in [
        (1, 20, "2025-05-01", "2025-08-28"),
        (2, 50, "2025-08-29", "2025-12-26"),
    ]:
        request = build_engine_request(
            original,
            run_scope="validation_test_window",
            resolved_parameters={"N": period},
            window={"history_start": start, "start": start, "end": end},
        )
        result = NotExecuted()
        result.native_request = request
        result.app_artifact_owner = runtime._wfa_oos_artifact_owner(parent, request)
        result.config = {
            "resolved_params": {"N": period},
            "metadata": {
                "source_workflow": "rolling_validation",
                "wfa_window_id": window_id,
            },
        }
        with pytest.raises(RuntimeError, match="native publication sentinel"):
            runtime._publish_wfa_native_children(
                parent,
                {
                    "selected_optimum": pd.DataFrame(),
                    "window_backtests": [
                        {
                            "window_id": window_id,
                            "objective": "total_return",
                            "oos_result": result,
                        }
                    ],
                },
            )
        path = (
            runtime.registry.resolve_run_paths(result.app_artifact_owner["run_id"])[
                "snapshot_dir"
            ]
            / "strategy_run.json"
        )
        saved = json.loads(path.read_text())
        assert saved["computed_fields"][0]["period"] == period
        assert saved["data"]["start_date"] == start and saved["data"]["end_date"] == end
        assert saved["metadata"]["source_workflow"] == "rolling_validation"
        original["computed_fields"][0]["period"] = 999
        assert json.loads(path.read_text())["computed_fields"][0]["period"] == period
        original["computed_fields"][0]["period"] = {"param_ref": "N"}


@pytest.mark.parametrize("method", ["backtest_detail", "backtest_detail_initial"])
def test_selected_perpetual_detail_exposes_saved_strategy_summary(tmp_path, method):
    _assert_selected_summary_native()
    from app.api.service import AppAPIService

    api = AppAPIService(tmp_path)
    candidate = "generic_config:single_backtest:fixed"
    run = "selected_summary_child"
    api.registry.write_snapshot_file(
        run,
        "backtest_result_index.json",
        {"backtests": [{"backtest_id": candidate, "result_type": "usdt_perpetual"}]},
    )
    config = json.loads(
        (
            REPO_ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json"
        ).read_text()
    )
    config["computed_fields"][0]["period"] = 20
    api.registry.write_snapshot_file(run, "strategy_run.json", config)
    api._canonical_backtest_id = lambda run, value: value
    api.payloads.load_committed_candidate_index_metadata = lambda run: {
        "schema_version": "shared_matrix_artifact_metadata.v2"
    }
    native = {
        "result_type": "usdt_perpetual",
        "summary": {"actual_fills": 13},
        "execution_spec": {"proof": "unchanged"},
    }
    api.perpetual_detail_contract.load_summary = lambda *args, **kwargs: dict(native)
    response = getattr(api, method)(run, candidate)
    assert (
        response["summary"] == native["summary"]
        and response["execution_spec"] == native["execution_spec"]
    )
    assert response["strategy_summary"] == api.payloads._strategy_summary(run)
    assert response["strategy_summary"]["entry_rule"]
    assert response["strategy_summary"]["cost_label"]
