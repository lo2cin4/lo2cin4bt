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


@pytest.mark.parametrize('case', ['named', 'extra_audit', 'action', 'action_bool', 'action_negative', 'action_missing', 'unknown_target', 'null_target', 'allocation_index', 'scalar', 'fixed', 'legacy', 'bad_ids', 'tampered'])
def test_wfa_cached_summary_verified_projection(tmp_path, case):
    from app.api.payloads import AppPayloadService
    from app.api.service import AppAPIService
    domains = {'period': {'type': 'set', 'values': [5, 10]}} if case == 'scalar' else {}
    context = {'normalized_strategy_run': {'parameter_domains': domains}}
    if case in ('named', 'extra_audit', 'action', 'action_bool', 'action_negative', 'action_missing', 'unknown_target', 'null_target', 'allocation_index', 'bad_ids', 'tampered'):
        context['allocation_search'] = {'target': 'allocation', 'candidates': [{'id': 'base'}, {'id': 'equal'}]}
        context['allocation_search_template'] = {'parameter_domains': {'allocation_profile': {'type': 'set', 'values': ['base', 'wrong' if case == 'bad_ids' else 'equal']}}}
        search = context['allocation_search']
        if case.startswith('action'):
            search['target'] = 'action'
            if case != 'action_missing':
                search['action_index'] = {'action': 0, 'action_bool': True, 'action_negative': -1}[case]
        elif case == 'unknown_target':
            search['target'] = 'other'
        elif case == 'null_target':
            search['target'] = None
        elif case == 'allocation_index':
            search['action_index'] = 0
    sidecar = {'workflow': 'walk_forward_analysis', 'row_contract': 'selected_optimum_per_window', 'source_context': context}
    side = tmp_path / 'result_metadata.json'
    side.write_text(json.dumps(sidecar), encoding='utf8')
    (tmp_path / 'unrelated.json').write_text('{}', encoding='utf8')
    cache = tmp_path / 'cache.json'
    original = {'strategy_summary': {'workflow_id': 'single_backtest', 'annualization': {'value': 252}}, 'rows': [{'x': 1}]}
    cache.write_text(json.dumps(original), encoding='utf8')
    class Store:
        def load_committed(self, run):
            return {'artifacts': [] if case == 'legacy' else [{'artifact_type': 'wfa_parquet', 'relative_path': 'result.parquet'}, {'artifact_type': 'audit_sidecar', 'relative_path': 'result_metadata.json'}] + ([{'artifact_type': 'audit_sidecar', 'relative_path': 'unrelated.json'}] if case == 'extra_audit' else [])}
        def verify_artifact_path(self, run, path):
            if case == 'tampered':
                raise ValueError('tampered')
    payloads = AppPayloadService.__new__(AppPayloadService)
    payloads.registry = SimpleNamespace(result_packages=Store(), app_paths={'root': tmp_path})
    payloads.ensure_wfa_dashboard_payload = lambda run: cache
    payloads._wfa_dashboard_artifact_path = lambda run: tmp_path / 'result.parquet'
    api = AppAPIService.__new__(AppAPIService)
    api.payloads = payloads
    if case in ('bad_ids', 'tampered', 'action_bool', 'action_negative', 'action_missing', 'unknown_target', 'null_target', 'allocation_index'):
        with pytest.raises(ValueError):
            api.wfa_dashboard('run')
        return
    result = api.wfa_dashboard('run')
    assert json.loads(cache.read_text(encoding='utf8')) == original
    assert result['rows'] == original['rows'] and result['strategy_summary']['annualization'] == {'value': 252}
    if case == 'legacy':
        assert result == original
        return
    assert result['strategy_summary']['workflow_id'] == 'walk_forward_analysis'
    assert result['strategy_summary']['parameter_domains'] == (context['allocation_search_template']['parameter_domains'] if case in ('named', 'extra_audit', 'action') else domains)


def test_cash_wfa_canonical_writer_uses_each_validated_request(tmp_path):
    from dataclasses import dataclass
    from backtester.PerpetualBenchmark_backtester import primary_config
    from backtester.StrategyRunConfig_backtester import prepare_wfa_allocation_search, materialize_wfa_allocation_candidate
    from backtester.EngineRequest_backtester import build_engine_request
    from app.runtime import AppRuntimeService

    @dataclass
    class Ledger:
        strategy_id: str
        request_id: str
        request_hash: str
        source_bundle_id: str = "bundle"
        source_content_hash: str = "source"

    @dataclass
    class Valuation(Ledger):
        artifacts: dict = None

    root = Path(__file__).resolve().parents[1]
    base = primary_config(json.loads((root / "backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json").read_text(encoding="utf-8")))
    search = {"target": "allocation", "candidates": [
        {"id": "baseline", "weights": {"VTI": .3, "AVUV": .1, "VXUS": .2, "SGOL": .2, "DBMF": .2}},
        {"id": "equal", "weights": {"VTI": .2, "AVUV": .2, "VXUS": .2, "SGOL": .2, "DBMF": .2}}]}
    template, checked = prepare_wfa_allocation_search(base, search)
    template["platform"]["workflow_id"] = "walk_forward_analysis"
    children = []
    for name in ("baseline", "equal"):
        config = materialize_wfa_allocation_candidate(template, checked, name)
        request = build_engine_request(config, run_scope="validation_train_window", resolved_parameters={"allocation_profile": name},
            window={"history_start": "2020-01-01", "start": "2021-01-01", "end": "2021-12-31"})
        cid = request["strategy"]["strategy_id"]
        ledger = Ledger(cid, request["request_id"], request["request_hash"])
        valuation = Valuation(cid, request["request_id"], request["request_hash"], artifacts={"valuation_series": {"path": "valuation"}})
        performance = {"candidate_id": cid, "request_hash": request["request_hash"], "source_bundle_id": "bundle", "source_content_hash": "source", "result_hash": "a" * 64, "equity_curve": {"path": "curve"}}
        report = {"schema_version": "result_validation_report.v1", "status": "valid", "result_hash": "a" * 64, "errors": [], "table_row_counts": {}}
        children.append({"native_request": request, "cash_ledger_result": ledger, "cash_valuation_result": valuation, "cash_performance": performance, "cash_native_validation": report})
    captured = {}
    service = AppRuntimeService.__new__(AppRuntimeService)
    service.registry = SimpleNamespace(resolve_run_paths=lambda _run: {"snapshot_dir": tmp_path},
        write_snapshot_file=lambda _run, name, value: captured.update({name: copy.deepcopy(value)}))
    service._read_json_artifact = lambda _path: {"legacy": "template"}
    service._write_cash_canonical_bundle("run", {"cash_matrix_results": children, "execution_counts": {}})
    rows = captured["canonical_result_bundle.json"]["candidates"]
    assert rows[0]["config"]["allocation"]["weights"]["VTI"] == .3
    assert rows[1]["config"]["allocation"]["weights"]["VTI"] == .2
    bad = copy.deepcopy(children)
    bad[1]["cash_ledger_result"].request_hash = "wrong"
    with pytest.raises(ValueError, match="identity differs"):
        service._write_cash_canonical_bundle("run", {"cash_matrix_results": bad, "execution_counts": {}})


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
    assert request["workflow"]["run_scope"] == "single"
    assert request["workflow"]["window"] is None
    constrained = WalkForwardEngine.admission_request(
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
    assert constrained["workflow"]["run_scope"] == "single"
    assert constrained["workflow"]["window"] is None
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
    runner.artifact_output_dir = None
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
    autorunner_worker = inspect.getsource(AppRuntimeService._execute_registered_autorunner)
    assert "self._finalize_autorunner_outputs(" in autorunner_worker
    autorunner_source = inspect.getsource(AppRuntimeService._finalize_autorunner_outputs)
    wfa_source = inspect.getsource(AppRuntimeService._execute_registered_wfa)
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
            runtime._stage_wfa_native_children(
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


def test_cash_wfa_publication_keeps_native_identity_and_rejects_mismatch(monkeypatch,tmp_path):
    from types import SimpleNamespace
    from app.runtime.run_orchestration import _RunOrchestrationMixin
    import backtester.EngineRequest_backtester as request_mod
    import app.runtime.run_orchestration as orchestration
    from dataloader.market_data_bundle import MarketDataBundleV3
    monkeypatch.setattr(request_mod,"validate_engine_request",lambda _:None)
    monkeypatch.setattr(orchestration,"strategy_run_from_engine_request",lambda _:{"metadata":{},"data":{}})
    runtime=object.__new__(_RunOrchestrationMixin)
    events=[]
    owner={"run_id":"child","managed_root":str(tmp_path/"managed_artifacts"),"request_hash":"hash"}
    class Registry:
        def build_run_paths(self,_):return {"snapshot_dir":tmp_path}
        def resolve_run_paths(self,_):return {"snapshot_dir":tmp_path}
        def write_snapshot_file(self,run,name,value):events.append(("snapshot",name))
        def write_registry_entry(self,value):events.append(("registry",value["run_id"]))
    runtime.registry=Registry()
    monkeypatch.setattr(runtime,"_wfa_oos_artifact_owner",lambda *_:owner)
    (tmp_path/"manifest.json").write_text("{}")
    bundle=SimpleNamespace(bundle_id="bundle",content_hash="seal",validate_against_engine_request=lambda _:None)
    monkeypatch.setattr(MarketDataBundleV3,"open",lambda _:bundle)
    monkeypatch.setattr(runtime,"_write_cash_canonical_bundle",lambda *a:events.append(("canonical",a[0])))
    monkeypatch.setattr(runtime,"_validate_cash_ledger_result",lambda **_: {},raising=False)
    monkeypatch.setattr(runtime,"_validate_cash_valuation_result",lambda **_: {},raising=False)
    monkeypatch.setattr(runtime,"_cash_no_trade_attestation",lambda *_:None,raising=False)
    monkeypatch.setattr(runtime,"_write_cash_valuation_summary_artifacts",lambda *a,**k:{"summary_path":"summary","manifest_path":"manifest"},raising=False)
    def index_writer(run_id, payload):
        events.append(("index",run_id))
        assert not payload.get("results")
        assert len(payload["cash_matrix_results"]) == 1
        runtime._write_cash_canonical_bundle(run_id, payload)
    monkeypatch.setattr(runtime,"_write_backtest_result_index",index_writer,raising=False)
    monkeypatch.setattr(runtime,"_write_portfolio_matrix_summary",lambda *a:None,raising=False)
    monkeypatch.setattr(runtime,"_collect_directory_artifacts",lambda *_:[],raising=False)
    monkeypatch.setattr(runtime,"_build_artifact_manifest",lambda *_:{"artifacts":[]},raising=False)
    monkeypatch.setattr(runtime,"_write_backtest_chart_payloads",lambda *a: events.append(("chart",a[0])) or [],raising=False)
    monkeypatch.setattr(runtime,"_completion_backtest_detail_artifacts",lambda *a: events.append(("detail",a[0])) or [],raising=False)
    monkeypatch.setattr(runtime,"_publish_result_package",lambda **kw:events.append(("stage_package",kw["run_id"],kw["stage_only"])),raising=False)
    monkeypatch.setattr(runtime,"_now_iso",lambda:"now",raising=False)
    request={"request_id":"request","request_hash":"hash","strategy":{"strategy_id":"cash:walk_forward_analysis:base"},"workflow":{"workflow_id":"walk_forward_analysis","run_scope":"validation_test_window","window":{"start":"a","end":"b"},"combo_guard":{"domain_count":1}}}
    native=SimpleNamespace(strategy_id=request["strategy"]["strategy_id"],request_id="request",request_hash="hash",source_bundle_id="bundle",source_content_hash="seal",realized_pnl_atoms=None)
    record={"request":request,"cash_ledger_result":native,"cash_valuation_result":native,"cash_performance":{"candidate_id":native.strategy_id,"request_hash":"hash","source_bundle_id":"bundle","source_content_hash":"seal","result_hash":"result","metrics":{}},"cash_native_validation":{"status":"valid","errors":[],"result_hash":"result"}}
    record["replay_inputs"]={"request_collection_path":str(tmp_path/"requests.json"),"native_sha256":"native","source_bundle_id":"bundle","source_content_hash":"seal"}
    ref={"schema_version":"wfa_parent_source.v1","parent_run_id":"parent","manifest_relative_path":"manifest.json","bundle_id":"bundle","content_hash":"seal"}
    runtime._publish_cash_wfa_child("parent",owner,[record],{"tradable_benchmark":{"kind":"buy_and_hold"}},ref)
    assert ("canonical","child") in events and ("stage_package","child",True) in events and ("snapshot","wfa_source_context.json") in events
    assert ("snapshot", "cash_matrix_validation.json") in events
    assert ("registry", "child") not in events
    assert events.index(("chart","child")) < events.index(("stage_package","child",True))
    assert events.index(("detail","child")) < events.index(("stage_package","child",True))
    request["workflow"].update(workflow_id="rolling_validation", parameter_domains={}, resolved_parameters={},
        combo_guard={"domain_count":0,"selected_count":0,"estimated_total_combos":0})
    fixed_context={"normalized_strategy_run":{"platform":{"workflow_id":"single_backtest"},"parameter_domains":{}}}
    runtime._publish_cash_wfa_child("parent",owner,[record],fixed_context,ref)
    for changed in ({}, {"allocation_search":{}}, {"normalized_strategy_run":{"platform":{"workflow_id":"single_backtest"},"parameter_domains":{"x":[1]}}}):
        with pytest.raises(ValueError,match="domain count"):
            runtime._publish_cash_wfa_child("parent",owner,[record],changed,ref)
    record["cash_performance"]["request_hash"]="wrong"
    with pytest.raises(ValueError,match="identity"):
        runtime._publish_cash_wfa_child("parent",owner,[record],{},ref)


def test_cash_wfa_real_canonical_writer_and_package_reader_with_saved_context(tmp_path):
    from app.runtime.runtime import AppRuntimeService
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult, CashValuationResult
    source=Path(__file__).resolve().parents[1]/"outputs/app/run_snapshots/20261104_1210cb583f16"
    context_path=source/"cash_reporting_context.json"
    if not context_path.is_file():
        pytest.skip("requires explicitly retained saved 1210cb context")
    saved=json.loads(context_path.read_text(encoding="utf-8"))
    runtime=AppRuntimeService(tmp_path)
    run_id="wfa-canonical-writer-check"
    runtime.registry.write_snapshot_file(run_id,"strategy_run.json",json.loads((source/"strategy_run.json").read_text(encoding="utf-8")))
    child={**saved,"Backtest_id":saved["cash_ledger_result"]["strategy_id"],"cash_ledger_result":CashLedgerOnlyResult(**saved["cash_ledger_result"]),"cash_valuation_result":CashValuationResult(**saved["cash_valuation_result"])}
    counts={"domain_count":1,"selected_count":1,"executed_count":1}
    replay={"request_collection_path":"mock-owned-collection","native_sha256":"mock-native"}
    payload={"cash_matrix_results":[child],"execution_counts":counts,"portfolio_matrix_summary":{"rows":[]},"replay_inputs":replay}
    canonical=runtime._write_cash_canonical_bundle(run_id,payload)
    record=json.loads(canonical.read_text(encoding="utf-8"))
    context=json.loads((canonical.parent/"cash_reporting_context.json").read_text(encoding="utf-8"))
    assert record["execution_counts"]==counts and context["execution_counts"]==counts and context["replay_inputs"]==replay
    store=runtime.registry.result_packages
    store.publish(run_id=run_id,workflow="walk_forward_analysis",candidates=[{"candidate_id":child["Backtest_id"]}],artifacts=[{"path":str(canonical),"artifact_type":"canonical_result_bundle","schema_version":record["schema_version"],"row_count":1}])
    committed=store.load_committed(run_id)
    verified=store.verify_artifact_path(run_id,canonical)
    assert committed["run_id"]==run_id and verified["artifact_type"]=="canonical_result_bundle"


def test_perpetual_wfa_two_objectives_publish_once_and_reject_collision(monkeypatch, tmp_path):
    from types import SimpleNamespace
    import app.runtime.run_orchestration as orchestration
    import backtester.PerpetualResult_backtester as perpetual
    import backtester.SavedBenchmark_backtester as saved
    from dataloader.market_data_bundle import MarketDataBundleV3
    from app.runtime.run_orchestration import _RunOrchestrationMixin

    events = []
    runtime = object.__new__(_RunOrchestrationMixin)
    class Registry:
        def resolve_run_paths(self, _): return {"snapshot_dir": tmp_path}
        def build_run_paths(self, _): return {"snapshot_dir": tmp_path}
        def write_snapshot_file(self, run, name, value): events.append(("snapshot", name))
        def write_registry_entry(self, value): events.append(("registry", value["run_id"]))
    runtime.registry = Registry()
    owner = {"run_id": "child", "managed_root": str(tmp_path), "request_hash": "hash"}
    monkeypatch.setattr(runtime, "_wfa_oos_artifact_owner", lambda *_: owner)
    monkeypatch.setattr(orchestration, "strategy_run_from_engine_request", lambda _: {"metadata": {}})
    monkeypatch.setattr(perpetual, "matrix_row", lambda *_: {})
    monkeypatch.setattr(MarketDataBundleV3, "open", lambda _: SimpleNamespace(bundle_id="bundle", content_hash="seal"))
    monkeypatch.setattr(saved, "prepare_saved_benchmark", lambda *a, **_kw: events.append(("prepare", a[1])) or {})
    monkeypatch.setattr(saved, "produce_prepared", lambda *a: events.append(("baseline", "child")) or {})
    def check_index(run_id, payload):
        assert payload["replay_inputs"]["request_collection_path"] == str(tmp_path / "resolved_engine_requests.json")
    monkeypatch.setattr(runtime, "_write_backtest_result_index", check_index, raising=False)
    monkeypatch.setattr(runtime, "_write_portfolio_matrix_summary", lambda *a: None, raising=False)
    monkeypatch.setattr(runtime, "_collect_directory_artifacts", lambda *_: [], raising=False)
    monkeypatch.setattr(runtime, "_build_artifact_manifest", lambda *_: {}, raising=False)
    def stage_package(**kwargs):
        assert kwargs["stage_only"] is True
        return {"run_id": kwargs["run_id"]}

    runtime.registry.result_packages = SimpleNamespace(
        commit_prepared=lambda *, run_id, prepared: events.append(("package", run_id)),
    )
    monkeypatch.setattr(runtime, "_publish_result_package", stage_package, raising=False)
    monkeypatch.setattr(runtime, "_now_iso", lambda: "now", raising=False)
    (tmp_path / "manifest.json").write_text("{}")
    (tmp_path / "canonical_result_bundle.json").write_text('{"run_id":"batch"}')
    (tmp_path / "replay_inputs.json").write_text(json.dumps({"request_collection_path":str(tmp_path / "resolved_engine_requests.json")}))
    request = {"request_hash":"hash", "workflow":{"workflow_id":"walk_forward_analysis", "window":{}, "resolved_parameters":{}}}
    result = SimpleNamespace(account_model="usdt_perpetual", app_artifact_owner=owner, native_request=request,
        native_result={"candidate_id":"candidate"}, validation_report={"result_validation":{}},
        shared_artifact_metadata={"index_path":str(tmp_path / "index.json")}, config={})
    rows = pd.DataFrame([{"window_id":1,"objective":"a"},{"window_id":1,"objective":"b"}])
    items = [{"window_id":1,"objective":x,"oos_result":result} for x in ("a", "b")]
    metadata = {"source_context":{"normalized_strategy_run":{},"tradable_benchmark":{"kind":"buy_and_hold"}},
        "market_data_bundle_manifest":str(tmp_path / "manifest.json"),"market_data_bundle_id":"bundle","market_data_bundle_hash":"seal"}
    result_packet = {"selected_optimum": rows, "window_backtests": items, "metadata": metadata}
    runtime._link_wfa_perpetual_windows(result_packet)
    staged, benchmarks = runtime._stage_wfa_native_children("parent", result_packet)
    assert len(staged) == 1
    assert not any(kind in {"package", "registry", "baseline"} for kind, _ in events)
    runtime._commit_wfa_native_children(staged, benchmarks)
    assert events.count(("package","child")) == events.count(("baseline","child")) == 1
    assert list(rows.linked_backtest_run_id) == ["child", "child"]
    assert list(rows.linked_backtest_id) == ["candidate", "candidate"]
    assert all(("snapshot", name) in events for name in ("run_config.json", "wfa_source_context.json", "wfa_parent_source.json"))
    other = SimpleNamespace(**vars(result))
    other.native_request = {**request, "request_hash":"different"}
    items[1]["oos_result"] = other
    with pytest.raises(ValueError, match="duplicate child identity"):
        runtime._stage_wfa_native_children("parent", {"selected_optimum":rows,"window_backtests":items,"metadata":metadata})
