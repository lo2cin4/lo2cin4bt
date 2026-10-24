"""Opt-in control-plane derivation and immutable native account relation. No finance."""

import copy
import hashlib
import json
from pathlib import Path
from runtime_contracts.windows_path_io import io_path


def validate_declaration(config):
    data = config.get("data") or {}
    declaration = data.get("tradable_benchmark")
    if (
        not isinstance(declaration, dict)
        or declaration.get("kind") != "buy_and_hold"
        or set(declaration) - {"kind", "weights", "execution_policy"}
    ):
        raise ValueError("tradable_benchmark: unsupported declaration")
    if "execution_policy" in declaration:
        from backtester.InitialHoldBenchmark_backtester import validate_policy

        validate_policy(
            declaration, cash="cash_quantity_capability" in config.get("simulation", {})
        )
        return
    platform = config.get("platform") or {}
    simulation = config.get("simulation") or {}
    symbols = (config.get("universe") or {}).get("symbols") or []
    cash = "cash_quantity_capability" in simulation
    if (
        platform.get("workflow_id") not in ("single_backtest", "parameter_matrix")
        or platform.get("strategy_profile_id")
        not in ("selection_timing_portfolio", "allocation_portfolio")
        or not symbols
        or not (cash or "perpetual_execution_config" in simulation)
    ):
        raise ValueError(
            "tradable_benchmark: native cash/perpetual saved candidate required"
        )
    if len(symbols) > 1:
        weights = declaration.get("weights")
        if (
            not cash
            or (config.get("allocation") or {}).get("method") != "fixed_weights"
            or not isinstance(weights, dict)
            or set(weights) != set(symbols)
            or any(
                isinstance(v, bool) or not isinstance(v, (int, float)) or v <= 0
                for v in weights.values()
            )
            or abs(sum(weights.values()) - 1) > 1e-12
        ):
            raise ValueError(
                "tradable_benchmark: explicit fully invested initial weights required"
            )
    elif "weights" in declaration:
        raise ValueError(
            "tradable_benchmark: single instrument does not accept weights"
        )
    if any(
        (f.get("alignment") or {}).get("policy_version")
        in ("asof_available.v1", "asof_available_v1")
        for f in data.get("external_features") or []
    ):
        raise ValueError("tradable_benchmark: external as-of is unsupported")
    model = (config.get("fill_model") or {}).get("execution_model")
    if not cash and model not in (
        "perpetual_ioc_bar_open.v1",
        "perpetual_ioc_bar_timeline.v2",
    ):
        raise ValueError("tradable_benchmark: unsupported fill model")
    if (
        not cash
        and model.endswith("timeline.v2")
        and (config["fill_model"].get("position_policy") or {}).get(
            "on_entry_signal_while_holding"
        )
        != "ignore_new_signal"
    ):
        raise ValueError("tradable_benchmark: timer route is unsupported")


def primary_config(config):
    result = copy.deepcopy(dict(config))
    result["data"].pop("tradable_benchmark", None)
    return result


def derive_request(config, primary):
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import (
        preflight_execution_capability,
    )

    validate_declaration(config)
    if primary["workflow"]["run_scope"] != "single":
        raise ValueError("tradable_benchmark: Full single only")
    kwargs = dict(
        request_id=primary["request_id"],
        run_scope="single",
        window=primary["workflow"]["window"],
        resolved_parameters=primary["workflow"]["resolved_parameters"],
    )
    if build_engine_request(primary_config(config), **kwargs) != primary:
        raise ValueError(
            "tradable_benchmark: primary request differs from unchanged CONFIG"
        )
    derived = primary_config(config)
    token = hashlib.sha256(primary["strategy"]["strategy_id"].encode()).hexdigest()[:20]
    derived["metadata"]["strategy_id"] = "benchmark_hold_" + token
    derived["computed_fields"] = [
        dict(
            name="hold_decision",
            op="transform.where",
            source="close",
            condition="gt",
            value=0,
            true_value=1,
            false_value=1,
        )
    ]
    if (
        primary["simulation"]["fill_model"]["execution_model"]
        == "perpetual_ioc_bar_open.v1"
    ):
        derived["signals"] = {
            "position_decision": dict(
                field="hold_decision",
                kind="long_flat",
                missing="no_action",
                positive="long",
                negative="flat",
                zero="no_action",
                same_target_policy="hold_until_change",
            )
        }
        derived["allocation"].pop("short_weight", None)
    else:
        derived["signals"] = {
            "entry": dict(field="hold_decision", op="gt", value=0),
            "exit": dict(field="hold_decision", op="lt", value=0),
        }
    derived["risk"]["allow_short"] = False
    derived["risk"]["long_short"] = "long_only"
    request = build_engine_request(
        derived, **dict(kwargs, request_id="benchmark_hold_" + token)
    )

    def terms(r):
        spec = copy.deepcopy(r["simulation"]["perpetual_execution_spec"])
        spec["account"].pop("identity")
        return spec

    if (
        terms(request) != terms(primary)
        or request["workflow"] != primary["workflow"]
        or request["data_requirements"] != primary["data_requirements"]
        or request["simulation"]["fill_model"] != primary["simulation"]["fill_model"]
    ):
        raise ValueError("tradable_benchmark: source/window/financial terms differ")
    preflight_execution_capability(
        request, candidate_count=1, requested_materialization="full"
    )
    return request


def _digest(path):
    return "sha256:" + hashlib.sha256(Path(io_path(path)).read_bytes()).hexdigest()


def _plain(path):
    return Path(str(path).removeprefix("\\\\?\\")).resolve()


def execute_benchmark_account(
    request,
    manifest,
    bundle_root,
    output_root,
    client,
    *,
    idle_allowance,
    progress_callback=None,
):
    """Shared native execution/validation; caller supplies a new account output root."""
    from backtester.PerpetualResult_backtester import validated_response
    from utils.filename_utils import artifact_run_id_from_canonical_id

    root = Path(output_root)
    run = artifact_run_id_from_canonical_id(request["strategy"]["strategy_id"])
    saved_envelope = Path(io_path(root / "benchmark_execution_envelope.json"))
    _unused_cash = "cash_quantity_capability" in request["simulation"]
    if saved_envelope.is_file():
        envelope = json.loads(saved_envelope.read_text(encoding="utf-8"))
    else:
        root.mkdir(parents=True, exist_ok=False)
        envelope = client.execute_engine_request(
            request,
            manifest,
            market_data_bundle_root=str(bundle_root),
            timeout=None,
            idle_heartbeat_timeout=idle_allowance,
            progress_callback=progress_callback,
            artifact_output_dir=str(root),
            artifact_run_id=run,
        )
        with saved_envelope.open("x", encoding="utf-8") as f:
            json.dump(envelope, f, indent=2)
    if "cash_quantity_capability" in request["simulation"]:
        from dataloader.market_data_bundle import MarketDataBundleV3
        from backtester.UnifiedBacktestRunner_backtester import (
            UnifiedBacktestRunnerBacktester,
        )
        from backtester.EngineRequest_backtester import strategy_run_from_engine_request

        bundle = MarketDataBundleV3.open(io_path(Path(bundle_root) / "manifest.json"))
        if not saved_envelope.is_file():
            with saved_envelope.open("x", encoding="utf-8") as f:
                json.dump(envelope, f, indent=2)
        # The existing adapter validates the supplied native result; it cannot
        # execute another account because native_summary is explicitly supplied.
        projected = UnifiedBacktestRunnerBacktester()._run_cash_ledger_only_v3(
            market_data_bundle=bundle,
            engine_request=request,
            strategy_config=strategy_run_from_engine_request(request),
            export_config={"output_dir": str(root), "rust_direct_artifacts": True},
            native_summary=envelope,
        )
        report = projected["cash_native_validation"]
        result = envelope["cash_valuation_result"]
        owner = _plain(
            envelope["cash_performance"]["metrics"]["Native_result_path"]
        ).parent
        summary = Path(io_path(owner / "cash_valuation_result.v1.json"))
        if not summary.is_file():
            with summary.open("x", encoding="utf-8") as f:
                json.dump(result, f, indent=2)
        elif json.loads(summary.read_text(encoding="utf-8")) != result:
            raise ValueError("benchmark saved valuation differs")
        for name, value in [
            ("bound_benchmark_request.json", request),
            ("mandatory_validation.json", report),
        ]:
            path = Path(io_path(owner / name))
            if path.is_file():
                if json.loads(path.read_text(encoding="utf-8")) != value:
                    raise ValueError("benchmark saved validation differs")
            else:
                with path.open("x", encoding="utf-8") as f:
                    json.dump(value, f, indent=2)
        files = [
            str(_plain(p))
            for p in Path(io_path(root)).rglob("*")
            if p.is_file() and not p.name.endswith(("-wal", "-shm"))
        ]
        return result, report, owner, files
    result, report, owner = validated_response(envelope, request, manifest, root, run)
    for name, value in [
        ("bound_benchmark_request.json", request),
        ("mandatory_validation.json", report),
    ]:
        path = Path(io_path(owner / name))
        if path.is_file():
            if json.loads(path.read_text(encoding="utf-8")) != value:
                raise ValueError("benchmark saved validation differs")
        else:
            with path.open("x", encoding="utf-8") as f:
                json.dump(value, f, indent=2)
    files = [
        str(_plain(p))
        for p in Path(io_path(owner)).iterdir()
        if p.is_file() and not p.name.endswith(("-wal", "-shm"))
    ] + [str(_plain(saved_envelope))]
    return result, report, owner, files


def execute_and_save_relation(
    request,
    primary,
    parent,
    parent_report,
    manifest,
    bundle_root,
    managed_root,
    client,
    *,
    idle_allowance,
    progress_callback,
):
    root = Path(managed_root) / "benchmark_accounts"
    result, report, owner, files = execute_benchmark_account(
        request,
        manifest,
        bundle_root,
        root,
        client,
        idle_allowance=idle_allowance,
        progress_callback=progress_callback,
    )
    relation = dict(
        schema_version="tradable_benchmark_relation.v1",
        kind="buy_and_hold",
        primary=dict(
            candidate_id=parent["candidate_id"],
            request_hash=primary["request_hash"],
            result_hash=parent_report["result_hash"],
            native_result_path=str(
                Path(parent["locator_path"]).parent
                / "perpetual_backtest_result.v1.json"
            ),
        ),
        benchmark=dict(
            candidate_id=result["candidate_id"],
            request_hash=request["request_hash"],
            result_hash=report["result_hash"],
            native_result_path=str(owner / "perpetual_backtest_result.v1.json"),
        ),
        source_bundle_id=manifest["bundle_id"],
        source_content_hash=manifest["seal"]["content_hash"],
        window=primary["workflow"]["window"],
        status="validated_account_saved",
        files=[dict(path=p, sha256=_digest(p)) for p in files],
    )
    path = root / "parent_relation.json"
    with path.open("x", encoding="utf-8") as f:
        json.dump(relation, f, indent=2)
    return dict(path=str(path), sha256=_digest(path)), files + [str(path)]


def read_relation(reference, managed_root):
    root = _plain(managed_root)
    path = _plain(reference["path"])
    path.relative_to(root / "benchmark_accounts")
    if _digest(path) != reference["sha256"]:
        raise ValueError("tradable_benchmark: relation hash differs")
    relation = json.loads(Path(io_path(path)).read_text(encoding="utf-8"))
    if relation.get("schema_version") != "tradable_benchmark_relation.v1":
        raise ValueError("tradable_benchmark: relation schema differs")
    for item in relation["files"]:
        p = _plain(item["path"])
        p.relative_to(root / "benchmark_accounts")
        if _digest(p) != item["sha256"]:
            raise ValueError("tradable_benchmark: saved account file hash differs")
    return relation
