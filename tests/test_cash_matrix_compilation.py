import json
from pathlib import Path

from backtester.EngineRequest_backtester import build_engine_request, strategy_run_from_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester


def test_two_cash_candidates_keep_original_domain_and_separate_request_identity():
    path = Path(__file__).parents[1] / "backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
    config = json.loads(path.read_text())
    config["combo_limits"]["execution_selection"] = [
        {"month_week": 1, "weekday": "monday"},
        {"month_week": 1, "weekday": "tuesday"},
    ]
    normalized = normalize_strategy_run_config(config)
    base = build_engine_request(normalized)
    admission = preflight_execution_capability(base)
    assert admission.candidate_count == 2
    assert admission.result_materialization == "full"
    runner = UnifiedBacktestRunnerBacktester()
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=runner._portfolio_config_from_normalized(normalized), raw_config=normalized
    )
    requests = runner._resolved_engine_requests_for_variants(engine_request=base, variants=variants)
    assert len(requests) == 2
    assert len({request["request_hash"] for request in requests}) == 2
    assert len({request["strategy"]["strategy_id"] for request in requests}) == 2
    for request in requests:
        reconstructed = strategy_run_from_engine_request(request)
        assert reconstructed["parameter_domains"] == normalized["parameter_domains"]
        assert request["workflow"]["workflow_id"] == "parameter_matrix"
        assert request["workflow"]["run_scope"] == "single"
        assert request["workflow"]["combo_guard"]["domain_count"] == 28
        assert request["simulation"]["account"]["starting_balance"] == normalized["simulation"]["account"]["starting_balance"]

import copy
import pytest
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader

def _wfa_config(workflow):
    path = Path(__file__).parents[1] / "backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json"
    loaded = ConfigLoader().load_config(str(path))
    assert loaded is not None
    config = copy.deepcopy(loaded.backtester_config["strategy_run_config"])
    config["platform"]["workflow_id"] = workflow
    return config

@pytest.mark.parametrize("workflow", ["walk_forward_analysis", "rolling_validation"])
@pytest.mark.parametrize("scope", ["validation_train_window", "validation_test_window"])
def test_cash_validation_variants_preserve_scope_window_and_binding(workflow, scope):
    config = _wfa_config(workflow)
    window={"history_start":"2024-01-02","start":"2024-01-03","end":"2024-01-04"}
    base=build_engine_request(config, run_scope=scope, window=window)
    variants=[{"config":{"resolved_params":{"short_ma":short,"long_ma":120}}} for short in (20,30)]
    requests=UnifiedBacktestRunnerBacktester()._resolved_engine_requests_for_variants(engine_request=base,variants=variants)
    assert len({r["strategy"]["strategy_id"] for r in requests}) == 2
    assert len({r["request_hash"] for r in requests}) == 2
    assert [r["workflow"]["resolved_parameters"]["short_ma"] for r in requests] == [20,30]
    for request in requests:
        assert request["workflow"]["run_scope"] == scope
        assert request["workflow"]["window"] == base["workflow"]["window"]
        assert request["simulation"] == base["simulation"]
        assert request["data_requirements"] == base["data_requirements"]

@pytest.mark.parametrize("workflow,scope", [("parameter_matrix","validation_train_window"),("walk_forward_analysis","single"),("walk_forward_analysis","unknown")])
def test_cash_variant_rejects_incompatible_workflow_scope(workflow, scope):
    from backtester.EngineRequest_backtester import engine_request_hash
    base=build_engine_request(_wfa_config("walk_forward_analysis"),run_scope="validation_train_window",window={"history_start":"2024-01-02","start":"2024-01-03","end":"2024-01-04"})
    base=copy.deepcopy(base)
    base["workflow"]["workflow_id"]=workflow
    base["workflow"]["run_scope"]=scope
    base["request_hash"]=engine_request_hash(base)
    with pytest.raises(ValueError):
        UnifiedBacktestRunnerBacktester()._resolved_engine_requests_for_variants(engine_request=base,variants=[{"config":{"resolved_params":{"short_ma":20,"long_ma":120}}}])

@pytest.mark.parametrize("defect", [None,"count","candidate","source","validation"])
def test_cash_wfa_batch_uses_verified_full_native_children(monkeypatch,tmp_path,defect):
    from types import SimpleNamespace
    from runtime_transport import rust_core_bridge
    from metricstracker import MetricsArtifactWriter_metricstracker as writer
    config=_wfa_config("walk_forward_analysis")
    base=build_engine_request(config,run_scope="validation_train_window",window={"history_start":"2024-01-02","start":"2024-01-03","end":"2024-01-04"})
    variants=[{"config":{"resolved_params":{"short_ma":v,"long_ma":120}}} for v in (20,30)]
    runner=UnifiedBacktestRunnerBacktester()
    calls=[]
    monkeypatch.setattr(runner,"_try_run_portfolio_rust_batch",lambda **_: (_ for _ in ()).throw(RuntimeError("legacy path must not run")))
    bundle=SimpleNamespace(bundle_id="bundle",content_hash="seal",manifest_path=tmp_path/"manifest.json",read_manifest=lambda:{"seal":{"content_hash":"seal"}})
    def batch(requests,manifest,**kw):
        calls.append(("batch",kw["result_materialization"],len(requests)))
        results=[{"candidate_id":r["strategy"]["strategy_id"]} for r in requests]
        if defect=="count":
            results.pop()
        if defect=="candidate":
            results[0]["candidate_id"]="wrong"
        return {"schema_version":"cash_engine_batch.v1","cash_results":results,"executed_count":len(requests),"source_content_hash":"seal"}
    native_preflight = rust_core_bridge._ENGINE_SERVICE_CLIENT.request
    monkeypatch.setattr(
        rust_core_bridge, "_ENGINE_SERVICE_CLIENT",
        SimpleNamespace(execute_engine_request_batch=batch, request=native_preflight),
    )
    monkeypatch.setattr(runner,"_persist_replay_inputs",lambda requests,bundle,root:{"request_collection_path":str(root/"replay.json")})
    def projection(**kw):
        children=[]
        rows=[]
        for req,summary in zip(kw["requests"],kw["summaries"],strict=True):
            if summary["candidate_id"]!=req["strategy"]["strategy_id"]:
                raise ValueError("candidate identity differs")
            candidate_root=tmp_path / str(len(children))
            candidate_root.mkdir(exist_ok=True)
            curve=candidate_root / "curve.parquet"
            curve.write_bytes(b"fixture")
            perf={"candidate_id":summary["candidate_id"],"request_hash":req["request_hash"],"source_bundle_id":"wrong" if defect=="source" else "bundle","source_content_hash":"seal","metrics":{"Sharpe":1.2},"equity_curve":{"path":str(curve)}}
            children.append({"Backtest_id":summary["candidate_id"],"cash_performance":perf,"cash_native_validation":{"status":"invalid" if defect=="validation" else "valid","errors":[]},"cash_ledger_result":{"marker":"ledger"},"cash_valuation_result":{"marker":"valuation"},"exported_files":[]})
            rows.append({"strategy_id":summary["candidate_id"],"result_materialization":"full"})
        return {"cash_matrix_results":children,"portfolio_matrix_summary":{"rows":rows},"exported_files":["replay.json"]}
    monkeypatch.setattr(runner,"_cash_matrix_result_projection",projection)
    monkeypatch.setattr(writer,"export_cash_metrics_artifacts",lambda *a,**k: calls.append(("verify",a[0]["candidate_id"])) or {"parquet_path":"verified.parquet","metadata_path":"verified.json"})
    kwargs=dict(variants=variants,market_data={},market_data_bundle=bundle,engine_request=base,portfolio_config=config,cache_dir=None,export_config={"output_dir":str(tmp_path)},run_id_base="wfa-batch",result_materialization="summary_only")
    if defect:
        with pytest.raises(ValueError):
            runner.try_run_rust_matrix_batch(**kwargs)
    else:
        children,rows,exported=runner.try_run_rust_matrix_batch(**kwargs)
        assert calls[0]==("batch","full",2)
        assert len(children)==len(rows)==2 and all(r["result_materialization"]=="full" for r in rows)
        assert [r["strategy_id"] for r in rows]==[c["Backtest_id"] for c in children]
        assert len([x for x in calls if x[0]=="verify"])==2
        assert "verified.parquet" in exported and "replay.json" in exported
        for i, child in enumerate(children):
            context=json.loads((tmp_path / str(i) / "cash_wfa_result_context.v1.json").read_text())
            assert all(not str(path).startswith('\\\\?\\') for path in child['exported_files'])
            assert context["cash_native_validation"]["status"]=="valid"
            assert context["native_request"]["strategy"]["strategy_id"]==child["Backtest_id"]
            assert context["cash_ledger_result"]["marker"]=="ledger" and context["replay_inputs"]["request_collection_path"]


def test_cash_wfa_projection_passes_existing_native_summaries_once(monkeypatch,tmp_path):
    runner=UnifiedBacktestRunnerBacktester()
    seen=[]
    request={"strategy":{"strategy_id":"test:walk_forward_analysis:a_1"},"workflow":{"resolved_parameters":{"a":1},"combo_guard":{"domain_count":1}}}
    summary={"sentinel":"native-summary"}
    monkeypatch.setattr("backtester.UnifiedBacktestRunner_backtester.strategy_run_from_engine_request",lambda req:{"metadata":{"strategy_id":req["strategy"]["strategy_id"]}})
    def project(**kwargs):
        seen.append(kwargs["native_summary"])
        return {"Backtest_id":request["strategy"]["strategy_id"],"cash_performance":{"metrics":{"Sharpe":1.0}},"exported_files":[]}
    monkeypatch.setattr(runner,"_run_cash_ledger_only_v3",project)
    result=runner._cash_matrix_result_projection(market_data_bundle=object(),engine_request=request,strategy_config={},requests=[request],summaries=[summary],export_config={"output_dir":str(tmp_path)},replay={"request_collection_path":"replay"})
    assert seen==[summary]
    assert result["portfolio_matrix_summary"]["rows"][0]["result_materialization"]=="full"


def _checkpoint_test_setup(tmp_path, monkeypatch, *, long_artifact=False):
    import hashlib
    from types import SimpleNamespace
    from backtester import UnifiedBacktestRunner_backtester as mod
    from runtime_transport import rust_core_bridge as bridge
    runner = UnifiedBacktestRunnerBacktester()
    monkeypatch.setattr(mod, "validate_engine_request", lambda request: None)
    monkeypatch.setattr(mod, "strategy_run_from_engine_request", lambda request: {})
    monkeypatch.setattr(runner, "_cash_checkpoint_validate_summary", lambda **kwargs: None)
    requests = [{"strategy": {"strategy_id": cid, "stream_binding": {"id": "s"}},
                 "workflow": {"run_scope": "single", "window": {"start": "a", "end": "b"}},
                 "data_requirements": {"provider": "test"}, "request_hash": cid + "-hash"}
                for cid in ("one", "two")]
    bundle = SimpleNamespace(bundle_id="bundle", content_hash="sourcehash", manifest_path=tmp_path / "manifest.json",
                             read_manifest=lambda: {"seal": {"content_hash": "sourcehash"}})
    storage = {"one": "one", "two": "two"}
    replay = {"native_sha256": "nativehash", "immutable_inputs": [{"path": "sealed", "content_hash": "hash"}]}
    calls = []
    def execute(reqs, manifest, **kwargs):
        calls.append([request["strategy"]["strategy_id"] for request in reqs])
        summaries = []
        if kwargs.get("progress_callback"):
            kwargs["progress_callback"]({"candidate_completed": 0, "candidate_total": len(reqs)})
        for request in reqs:
            cid = request["strategy"]["strategy_id"]
            folder = tmp_path / "cash-runtime-v230" / cid
            folder.mkdir(parents=True)
            from runtime_contracts.windows_path_io import io_path
            artifact = folder / (("long-" + "x" * 190 + ".bin") if long_artifact else "native.bin")
            with open(io_path(artifact), "wb") as stream:
                stream.write(cid.encode())
            digest = hashlib.sha256(cid.encode()).hexdigest()
            summary = {"cash_runtime": {"source": {"path": "outside-owned-output-is-not-an-artifact"}},
                       "cash_native_validation": {"status": "valid", "result_hash": cid + "-result"},
                       "cash_performance": {"candidate_id": cid, "request_hash": request["request_hash"],
                         "source_bundle_id": "bundle", "source_content_hash": "sourcehash", "result_hash": cid + "-result",
                         "equity_curve": {"path": str(artifact), "sha256": digest}, "metrics": {"Native_result_path": str(artifact)}}}
            summaries.append(summary)
        return {"schema_version": "cash_engine_batch.v1", "executed_count": len(reqs),
                "source_content_hash": "sourcehash", "cash_results": summaries}
    monkeypatch.setattr(bridge._ENGINE_SERVICE_CLIENT, "execute_engine_request_batch", execute)
    return runner, requests, bundle, storage, replay, calls


def test_cash_checkpoint_interrupted_reentry_reuses_verified_candidate(tmp_path, monkeypatch):
    runner, requests, bundle, storage, replay, calls = _checkpoint_test_setup(tmp_path, monkeypatch)
    def interrupt(**kwargs):
        if kwargs["request"]["strategy"]["strategy_id"] == "one":
            raise RuntimeError("interrupted")
    monkeypatch.setattr(runner, "_cash_checkpoint_validate_summary", interrupt)
    args = dict(requests=requests, market_data_bundle=bundle, output_root=tmp_path.resolve(), storage=storage,
                timeout=600, replay=replay, progress_callback=None)
    with pytest.raises(RuntimeError, match="interrupted"):
        runner._execute_cash_matrix_checkpointed(**args)
    root = tmp_path / "cash_matrix_checkpoints"
    assert (root / "native_batch.v1.json").is_file()
    assert not (root / "two.raw.json").exists()
    monkeypatch.setattr(runner, "_cash_checkpoint_validate_summary", lambda **kwargs: None)
    assert len(runner._execute_cash_matrix_checkpointed(**args)) == 2
    assert calls == [["one", "two"]]


def test_cash_checkpoint_tampering_is_rejected_without_execution(tmp_path, monkeypatch):
    runner, requests, bundle, storage, replay, calls = _checkpoint_test_setup(tmp_path, monkeypatch)
    args = dict(requests=requests[:1], market_data_bundle=bundle, output_root=tmp_path.resolve(),
                storage={"one": "one"}, timeout=600, replay=replay, progress_callback=None)
    runner._execute_cash_matrix_checkpointed(**args)
    with pytest.raises(ValueError, match="identity differs"):
        runner._execute_cash_matrix_checkpointed(**{**args, "replay": {**replay, "native_sha256": "different"}})
    (tmp_path / "cash-runtime-v230" / "one" / "native.bin").write_bytes(b"tampered")
    with pytest.raises(ValueError, match="artifact hash differs|artifacts differ"):
        runner._execute_cash_matrix_checkpointed(**args)
    assert calls == [["one"]]


def test_cash_checkpoint_exact_set_and_global_progress(tmp_path, monkeypatch):
    runner, requests, bundle, storage, replay, calls = _checkpoint_test_setup(tmp_path, monkeypatch)
    args = dict(requests=requests, market_data_bundle=bundle, output_root=tmp_path.resolve(), storage=storage,
                timeout=600, replay=replay, progress_callback=None)
    with pytest.raises(ValueError, match="exact set"):
        runner._execute_cash_matrix_checkpointed(**{**args, "storage": {"one": "one"}})
    mismatched = [requests[0], {**requests[1], "data_requirements": {"provider": "different"}}]
    with pytest.raises(ValueError, match="source/window binding"):
        runner._execute_cash_matrix_checkpointed(**{**args, "requests": mismatched})
    events = []
    runner._execute_cash_matrix_checkpointed(**{**args, "progress_callback": events.append})
    assert [event["candidate_completed"] for event in events] == [0, 2, 2]
    assert [event["checkpoint_completed"] for event in events[1:]] == [1, 2]
    assert all(event["candidate_total"] == 2 for event in events)
    assert calls == [["one", "two"]]


def test_cash_checkpoint_raw_response_survives_post_native_validation_failure(tmp_path, monkeypatch):
    runner, requests, bundle, storage, replay, calls = _checkpoint_test_setup(tmp_path, monkeypatch)
    args = dict(requests=requests[:1], market_data_bundle=bundle, output_root=tmp_path.resolve(),
                storage={"one": "one"}, timeout=600, replay=replay, progress_callback=None)
    def fail_validation(**kwargs): raise RuntimeError("validation unavailable")
    monkeypatch.setattr(runner, "_cash_checkpoint_validate_summary", fail_validation)
    with pytest.raises(RuntimeError, match="validation unavailable"):
        runner._execute_cash_matrix_checkpointed(**args)
    assert (tmp_path / "cash_matrix_checkpoints" / "one.raw.json").is_file()
    assert not (tmp_path / "cash_matrix_checkpoints" / "one.verified.json").exists()
    monkeypatch.setattr(runner, "_cash_checkpoint_validate_summary", lambda **kwargs: None)
    assert len(runner._execute_cash_matrix_checkpointed(**args)) == 1
    assert calls == [["one"]]
    assert (tmp_path / "cash_matrix_checkpoints" / "one.verified.json").is_file()


def test_cash_checkpoint_windows_long_artifact_path(tmp_path, monkeypatch):
    runner, requests, bundle, storage, replay, calls = _checkpoint_test_setup(tmp_path, monkeypatch, long_artifact=True)
    args = dict(requests=requests[:1], market_data_bundle=bundle, output_root=tmp_path.resolve(),
                storage={"one": "one"}, timeout=600, replay=replay, progress_callback=None)
    runner._execute_cash_matrix_checkpointed(**args)
    checkpoint = json.loads((tmp_path / "cash_matrix_checkpoints" / "one.raw.json").read_text(encoding="utf8"))
    artifact = checkpoint["native_batch"]["cash_results"][0]["cash_performance"]["equity_curve"]["path"]
    assert len(artifact) > 260
    assert (tmp_path / "cash_matrix_checkpoints" / "one.verified.json").is_file()
    runner._execute_cash_matrix_checkpointed(**args)
    assert calls == [["one"]]
