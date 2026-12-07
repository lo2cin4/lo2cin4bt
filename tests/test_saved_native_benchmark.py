import json
from pathlib import Path
from types import SimpleNamespace

import pytest


def test_initial_benchmark_identity_binds_source_config_lineage():
    from backtester.InitialHoldBenchmark_backtester import _initial_execution_identity
    from backtester.SavedBenchmark_backtester import identity_hash

    request = {"simulation": {"account": {"starting_balance": 1_000_000}},
               "data_requirements": {"symbols": ["SPY"]},
               "lineage": {"source_config_hash": "first"}}
    kwargs = dict(declaration={"kind": "buy_and_hold"},
                  manifest={"bundle_id": "bundle", "seal": {"content_hash": "seal"}},
                  window={"start": "2020-01-01", "end": "2021-01-01"},
                  engine_hash="engine")
    first = identity_hash(_initial_execution_identity(request=request, **kwargs))
    assert first == identity_hash(_initial_execution_identity(request=request, **kwargs))
    other = dict(request, lineage={"source_config_hash": "second"})
    assert first != identity_hash(_initial_execution_identity(request=other, **kwargs))


def test_saved_benchmark_only_dispatches_once_and_rejects_wrong_binding(
    tmp_path, monkeypatch
):
    from app.runtime.result_package import ResultPackageStore
    from backtester import SavedBenchmark_backtester as mod

    import copy

    terms_request = {
        "strategy": {"stream_binding": {}},
        "data_requirements": {"symbols": ["BTCUSDT"]},
        "simulation": {
            "perpetual_execution_spec": {
                "account": {"identity": {"candidate_id": "a"}}
            },
            "fill_model": {},
            "account": {"leverage_limit": 1},
            "venue": {"venue_id": "SIM"},
            "clock": {"mode": "historical"},
            "risk": {"max_positions": 1, "max_gross_exposure": 1, "allow_short": True},
        },
    }
    changed = copy.deepcopy(terms_request)
    changed["simulation"]["account"]["leverage_limit"] = 2
    assert mod.financial_terms(changed) != mod.financial_terms(terms_request)
    changed = copy.deepcopy(terms_request)
    changed["simulation"]["risk"]["allow_short"] = False
    assert mod.financial_terms(changed) == mod.financial_terms(terms_request)
    cash = copy.deepcopy(terms_request)
    cash["simulation"].pop("perpetual_execution_spec")
    cash["simulation"]["cash_quantity_capability"] = {
        "fee_bps": 10,
        "dividend_reinvestment": "none",
    }
    cash["simulation"]["instrument_terms"] = [{"symbol": "QQQ", "currency": "USD"}]
    changed = copy.deepcopy(cash)
    changed["simulation"]["cash_quantity_capability"]["dividend_reinvestment"] = (
        "same_asset"
    )
    assert mod.financial_terms(changed) != mod.financial_terms(cash)

    store = ResultPackageStore(tmp_path)
    primary = tmp_path / "primary.json"
    primary.write_text('{"schema_version":"primary.v1","value":17}')
    store.publish(
        run_id="primary",
        workflow="single_backtest",
        candidates=[{"candidate_id": "primary-candidate"}],
        artifacts=[
            {
                "path": primary,
                "artifact_type": "primary.v1",
                "schema_version": "primary.v1",
                "candidate_id": "primary-candidate",
                "row_count": 1,
            }
        ],
    )
    original = {p: p.read_bytes() for p in (primary, store.commit_path("primary"))}
    from contextlib import nullcontext

    registry = SimpleNamespace(
        app_paths={"root": tmp_path},
        result_packages=store,
        coordinate_benchmark=lambda _run_id: nullcontext(),
    )
    plan = {
        "baseline_run_id": "benchmark-test",
        "relation_run_id": "benchmark-relation-test",
        "signature": "a" * 64,
        "primary": {
            "run_id": "primary",
            "candidate_id": "primary-candidate",
            "request_hash": "p-request",
            "result_hash": "p-result",
        },
        "request": {
            "strategy": {"strategy_id": "benchmark-candidate"},
            "request_hash": "b-request",
            "simulation": {"perpetual_execution_spec": {"account": "same-terms"}},
        },
        "source_bundle_id": "source",
        "source_content_hash": "sealed",
        "window": {"start": "2026-06-01", "end": "2026-06-30"},
    }
    calls = []
    monkeypatch.setattr(
        "backtester.PerpetualResult_backtester.publication_artifacts",
        lambda *args: None,
    )

    def execute(registry, supplied):
        calls.append(supplied["request"]["strategy"]["strategy_id"])
        assert (
            supplied["request"]["strategy"]["strategy_id"]
            != supplied["primary"]["candidate_id"]
        )
        owner = tmp_path / "run_snapshots/benchmark-test/managed_artifacts/account"
        owner.mkdir(parents=True)
        path = owner / "perpetual_backtest_result.v1.json"
        path.write_text(
            json.dumps(
                {
                    "schema_version": "perpetual_backtest_result.v1",
                    "candidate_id": "benchmark-candidate",
                    "request_hash": "b-request",
                    "source_bundle_id": "source",
                    "source_content_hash": "sealed",
                    "execution_spec": supplied["request"]["simulation"][
                        "perpetual_execution_spec"
                    ],
                }
            )
        )
        (owner / "bound_benchmark_request.json").write_text(
            json.dumps(supplied["request"])
        )
        (owner / "mandatory_validation.json").write_text(
            json.dumps({"result_hash": "b-result"})
        )
        store.publish(
            run_id="benchmark-test",
            workflow="single_backtest",
            candidates=[{"candidate_id": "benchmark-candidate"}],
            artifacts=[
                {
                    "path": path,
                    "artifact_type": "perpetual_backtest_result.v1",
                    "schema_version": "perpetual_backtest_result.v1",
                    "candidate_id": "benchmark-candidate",
                    "row_count": 1,
                },
                {
                    "path": owner / "bound_benchmark_request.json",
                    "artifact_type": "engine_request.v2",
                    "schema_version": "engine_request.v2",
                    "row_count": 1,
                },
                {
                    "path": owner / "mandatory_validation.json",
                    "artifact_type": "mandatory_validation.v1",
                    "schema_version": "mandatory_validation.v1",
                    "row_count": 1,
                },
            ],
        )
        return {
            "run_id": "benchmark-test",
            "candidate_id": "benchmark-candidate",
            "request_hash": "b-request",
            "result_hash": "b-result",
            "native_result_path": str(path),
        }

    monkeypatch.setattr(mod, "_execute_and_publish", execute)
    first = mod.produce_prepared(registry, plan)
    second = mod.produce_prepared(registry, plan)
    assert not first["reused"] and second["reused"]
    assert calls == ["benchmark-candidate"]
    assert all(p.read_bytes() == value for p, value in original.items())
    wrong = dict(plan, primary=dict(plan["primary"], result_hash="wrong-primary"))
    with pytest.raises(ValueError, match="binding"):
        mod.produce_prepared(registry, wrong)
    assert calls == ["benchmark-candidate"]


def test_cash_benchmark_supplies_native_summary_without_second_execution(
    tmp_path, monkeypatch
):
    from backtester.PerpetualBenchmark_backtester import execute_benchmark_account
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    calls = []
    envelope = {
        "cash_native_validation": {"status": "valid"},
        "cash_valuation_result": {"candidate_id": "baseline"},
        "cash_performance": {
            "metrics": {
                "Native_result_path": str(tmp_path / "account/cash_performance.v1.json")
            }
        },
    }

    class Client:
        def execute_engine_request(self, request, manifest, **kwargs):
            calls.append(request["strategy"]["strategy_id"])
            (
                Path(kwargs["artifact_output_dir"]) / "cash_valuation_result.v1.json"
            ).write_text('{"candidate_id":"baseline"}')
            return envelope

    def validate(self, **kwargs):
        assert kwargs["native_summary"] is envelope
        assert kwargs["export_config"]["rust_direct_artifacts"]
        return {"cash_native_validation": envelope["cash_native_validation"]}

    monkeypatch.setattr(
        UnifiedBacktestRunnerBacktester, "_run_cash_ledger_only_v3", validate
    )
    monkeypatch.setattr(
        "dataloader.market_data_bundle.MarketDataBundleV3.open", lambda *args: object()
    )
    monkeypatch.setattr(
        "backtester.EngineRequest_backtester.strategy_run_from_engine_request",
        lambda r: {},
    )
    request = {
        "strategy": {"strategy_id": "baseline"},
        "simulation": {"cash_quantity_capability": {}},
    }
    execute_benchmark_account(
        request, {}, tmp_path, tmp_path / "account", Client(), idle_allowance=10
    )
    assert calls == ["baseline"]


def test_fresh_config_post_publish_uses_saved_producer_and_admits_explicit_cash_weights(
    monkeypatch,
):
    from backtester import SavedBenchmark_backtester as mod
    from backtester.PerpetualBenchmark_backtester import validate_declaration

    config = {
        "platform": {
            "workflow_id": "single_backtest",
            "strategy_profile_id": "allocation_portfolio",
        },
        "simulation": {"cash_quantity_capability": {}},
        "universe": {"symbols": ["A", "B"]},
        "data": {
            "tradable_benchmark": {
                "kind": "buy_and_hold",
                "weights": {"A": 0.3, "B": 0.7},
            }
        },
        "allocation": {"method": "fixed_weights"},
    }
    validate_declaration(config)
    calls = []

    class Store:
        def load_committed(self, run):
            calls.append(("committed", run))
            return {
                "artifacts": [
                    {
                        "artifact_type": "cash_valuation_result.v1",
                        "candidate_id": "primary",
                    }
                ]
            }

    registry = SimpleNamespace(result_packages=Store())
    plan = {"only": "benchmark"}

    def prepare(r, run, cid, declaration):
        assert calls == [("committed", "run")]
        assert declaration == config["data"]["tradable_benchmark"] and cid == "primary"
        return plan

    def produce(r, p):
        assert p is plan
        calls.append(("saved-producer", p))
        return {"reused": True}

    monkeypatch.setattr(mod, "prepare_saved_benchmark", prepare)
    monkeypatch.setattr(mod, "produce_prepared", produce)
    assert mod.produce_config_benchmarks(registry, "run", config) == [{"reused": True}]
    config["data"]["tradable_benchmark"] = {"kind": "buy_and_hold"}
    with pytest.raises(ValueError, match="weights"):
        validate_declaration(config)


def test_saved_canonical_uses_unique_committed_locator_not_native_owner(tmp_path):
    from app.runtime.result_package import ResultPackageStore
    from backtester.SavedBenchmark_backtester import saved_canonical_path

    store = ResultPackageStore(tmp_path)
    snapshot = tmp_path / "run_snapshots/run"
    formal = snapshot / "batch/canonical_result_bundle.json"
    formal.parent.mkdir(parents=True)
    formal.write_text('{"candidates":[]}')
    store.publish(
        run_id="run",
        workflow="parameter_matrix",
        candidates=[{"candidate_id": "candidate"}],
        artifacts=[
            {
                "path": formal,
                "artifact_type": "canonical_result_bundle_json",
                "schema_version": "canonical_result_bundle.v1",
                "row_count": 1,
            }
        ],
    )
    registry = SimpleNamespace(
        result_packages=store,
        app_paths={"root": tmp_path},
        resolve_run_paths=lambda run: {"snapshot_dir": snapshot},
    )
    assert saved_canonical_path(registry, "run") == formal
    # A file guessed under a candidate owner has no authority over this locator.
    guessed = snapshot / "batch/candidate/canonical_result_bundle.json"
    guessed.parent.mkdir()
    guessed.write_text('{"wrong":true}')
    assert saved_canonical_path(registry, "run") == formal


def test_saved_prepare_rejects_profile_and_timer_before_native_dispatch(
    tmp_path, monkeypatch
):
    from backtester import SavedBenchmark_backtester as mod
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    monkeypatch.setattr(
        _ENGINE_SERVICE_CLIENT,
        "execute_engine_request",
        lambda *a, **k: pytest.fail("admission must precede engine"),
    )

    class Store:
        def load_committed(self, *args):
            pytest.fail("admission must precede native derivation")

    registry = SimpleNamespace(
        result_packages=Store(),
        resolve_run_paths=lambda run: {"snapshot_dir": tmp_path},
    )
    config = {
        "platform": {
            "workflow_id": "parameter_matrix",
            "strategy_profile_id": "calendar_event_portfolio",
        },
        "universe": {"symbols": ["BTCUSDT"]},
        "data": {},
        "simulation": {"perpetual_execution_config": {}},
        "fill_model": {
            "execution_model": "perpetual_ioc_bar_timeline.v2",
            "position_policy": {"on_entry_signal_while_holding": "reset_timer"},
        },
    }
    path = tmp_path / "run_config.json"
    for profile, match in [
        ("calendar_event_portfolio", "native cash/perpetual"),
        ("selection_timing_portfolio", "timer"),
    ]:
        config["platform"]["strategy_profile_id"] = profile
        path.write_text(json.dumps(config))
        before = path.read_bytes()
        with pytest.raises(ValueError, match=match):
            mod.prepare_saved_benchmark(registry, "run", "candidate")
        assert path.read_bytes() == before


def test_cash_relation_guard_and_matrix_overlay(tmp_path, monkeypatch):
    from app.api.service import AppAPIService
    from app.api import benchmark_account_report as reports
    from backtester import SavedBenchmark_backtester as saved
    from backtester import InitialHoldBenchmark_backtester as initial

    snapshot = tmp_path / "primary"
    snapshot.mkdir()
    (snapshot / "canonical_result_bundle.json").write_text(json.dumps({"candidates": [
        {"strategy_id": "chosen", "run_validation": {"result_validation": {"result_hash": "result"}}}]}))
    relation_path = tmp_path / "relation.json"
    relation = {"declaration": {}, "primary": {"id": "primary"}, "window": {"start": 1},
        "benchmark": {"run_id": "baseline", "native_result_path": str(tmp_path / "baseline" / "native.json")},
        "source_contract": {"benchmark": {"source_bundle_id": "bundle", "source_content_hash": "hash"}}}
    relation_path.write_text(json.dumps(relation))
    (tmp_path / "baseline").mkdir()
    (tmp_path / "baseline" / "bound_benchmark_request.json").write_text('{}')
    commit = tmp_path / "commit"
    class Store:
        def verify_artifact_path(self, _run, path):
            import hashlib
            return {"content_hash": "sha256:" + hashlib.sha256(Path(path).read_bytes()).hexdigest()}
        def read_scope(self):
            from contextlib import nullcontext
            return nullcontext()
        def matrix_snapshot_scope(self):
            from contextlib import nullcontext
            return nullcontext()
        def read_verified_json_bytes(self, run, path):
            return self.verify_artifact_path(run, path), Path(path).read_bytes()
        def commit_path(self, _): return commit
        def require_candidate_artifact(self, *_): return {}, relation_path
    registry = SimpleNamespace(result_packages=Store(), resolve_run_paths=lambda _: {"snapshot_dir": snapshot},
                               app_paths={"root": tmp_path})
    monkeypatch.setattr(saved, "relation_run_id", lambda *_: "relation")
    monkeypatch.setattr(saved, "_prepare_saved_cash", lambda *a, **k: {"primary": {"id": "primary"},
        "window": {"start": 1}, "primary_request": {}, "account_kind": "cash"})
    monkeypatch.setattr(saved, "financial_terms", lambda _: {"terms": 1})
    monkeypatch.setattr(initial, "comparison_terms", lambda _: {"comparison": 1})
    checked = []
    monkeypatch.setattr(saved, "_verify_baseline", lambda _r, binding, plan: checked.append((binding, plan)))
    assert reports._verified_cash_relation(registry, "run", "chosen") is None
    commit.write_text('ok')
    assert reports._verified_cash_relation(registry, "run", "chosen") is not None
    assert checked[0][1]["source_content_hash"] == "hash"
    relation["window"] = {"start": 2}
    relation_path.write_text(json.dumps(relation))
    with pytest.raises(ValueError, match="primary relation differs"):
        reports._verified_cash_relation(registry, "run", "chosen")
    relation["window"] = {"start": 1}
    relation_path.write_text(json.dumps(relation))
    monkeypatch.setattr(saved, "_verify_baseline", lambda *_: (_ for _ in ()).throw(ValueError("bad baseline")))
    with pytest.raises(ValueError, match="bad baseline"):
        reports._verified_cash_relation(registry, "run", "chosen")
    verified = set()
    with pytest.raises(ValueError, match="bad baseline"):
        reports._verified_cash_relation(registry, "run", "chosen", verified_baselines=verified)
    assert not verified
    checked.clear()
    monkeypatch.setattr(saved, "_verify_baseline", lambda _r, binding, plan: checked.append((binding, plan)))
    reports._verified_cash_relation(registry, "run", "chosen", verified_baselines=verified)
    reports._verified_cash_relation(registry, "run", "chosen", verified_baselines=verified)
    assert len(checked) == 1
    monkeypatch.setattr(initial, "comparison_terms", lambda _: {"comparison": 2})
    reports._verified_cash_relation(registry, "run", "chosen", verified_baselines=verified)
    reports._verified_cash_relation(registry, "run", "chosen", verified_baselines=set())
    assert len(checked) == 3

    service = AppAPIService.__new__(AppAPIService)
    service.registry = registry
    service._default_parameter_review_overrides = lambda: {"ranking": {}, "acceptance": {}}
    source = {"result_type": "cash_spot", "rows": [{"backtest_id": "chosen", "Benchmark_available": False},
        {"backtest_id": "missing", "Benchmark_available": True}],
        "shortlist_rows": [{"backtest_id": "chosen", "Benchmark_available": False}]}
    service.payloads = SimpleNamespace(build_parameter_matrix_payload=lambda *a, **k: source)
    monkeypatch.setattr(reports, "_verified_cash_relation", lambda _r, _id, cid, **kwargs: (object() if cid == "chosen" else None))
    result = service.parameter_matrix("run")
    assert [r["Benchmark_available"] for r in result["rows"]] == [True, False]
    assert result["shortlist_rows"][0]["Benchmark_available"] is True
    assert source["rows"][0]["Benchmark_available"] is False
    monkeypatch.setattr(reports, "_verified_cash_relation", lambda *_, **__: (_ for _ in ()).throw(ValueError("bad binding")))
    with pytest.raises(ValueError, match="bad binding"):
        service.parameter_matrix("run")
    deferred = service.parameter_matrix("run", include_benchmark=False)
    assert [r["Benchmark_available"] for r in deferred["rows"]] == [None, None]
    assert deferred["shortlist_rows"][0]["Benchmark_available"] is None
    assert deferred["benchmark_verification"] == "deferred"


def test_cash_report_keeps_verified_relation_identity_through_projector(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from app.api import benchmark_account_report as reports
    from backtester import SavedBenchmark_backtester as saved
    from runtime_transport import rust_core_bridge

    relation = {"window": {"start": "2020-01-01", "end": "2020-01-02"},
                "source_bundle_id": "bundle", "source_content_hash": "source"}
    artifacts = {}
    for side in ("primary", "benchmark"):
        directory = tmp_path / side
        directory.mkdir()
        cid, request_hash, result_hash = side, side + "-request", side + "-result"
        native = directory / "native.json"
        curve, nav, performance_path = directory / "curve.parquet", directory / "nav.parquet", directory / "cash_performance.v1.json"
        pq.write_table(pa.table({"Time": pa.array([0, 1], type=pa.timestamp("ns", tz="UTC")),
            "Session_label": ["2020-01-01", "2020-01-02"], "Backtest_id": [cid, cid]}), curve)
        pq.write_table(pa.table({"event_time_ns": ["1"], "nav_atoms": ["100"], "currency": ["USD"]}), nav)
        native.write_text(json.dumps({"candidate_id": cid, "request_hash": request_hash, "source_bundle_id": "bundle",
            "source_content_hash": "source", "observed_mark_count": 1, "final_nav_atoms": "100",
            "artifacts": {"valuation_series": {"sha256": side + "-nav"}}}))
        performance_path.write_text(json.dumps({"result_hash": result_hash, "request_hash": request_hash,
            "source_content_hash": "source", "equity_curve": {"path": str(curve)}, "nav_source_sha256": side + "-nav",
            "projection_policy": "opening_cash_then_exact_raw_close_nav.v1", "opening_cash_atoms": "100",
            "currency": "USD", "money_scale": 2, "metrics": {}}))
        artifacts[side] = {"relative_path": str(nav.relative_to(tmp_path)), "content_hash": "sha256:" + side + "-nav"}
        relation[side] = {"run_id": side, "candidate_id": cid, "request_hash": request_hash,
                          "result_hash": result_hash, "native_result_path": str(native)}
    class Store:
        def verify_artifact_path(self, *_): return {}
        def require_candidate_artifact(self, run, *_): return {}, tmp_path / run / "cash_performance.v1.json"
        def load_committed(self, run): return {"artifacts": [artifacts[run]]}
    registry = SimpleNamespace(result_packages=Store(), app_paths={"root": tmp_path})
    plan = {"primary_request": {}, "primary_performance_path": str(tmp_path / "primary" / "cash_performance.v1.json"), "terms": {}}
    monkeypatch.setattr(reports, "_verified_cash_relation", lambda *_: (relation, plan, {}, {"content_hash": "sha256:relation"}, "primary-result"))
    monkeypatch.setattr(saved, "financial_terms", lambda _: {})
    def projector(payload, **_):
        return {"run_id": payload["run_id"], "candidate_id": "primary", "benchmark_candidate_id": "benchmark",
            "primary_request_hash": "primary-request", "benchmark_request_hash": "benchmark-request",
            "primary_result_hash": "primary-result", "benchmark_result_hash": "benchmark-result",
            "relation_hash": payload["relation_hash"], "source_content_hash": "source", "valuation_count": 2}
    monkeypatch.setattr(rust_core_bridge, "run_perpetual_benchmark_report_via_cli", projector)
    result = reports._load_cash_report(registry, "run", "primary")
    assert result["relation_hash"] == "sha256:relation"
    assert result["pair_contract"]["validation"] == "mandatory_native_reports_and_committed_file_sha_rechecked"


def test_cash_prepare_reuses_shared_inputs_without_cross_candidate_leaks(tmp_path, monkeypatch):
    import hashlib
    from backtester import SavedBenchmark_backtester as saved
    from backtester import EngineRequest_backtester as engine
    from dataloader.market_data_bundle import MarketDataBundleV3
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    native_paths = {}
    canonical = {"candidates": []}
    requests = []
    for cid in ("one", "two"):
        owner = snapshot / cid
        owner.mkdir()
        native = owner / "native.json"
        native.write_text(json.dumps({"candidate_id": cid, "request_hash": cid + "-hash",
            "source_bundle_id": "source", "source_content_hash": "seal",
            "window_start": "2020-01-01", "window_end": "2020-12-31"}))
        native_paths[cid] = native
        (owner / "cash_performance.v1.json").write_text(json.dumps({"result_hash": cid + "-result"}))
        canonical["candidates"].append({"strategy_id": cid, "table_paths": {"equity_curve": str(owner / "curve.parquet")},
            "run_validation": {"result_validation": {"result_hash": cid + "-result"}}})
        requests.append({"strategy": {"strategy_id": cid}, "request_hash": cid + "-hash",
            "workflow": {"window": {"start": "2020-01-01", "end": "2020-12-31"}}})
    (snapshot / "canonical_result_bundle.json").write_text(json.dumps(canonical))
    request_path = snapshot / "requests.json"
    request_path.write_text(json.dumps(requests))
    manifest_path = snapshot / "market_data_bundle" / "source" / "manifest.json"
    manifest_path.parent.mkdir(parents=True)
    manifest_path.write_text(json.dumps({"bundle_id": "source", "seal": {"content_hash": "seal"}}))
    class Store:
        def require_candidate(self, *_): return {}
        def require_candidate_artifact(self, _run, cid, _types): return {}, native_paths[cid]
        def verify_artifact_path(self, _run, path):
            return {"content_hash": "sha256:" + hashlib.sha256(Path(path).read_bytes()).hexdigest()}
        def read_verified_json_bytes(self, run, path):
            return self.verify_artifact_path(run, path), Path(path).read_bytes()
        def matrix_artifacts_by_type(self, _run, artifact_type):
            assert artifact_type == "engine_request_collection.v2"
            return [{"artifact_type": artifact_type, "relative_path": str(request_path.relative_to(tmp_path))}]
    registry = SimpleNamespace(result_packages=Store(), resolve_run_paths=lambda _: {"snapshot_dir": snapshot}, app_paths={"root": tmp_path})
    opened = []
    class Bundle:
        def read_manifest(self): return json.loads(manifest_path.read_text())
    monkeypatch.setattr(MarketDataBundleV3, "open", lambda *_: (opened.append(1) or Bundle()))
    monkeypatch.setattr(engine, "validate_engine_request", lambda _: None)
    monkeypatch.setattr(saved, "financial_terms", lambda _: {})
    common = {}
    def prepare(cid, cache): return saved._prepare_saved_cash(registry, "run", cid, {"kind": "buy_and_hold"}, None, derive=False, common_inputs=cache)
    first = prepare("one", common)
    first["primary_request"]["request_hash"] = "polluted"
    second = prepare("two", common)
    assert second["primary_request"]["request_hash"] == "two-hash"
    assert prepare("one", common)["primary_request"]["request_hash"] == "one-hash"
    assert len(opened) == 1
    requests[1]["workflow"]["window"]["end"] = "2021-01-01"
    request_path.write_text(json.dumps(requests))
    with pytest.raises(ValueError, match="period differs"):
        prepare("two", common)
    manifest_path.write_text(json.dumps({"bundle_id": "source", "seal": {"content_hash": "tampered"}}))
    with pytest.raises(ValueError, match="sealed source differs"):
        prepare("one", common)
    with pytest.raises(ValueError, match="sealed source differs"):
        prepare("one", {})


def test_matrix_route_asgi_defaults_and_deferred_query(tmp_path, monkeypatch):
    import asyncio
    from app.api import create_app
    from app.api.service import AppAPIService
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: None)
    calls = []
    def matrix(self, run_id, *, include_benchmark=True, projection="full"):
        calls.append((run_id, include_benchmark, projection))
        return {"include_benchmark": include_benchmark, "projection": projection}
    monkeypatch.setattr(AppAPIService, "parameter_matrix", matrix)
    app = create_app(tmp_path)
    async def invoke(query):
        messages = []
        scope = {"type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET",
                 "scheme": "http", "path": "/api/app/metrics/run-1/parameter-matrix",
                 "raw_path": b"/api/app/metrics/run-1/parameter-matrix", "query_string": query,
                 "headers": [(b"host", b"127.0.0.1:2424")], "server": ("127.0.0.1", 2424), "client": ("127.0.0.1", 1), "root_path": ""}
        async def receive(): return {"type": "http.request", "body": b"", "more_body": False}
        async def send(message): messages.append(message)
        await app(scope, receive, send)
        assert messages[0]["status"] == 200
        return json.loads(b"".join(m.get("body", b"") for m in messages).decode())
    assert asyncio.run(invoke(b"")) == {"include_benchmark": True, "projection": "full"}
    assert asyncio.run(invoke(b"include_benchmark=false")) == {"include_benchmark": False, "projection": "full"}
    assert asyncio.run(invoke(b"projection=basic")) == {"include_benchmark": True, "projection": "basic"}
    assert calls == [("run-1", True, "full"), ("run-1", False, "full"), ("run-1", True, "basic")]


def test_wfa_cash_parent_source_reference_is_owned_and_fail_closed(tmp_path):
    from types import SimpleNamespace
    from backtester.SavedBenchmark_backtester import _cash_wfa_parent_manifest
    child=tmp_path/"child"
    parent=tmp_path/"parent"
    child.mkdir()
    parent.mkdir()
    (parent/"manifest.json").write_text("{}")
    record={"schema_version":"wfa_parent_source.v1","parent_run_id":"parent","manifest_relative_path":"manifest.json","bundle_id":"bundle","content_hash":"seal"}
    ref=child/"wfa_parent_source.json"
    ref.write_text(json.dumps(record))
    checked=[]
    store=SimpleNamespace(verify_artifact_path=lambda run,path:checked.append((run,path)))
    registry=SimpleNamespace(load_registry_entry=lambda _:{"parent_run_id":"parent"},resolve_run_paths=lambda _:{"snapshot_dir":parent})
    native={"source_bundle_id":"bundle","source_content_hash":"seal"}
    from runtime_contracts.windows_path_io import io_path
    assert Path(io_path(_cash_wfa_parent_manifest(registry,store,"child",native,child))).resolve() == Path(io_path(parent/"manifest.json")).resolve()
    assert checked==[("child",ref)]
    for change in ({"content_hash":"wrong"},{"parent_run_id":"other"},{"manifest_relative_path":"../outside"}):
        ref.write_text(json.dumps({**record,**change}))
        with pytest.raises(ValueError):
            _cash_wfa_parent_manifest(registry,store,"child",native,child)


def test_wfa_cash_baseline_keeps_true_oos_window_and_financial_terms():
    import copy
    from backtester.SavedBenchmark_backtester import _validate_cash_baseline_window_terms
    window={"history_start":"2024-01-02","start":"2024-01-03","end":"2024-01-04"}
    primary={"workflow":{"workflow_id":"walk_forward_analysis","run_scope":"validation_test_window","window":window},"strategy":{"stream_binding":{}},"data_requirements":{"symbols":["QQQ"]},"simulation":{"cash_quantity_capability":{},"instrument_terms":[],"fill_model":{"fee":1},"account":{"starting_balance":1000000},"venue":{},"clock":{},"risk":{}}}
    baseline=copy.deepcopy(primary)
    baseline["workflow"].update(workflow_id="single_backtest",run_scope="single")
    _validate_cash_baseline_window_terms(primary,baseline,window)
    assert primary["workflow"]["run_scope"]=="validation_test_window"
    bad=copy.deepcopy(baseline)
    bad["workflow"]["window"]["start"]="2024-01-04"
    with pytest.raises(ValueError,match="window"):
        _validate_cash_baseline_window_terms(primary,bad,window)
    bad=copy.deepcopy(baseline)
    bad["simulation"]["account"]["starting_balance"]=1000
    with pytest.raises(ValueError,match="financial terms"):
        _validate_cash_baseline_window_terms(primary,bad,window)

def test_wfa_cash_baseline_restores_verified_acquisition_bounds():
    from backtester.SavedBenchmark_backtester import _restore_cash_acquisition_bounds
    window={"history_start":"2018-12-12","start":"2019-07-19","end":"2026-07-31"}
    config={"data":{"start_date":"2019-07-19","end_date":"2026-07-31"}}
    context={"normalized_strategy_run":{"data":{"start_date":"2009-01-01","end_date":"2026-08-01"}}}
    assert _restore_cash_acquisition_bounds(config,context,window) is True
    assert config['data']=={"start_date":"2009-01-01","end_date":"2026-08-01"}
    assert window['history_start'] <= window['start'] <= window['end'] < config['data']['end_date']
    ordinary={"data":{"start_date":"2019-07-19","end_date":"2026-08-01"}}
    assert _restore_cash_acquisition_bounds(ordinary,None,window) is True
    assert ordinary['data']['start_date']==window['history_start'] and ordinary['data']['end_date']=="2026-08-01"


def test_wfa_cash_primary_rebuild_rejects_changed_source_terms(monkeypatch,tmp_path):
    import copy
    from backtester import StockPriceBasisConfig_backtester as basis
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.SavedBenchmark_backtester import _validate_wfa_cash_primary_source
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
    repo=Path(__file__).resolve().parents[1]
    loaded=ConfigLoader().load_config(str(repo/"backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json"))
    assert loaded is not None
    effective=loaded.backtester_config["strategy_run_config"]
    context=loaded.source_context
    window={"history_start":"2024-01-02","start":"2024-01-03","end":"2024-01-04"}
    primary=build_engine_request(effective,request_id="wfa-test",run_scope="validation_test_window",window=window,resolved_parameters={"short_ma":20,"long_ma":150})
    monkeypatch.setattr(basis,"bind_request_source",lambda *_:False)
    declaration=context["tradable_benchmark"]
    _validate_wfa_cash_primary_source(context,declaration,primary,tmp_path/"manifest.json")
    bad=copy.deepcopy(primary)
    bad["simulation"]["account"]["starting_balance"]=1000
    with pytest.raises(ValueError,match="differs"):
        _validate_wfa_cash_primary_source(context,declaration,bad,tmp_path/"manifest.json")


@pytest.mark.parametrize("profile", ["baseline", "vti_35"])
def test_wfa_cash_primary_rebuild_allocation_profile(profile, monkeypatch, tmp_path):
    import copy
    from backtester import StockPriceBasisConfig_backtester as basis
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.SavedBenchmark_backtester import _validate_wfa_cash_primary_source
    from backtester.StrategyRunConfig_backtester import materialize_wfa_allocation_candidate
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader

    repo = Path(__file__).resolve().parents[1]
    loaded = ConfigLoader().load_config(str(repo / "backtester/contracts/strategy/examples/wfa-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"))
    context = loaded.source_context
    config = materialize_wfa_allocation_candidate(loaded.backtester_config["strategy_run_config"], context["allocation_search"], profile)
    window = {"history_start": "2024-01-02", "start": "2024-01-03", "end": "2024-01-04"}
    primary = build_engine_request(config, request_id="wfa-test", run_scope="validation_test_window", window=window, resolved_parameters={"allocation_profile": profile})
    monkeypatch.setattr(basis, "bind_request_source", lambda *_: False)
    declaration = context["tradable_benchmark"]
    _validate_wfa_cash_primary_source(context, declaration, primary, tmp_path / "manifest.json")
    bad = copy.deepcopy(context)
    selected = next(row for row in bad["allocation_search"]["candidates"] if row["id"] == profile)
    selected["weights"]["VTI"] = 0.01
    with pytest.raises(ValueError):
        _validate_wfa_cash_primary_source(bad, declaration, primary, tmp_path / "manifest.json")
    bad = copy.deepcopy(primary)
    bad["workflow"]["resolved_parameters"]["allocation_profile"] = "unknown"
    with pytest.raises(ValueError):
        _validate_wfa_cash_primary_source(context, declaration, bad, tmp_path / "manifest.json")
    bad = copy.deepcopy(context)
    bad["allocation_search"] = None
    with pytest.raises((ValueError, TypeError)):
        _validate_wfa_cash_primary_source(bad, declaration, primary, tmp_path / "manifest.json")


def test_wfa_cash_primary_rebuild_fixed_rolling(monkeypatch, tmp_path):
    from backtester import StockPriceBasisConfig_backtester as basis
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.PerpetualBenchmark_backtester import primary_config
    from backtester.SavedBenchmark_backtester import _validate_wfa_cash_primary_source
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader

    repo = Path(__file__).resolve().parents[1]
    loaded = ConfigLoader().load_config(str(repo / "backtester/contracts/strategy/examples/wfa-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"))
    context = dict(loaded.source_context)
    context.pop("allocation_search")
    config = primary_config(context["normalized_strategy_run"])
    config["platform"]["workflow_id"] = "rolling_validation"
    window = {"history_start": "2024-01-02", "start": "2024-01-03", "end": "2024-01-04"}
    primary = build_engine_request(config, request_id="wfa-fixed", run_scope="validation_test_window", window=window, resolved_parameters={})
    monkeypatch.setattr(basis, "bind_request_source", lambda *_: False)
    _validate_wfa_cash_primary_source(context, context["tradable_benchmark"], primary, tmp_path / "manifest.json")
