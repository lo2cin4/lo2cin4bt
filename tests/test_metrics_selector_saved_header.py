import json
import pytest
from types import SimpleNamespace
from unittest.mock import Mock, patch
from contextlib import nullcontext

from app.api.service import AppAPIService


def test_normalized_portfolio_navigation_uses_verified_candidate_binding():
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(result_packages=SimpleNamespace(read_scope=nullcontext))
    service._artifact_manifest_if_published = Mock(return_value={"run_id": "run-1", "artifacts": []})
    rows = [{"backtest_id": "c1", "result_type": "portfolio", "semantic_combo": {"period": 50}}]
    service.payloads = SimpleNamespace(
        _load_portfolio_matrix_summary=Mock(return_value=(None, {"rows": rows})),
        _verified_matrix_metadata=Mock(return_value={"rows": rows}),
        _portfolio_strategy_summary=Mock(return_value={"asset_label": "ASSET"}),
        _source_strategy_config=Mock(return_value={"platform": {"display_label": "Strategy"}}),
    )
    result = service._metrics_navigation_catalog("run-1")
    assert result["candidates"] == [{"backtest_id": "c1", "parameters": {"period": 50}}]
    assert result["strategy_summary"]["display_label"] == "Strategy"
    service.payloads._verified_matrix_metadata.assert_called_once_with("run-1", {"rows": rows})
    header = service._metrics_navigation_header("run-1")
    assert header["run_id"] == "run-1" and header["candidates"] == result["candidates"]
    service.payloads._verified_matrix_metadata.side_effect = ValueError("invalid candidate binding")
    with pytest.raises(ValueError, match="invalid candidate binding"):
        service._metrics_navigation_catalog("run-1")
    with pytest.raises(ValueError, match="invalid candidate binding"):
        service._metrics_navigation_header("run-1")


def test_cash_selector_reuses_verified_header_without_rebuilding_calendar(tmp_path):
    (tmp_path / "cash_ledger_validation.json").write_text("{}")
    (tmp_path / "backtest_result_index.json").write_text("{}")
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    summary = {"asset_label": "ASSET", "logic_steps": []}
    manifest = {"artifacts": []}
    service._current_metrics_header = Mock(return_value=(summary, manifest))
    service._decorate_run = Mock(return_value={"run_id": "run", "display_label": "saved name"})
    validation = {"schema_version": "cash_ledger_validation.v1", "status": "valid", "performance_claims": False, "candidate_id": "candidate"}
    index = {"backtests": [{"backtest_id": "candidate", "result_type": "cash_ledger_only", "performance_claims": False}]}
    with patch("app.api.service.AppPayloadService._load_json", side_effect=[validation,index]):
        result = service._cash_ledger_run_projection({"run_id":"run"})
    service._decorate_run.assert_called_once_with({"run_id":"run"}, strategy_summary=summary, manifest=manifest)
    assert result["display_label"] == "saved name"
    assert result["candidate_id"] == "candidate"


def test_cash_selector_uses_metadata_only_when_no_saved_header(tmp_path):
    (tmp_path / "cash_ledger_validation.json").write_text("{}")
    (tmp_path / "backtest_result_index.json").write_text("{}")
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    service._current_metrics_header = Mock(return_value=None)
    service._decorate_run = Mock(return_value={"run_id":"run"})
    validation = {"schema_version":"cash_ledger_validation.v1","status":"valid","performance_claims":False,"candidate_id":"candidate"}
    index = {"backtests":[{"backtest_id":"candidate","result_type":"cash_ledger_only","performance_claims":False}]}
    with patch("app.api.service.AppPayloadService._load_json",side_effect=[validation,index]):
        assert service._cash_ledger_run_projection({"run_id":"run"}) is not None
    service._decorate_run.assert_called_once_with({"run_id":"run"}, selector_only=True)


def test_metadata_only_selector_preserves_saved_identity_and_checks_snapshot(tmp_path):
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    service.payloads = SimpleNamespace(_strategy_summary=Mock(side_effect=AssertionError("unexpected normalization")), _portfolio_strategy_summary=Mock(side_effect=AssertionError("unexpected portfolio summary")))
    service._artifact_manifest_if_published = Mock(return_value={"artifacts": []})
    run = {"run_id":"20261103_90ad8ecd0649", "module":"autorunner", "config_filename":"qqq.json", "strategy_summary":{"display_label":"unverified stale"}}
    (tmp_path / "run_snapshot.json").write_text(json.dumps({"resolved_configs":{"dataloader_config":{},"backtester_config":{},"wfa_config":{}}}))
    (tmp_path / "strategy_run.json").write_text(json.dumps({"schema_version":"strategy_run","platform":{"name":"Saved strategy"}}))
    (tmp_path / "backtest_result_index.json").write_text("{}")
    # Normal full decoration and selector mode use the identical saved naming inputs.
    expected = service._decorate_run(run, strategy_summary={"display_label":"saved"}, manifest={"artifacts":[]})
    actual = service._decorate_run(run, selector_only=True)
    for field in ("identity", "display_label", "selector_label", "canonical_stem", "is_legacy_result"):
        assert actual[field] == expected[field]
    assert "strategy_summary" not in actual
    service.payloads._strategy_summary.assert_not_called()
    service.payloads._portfolio_strategy_summary.assert_not_called()
    (tmp_path / "strategy_run.json").write_text(json.dumps({"schema_version":"invalid"}))
    with pytest.raises(ValueError, match="canonical strategy_run schema"):
        service._decorate_run(run, selector_only=True)


def test_null_strategy_reference_does_not_become_name_none(tmp_path):
    from app.api.payloads import AppPayloadService
    from app.runtime.registry import AppRegistry
    registry = AppRegistry(tmp_path)
    registry.write_snapshot_file("run-1", "run_snapshot.json", {
        "resolved_configs": {"run_config": {"config_path": None}},
        "contract_refs": {"strategy_contract": {"path": None}},
    })
    payloads = AppPayloadService(tmp_path, registry)
    assert payloads._strategy_summary("run-1")["name"] == ""


def _navigation_service():
    run = "run-1"
    request = {"request_id": "c1", "request_hash": "h1", "strategy": {"strategy_id": "c1"},
               "workflow": {"resolved_parameters": {"window": 30}}}
    canonical = {"schema_version": "canonical_result_bundle.v1", "contract_id": "lo2cin4bt.canonical_result_bundle.v1", "run_id": run, "validation": {"status": "valid", "validated_candidates": 1}, "candidate_count": 1,
                 "candidates": [{"strategy_id": "c1", "request_id": "c1", "request_hash": "h1", "config": {"platform": {}}}]}
    content = {"canonical": json.dumps(canonical).encode(), "requests": json.dumps([request]).encode()}
    package = SimpleNamespace(read_scope=lambda: nullcontext(), load_committed=lambda _run: {"run_id": "run-1", "candidates": [{"candidate_id": "c1"}]},
                              read_verified_json_bytes=Mock(side_effect=lambda _run, path: ({}, content[str(path)])))
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(result_packages=package, resolve_run_paths=lambda _run: {"run_registry": "registry"},
                                       _read_json=lambda _path, _default: {"run_id": "run-1", "display_label": "Saved strategy"})
    service.payloads = SimpleNamespace(_apply_normalized_strategy_summary=Mock(return_value={"time_context": {"execution": {}, "decision": {}}}))
    service._artifact_manifest_if_published = Mock(return_value={"run_id": run, "artifacts": [
        {"artifact_type": "canonical_result_bundle_json", "path": "canonical"},
        {"artifact_type": "engine_request_collection.v2", "path": "requests"},
    ]})
    service._cash_scoped_metrics_overview = Mock(return_value={"run_id": run, "rows": [{"sharpe": 1}]})
    return service, package, content


def test_header_is_navigation_only_and_default_full_unchanged():
    service, package, _ = _navigation_service()
    with patch("backtester.EngineRequest_backtester.validate_engine_request") as validate:
        header = service.metrics_overview("run-1", projection="header")
    validate.assert_called_once()
    service._cash_scoped_metrics_overview.assert_not_called()
    assert header["projection"] == "header" and header["analytics_complete"] is False
    assert header["strategy_summary"]["display_label"] == "Saved strategy"
    assert header["display_label_source"] == "run_registry_alias"
    assert header["candidates"] == [{"backtest_id": "c1", "parameters": {"window": 30}}]
    assert header["annualization"] is None and "rows" not in header
    assert service.metrics_overview("run-1") == {"run_id": "run-1", "rows": [{"sharpe": 1}]}
    service._cash_scoped_metrics_overview.assert_called_once_with("run-1")
    assert package.read_verified_json_bytes.call_count == 2


def test_header_rejects_tamper_and_candidate_mismatch():
    service, package, content = _navigation_service()
    package.read_verified_json_bytes.side_effect = ValueError("committed bytes changed")
    with pytest.raises(ValueError, match="committed bytes changed"):
        service.metrics_overview("run-1", projection="header")
    service, package, content = _navigation_service()
    canonical = json.loads(content["canonical"])
    canonical["candidates"][0]["request_hash"] = "wrong"
    content["canonical"] = json.dumps(canonical).encode()
    with patch("backtester.EngineRequest_backtester.validate_engine_request"), pytest.raises(ValueError, match="identity differs"):
        service.metrics_overview("run-1", projection="header")


def test_header_missing_authority_and_invalid_projection_fail_closed():
    service, _, _ = _navigation_service()
    service._artifact_manifest_if_published.return_value = None
    with pytest.raises(FileNotFoundError):
        service.metrics_overview("missing", projection="header")
    with pytest.raises(ValueError, match="invalid metrics overview projection"):
        service.metrics_overview("run-1", projection="other")
    service._cash_scoped_metrics_overview.assert_not_called()


def test_header_rejects_actual_changed_committed_bytes(tmp_path):
    from app.runtime.registry import AppRegistry
    from app.runtime.result_package import ResultPackageError

    service, _, content = _navigation_service()
    registry = AppRegistry(tmp_path)
    snapshot = registry.build_run_paths("run-1")["snapshot_dir"]
    canonical = snapshot / "canonical_result_bundle.json"
    requests = snapshot / "resolved_engine_requests.json"
    canonical.write_bytes(content["canonical"])
    requests.write_bytes(content["requests"])
    registry.result_packages.publish(run_id="run-1", workflow="parameter_matrix",
        candidates=[{"candidate_id": "c1"}], artifacts=[
            {"path": canonical, "artifact_type": "canonical_result_bundle_json", "schema_version": "canonical_result_bundle.v1", "row_count": 1},
            {"path": requests, "artifact_type": "engine_request_collection.v2", "schema_version": "engine_request_collection.v2", "row_count": 1},
        ])
    service.registry = registry
    service._artifact_manifest_if_published = AppAPIService._artifact_manifest_if_published.__get__(service)
    with patch("backtester.EngineRequest_backtester.validate_engine_request"):
        assert service.metrics_overview("run-1", projection="header")["candidates"][0]["backtest_id"] == "c1"
        raw = requests.read_bytes()
        requests.write_bytes(raw.replace(b'"window": 30', b'"window": 31'))
        with pytest.raises(ResultPackageError):
            service.metrics_overview("run-1", projection="header")


def test_header_accepts_native_namespace_and_fixed_single_only():
    service, _, content = _navigation_service()
    canonical = json.loads(content["canonical"])
    canonical["run_id"] = "native-run"
    canonical["candidates"][0]["config"] = {"platform": {"workflow_id": "single_backtest"}, "parameter_domains": {}}
    content["canonical"] = json.dumps(canonical).encode()
    service._artifact_manifest_if_published.return_value["artifacts"].pop()
    header = service.metrics_overview("run-1", projection="header")
    assert header["run_id"] == "run-1" and header["native_run_id"] == "native-run"
    assert header["parameter_source"] == "fixed_config" and header["candidates"][0]["parameters"] == {}
    canonical["candidates"][0]["config"]["parameter_domains"] = {"window": [10, 20]}
    content["canonical"] = json.dumps(canonical).encode()
    with pytest.raises(FileNotFoundError, match="request collection"):
        service.metrics_overview("run-1", projection="header")


def test_header_rejects_foreign_package_and_candidate():
    service, package, _ = _navigation_service()
    service._artifact_manifest_if_published.return_value["run_id"] = "other-run"
    with pytest.raises(FileNotFoundError):
        service.metrics_overview("run-1", projection="header")
    service, package, _ = _navigation_service()
    package.load_committed = lambda _run: {"run_id": "run-1", "candidates": [{"candidate_id": "foreign"}]}
    with patch("backtester.EngineRequest_backtester.validate_engine_request"), pytest.raises(ValueError, match="identity differs"):
        service.metrics_overview("run-1", projection="header")


def test_perpetual_header_keeps_common_template_and_validates_owner():
    import copy
    service, package, content = _navigation_service()
    template = {"actions": [{"offset_bars": {"param_ref": "hold"}}]}
    reqs = [{"request_id": f"r{n}", "request_hash": f"h{n}",
             "strategy": {"strategy_id": f"c{n}", "decision_plan": {}},
             "simulation": {"fill_model": template}, "workflow": {"resolved_parameters": {"hold": value}}}
            for n, value in [(1, 1), (2, 20)]]
    report = {"status": "valid", "result_hash": "result", "checks": [{"check_id": "canonical_request_source_identity", "status": "passed"}]}
    canonical = {"schema_version": "canonical_result_bundle.v1", "contract_id": "lo2cin4bt.canonical_result_bundle.v1", "run_id": "native", "artifact_type": "perpetual_backtest_bundle", "candidate_count": 2, "validation": {"status": "valid", "validated_candidates": 2}, "result_hashes": ["result"], "candidates": [{"strategy_id": f"c{n}", "run_validation": {"status": "valid", "accounting_backend": "rust_perpetual_account", "result_validation": copy.deepcopy(report)}} for n in (1, 2)]}
    content.update(canonical=json.dumps(canonical).encode(), requests=json.dumps(reqs).encode())
    package.load_committed = lambda _run: {"run_id": "run-1", "candidates": [{"candidate_id": "c1"}, {"candidate_id": "c2"}]}
    service.payloads._apply_normalized_strategy_summary = lambda _, config: {"fill_model": config["fill_model"]}
    def rebuilt(request):
        return {"fill_model": {"actions": [{"offset_bars": request["workflow"]["resolved_parameters"]["hold"]}]}}
    with patch("backtester.EngineRequest_backtester.validate_engine_request"), patch("backtester.EngineRequest_backtester.strategy_run_from_engine_request", side_effect=rebuilt):
        result = service.metrics_overview("run-1", projection="header")
        assert result["strategy_summary"]["fill_model"] == template
        assert [row["parameters"]["hold"] for row in result["candidates"]] == [1, 20]
        canonical["candidates"][1]["run_validation"]["result_validation"]["checks"][0]["status"] = "failed"
        content["canonical"] = json.dumps(canonical).encode()
        with pytest.raises(ValueError, match="validation is invalid"):
            service.metrics_overview("run-1", projection="header")


def test_catalog_uses_committed_identities_without_full_validation():
    from backtester.EngineRequest_backtester import engine_request_hash
    service, package, content = _navigation_service()
    request = {"schema_version": "engine_request.v2", "contract_id": "lo2cin4bt.engine_request.v2",
               "request_id": "c1", "strategy": {"strategy_id": "c1"},
               "workflow": {"resolved_parameters": {"window": 30}}, "data_requirements": {}}
    request["request_hash"] = engine_request_hash(request)
    candidate = {"strategy_id": "c1", "request_id": "c1", "request_hash": request["request_hash"],
                 "source_bundle_id": "bundle", "source_content_hash": "source",
                 "config": {"platform": {"display_label": "Saved"}, "data": {}, "universe": {}, "parameter_domains": {}},
                 "run_validation": {"result_validation": {"status": "valid", "result_hash": "result"}}}
    canonical = {"schema_version": "canonical_result_bundle.v1", "contract_id": "lo2cin4bt.canonical_result_bundle.v1", "run_id": "run-1",
                 "artifact_type": "cash_spot_bundle", "candidate_count": 1, "validation": {"status": "valid", "validated_candidates": 1},
                 "result_hashes": ["result"], "candidates": [candidate]}
    content.update(canonical=json.dumps(canonical).encode(), requests=json.dumps([request]).encode())
    service.payloads._apply_normalized_strategy_summary = Mock(side_effect=AssertionError("planning forbidden"))
    with patch("backtester.EngineRequest_backtester.validate_engine_request", side_effect=AssertionError("full validation forbidden")):
        result = service._metrics_navigation_catalog("run-1")
        assert result["candidates"] == [{"backtest_id": "c1", "parameters": {"window": 30}}]
        assert result["strategy_summary"]["display_label"] == "Saved"
        changed = dict(request, request_id="foreign")
        content["requests"] = json.dumps([changed]).encode()
        with pytest.raises(ValueError, match="request identity"):
            service._metrics_navigation_catalog("run-1")
        content["requests"] = json.dumps([request, request]).encode()
        canonical["candidate_count"] = 2
        canonical["validation"]["validated_candidates"] = 2
        canonical["candidates"].append(dict(candidate))
        content["canonical"] = json.dumps(canonical).encode()
        with pytest.raises(ValueError, match="duplicate"):
            service._metrics_navigation_catalog("run-1")
    package.read_verified_json_bytes.side_effect = ValueError("changed committed bytes")
    with pytest.raises(ValueError, match="changed committed bytes"):
        service._metrics_navigation_catalog("run-1")


def test_catalog_rejects_actual_tampered_committed_request(tmp_path):
    from app.runtime.registry import AppRegistry
    from app.runtime.result_package import ResultPackageError
    from backtester.EngineRequest_backtester import engine_request_hash
    service, _, _ = _navigation_service()
    registry = AppRegistry(tmp_path)
    snapshot = registry.build_run_paths("run-1")["snapshot_dir"]
    request = {"schema_version": "engine_request.v2", "contract_id": "lo2cin4bt.engine_request.v2", "request_id": "c1", "strategy": {"strategy_id": "c1"}, "workflow": {"resolved_parameters": {"window": 30}}, "data_requirements": {}}
    request["request_hash"] = engine_request_hash(request)
    candidate = {"strategy_id": "c1", "request_id": "c1", "request_hash": request["request_hash"], "source_bundle_id": "bundle", "source_content_hash": "source", "config": {"platform": {}, "data": {}, "universe": {}}, "run_validation": {"result_validation": {"status": "valid", "result_hash": "result"}}}
    canonical = {"schema_version": "canonical_result_bundle.v1", "contract_id": "lo2cin4bt.canonical_result_bundle.v1", "run_id": "run-1", "artifact_type": "cash_spot_bundle", "candidate_count": 1, "validation": {"status": "valid", "validated_candidates": 1}, "result_hashes": ["result"], "candidates": [candidate]}
    ca, rq = snapshot / "canonical.json", snapshot / "requests.json"
    ca.write_text(json.dumps(canonical), encoding="utf-8")
    rq.write_text(json.dumps([request]), encoding="utf-8")
    registry.result_packages.publish(run_id="run-1", workflow="parameter_matrix", candidates=[{"candidate_id": "c1"}], artifacts=[
        {"path": ca, "artifact_type": "canonical_result_bundle_json", "schema_version": "canonical_result_bundle.v1", "row_count": 1},
        {"path": rq, "artifact_type": "engine_request_collection.v2", "schema_version": "engine_request_collection.v2", "row_count": 1}])
    service.registry = registry
    service._artifact_manifest_if_published = AppAPIService._artifact_manifest_if_published.__get__(service)
    assert service._metrics_navigation_catalog("run-1")["candidates"][0]["backtest_id"] == "c1"
    rq.write_bytes(rq.read_bytes().replace(b'"window": 30', b'"window": 31'))
    with pytest.raises(ResultPackageError):
        service._metrics_navigation_catalog("run-1")
