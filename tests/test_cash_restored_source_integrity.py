import copy

import pytest

from app.api.cash_price_chart_contract import CashPriceChartContract


def test_restored_source_rejects_identity_and_bar_count_mismatches():
    expected = {"request_hash": "request", "source_content_hash": "seal", "symbol": "XLB",
                "window_start": "2020-01-01", "window_end": "2020-12-31", "original_bar_count": 2}
    source = {**expected, "bars": [{"source_row_count": 2}]}
    CashPriceChartContract._validate_restored_source(source, expected)
    for field in ("request_hash", "source_content_hash", "symbol", "window_start", "window_end"):
        bad = copy.deepcopy(source)
        bad[field] = "different"
        with pytest.raises(ValueError, match="identity differs"):
            CashPriceChartContract._validate_restored_source(bad, expected)
    bad = copy.deepcopy(source)
    bad["bars"][0]["source_row_count"] = 1
    with pytest.raises(ValueError, match="identity differs"):
        CashPriceChartContract._validate_restored_source(bad, expected)


def test_wfa_bound_source_context_is_checked_and_copied(monkeypatch, tmp_path):
    from types import SimpleNamespace
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    from backtester import StockPriceBasisConfig_backtester as basis
    import backtester.EngineRequest_backtester as request_mod
    calls=[]
    monkeypatch.setattr(request_mod, "validate_engine_request", lambda request: calls.append(("validate",copy.deepcopy(request))))
    monkeypatch.setattr(basis, "bind_request_source", lambda request, policy, path: calls.append(("binder",copy.deepcopy(policy),path)) or False)
    bundle=SimpleNamespace(bundle_id="bundle",content_hash="seal",manifest_path=tmp_path/"manifest.json",validate_against_engine_request=lambda request:calls.append(("bundle",copy.deepcopy(request))))
    policy={"schema_version":"stock_price_basis_policy.v3","receipt":"verified"}
    req={"simulation":{"cash_quantity_capability":{"stock_price_basis_policy":policy}},"data_requirements":{"symbols":["QQQ"]}}
    context={"engine_request":req,"bundle_id":"bundle","content_hash":"seal"}
    saved=UnifiedPortfolioWFARunner._validated_bound_source_context(bundle,context,req)
    context["engine_request"]["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"]["receipt"]="changed"
    assert saved["engine_request"]["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"]["receipt"]=="verified"
    assert {x[0] for x in calls}=={"validate","binder","bundle"}
    for key in ("bundle_id","content_hash"):
        bad=copy.deepcopy(saved)
        bad[key]="wrong"
        with pytest.raises(ValueError,match="source.*identity"):
            UnifiedPortfolioWFARunner._validated_bound_source_context(bundle,bad,req)
    bad=copy.deepcopy(saved)
    bad["engine_request"]["data_requirements"]["symbols"]=["SPY"]
    with pytest.raises(ValueError,match="source.*requirements"):
        UnifiedPortfolioWFARunner._validated_bound_source_context(bundle,bad,req)


def test_real_stock_binder_rejects_missing_receipt(tmp_path):
    from backtester.StockPriceBasisConfig_backtester import bind_request_source
    authoring={"schema_version":"stock_price_basis_authoring.v2","execution_transform":"restore_historical_share_units"}
    request={"simulation":{"cash_quantity_capability":{"stock_price_basis_policy":authoring}},"data_requirements":{"symbols":["QQQ"]}}
    with pytest.raises(ValueError,match="stock_source_binding_missing"):
        bind_request_source(request,None,tmp_path/"manifest.json")


def test_wfa_fold_binding_uses_each_built_request_without_mutating_source(monkeypatch, tmp_path):
    import pandas as pd
    from types import SimpleNamespace
    from pathlib import Path
    from backtester import StockPriceBasisConfig_backtester as basis
    from backtester.EngineRequest_backtester import canonical_candidate_id, canonical_parameter_suffix
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    path=Path(__file__).resolve().parents[1]/"backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json"
    strategy=ConfigLoader().load_config(str(path)).backtester_config["strategy_run_config"]
    runner=object.__new__(UnifiedPortfolioWFARunner)
    runner.strategy_config=strategy
    runner.workflow_id="walk_forward_analysis"
    runner.metric_config=copy.deepcopy(strategy.get("metricstracker") or {})
    dates=pd.to_datetime(["2024-01-02","2024-01-03","2024-01-04"],utc=True)
    runner.execution_timeline=pd.DataFrame({"session_label":["2024-01-02","2024-01-03","2024-01-04"]},index=dates)
    runner.market_data_bundle=SimpleNamespace(manifest_path=tmp_path/"manifest.json")
    policy={"schema_version":"stock_price_basis_policy.v3","receipt":"verified"}
    runner.bound_source_context={"engine_request":{"simulation":{"cash_quantity_capability":{"stock_price_basis_policy":policy}}}}
    calls=[]
    def binder(request,bound,manifest):
        calls.append((copy.deepcopy(request),copy.deepcopy(bound),manifest))
        bound["receipt"]="changed"
        return True
    monkeypatch.setattr(basis,"bind_request_source",binder)
    outputs=[]
    for short,scope in [(20,"validation_train_window"),(30,"validation_test_window")]:
        params={"short_ma":short,"long_ma":120}
        candidate={"config":strategy,"params":params,"candidate_id":canonical_candidate_id(strategy["metadata"]["strategy_id"],runner.workflow_id,canonical_parameter_suffix(params))}
        outputs.append(runner._candidate_engine_request(candidate,run_scope=scope,market_data={"close":pd.DataFrame({"QQQ":[1,2,3]},index=dates)},evaluation_start=dates[1],evaluation_end=dates[2]))
    assert [x[0]["workflow"]["run_scope"] for x in calls]==["validation_train_window","validation_test_window"]
    assert [x[0]["workflow"]["resolved_parameters"]["short_ma"] for x in calls]==[20,30]
    assert all(x[0]["workflow"]["window"]=={"history_start":"2024-01-02","start":"2024-01-03","end":"2024-01-04"} for x in calls)
    assert all(x[1]==policy for x in calls)
    assert runner.bound_source_context["engine_request"]["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"]==policy
    assert outputs[0]["request_hash"] != outputs[1]["request_hash"]


def test_real_stock_binder_rejects_changed_intent_and_source_bytes(tmp_path):
    from backtester.StockPriceBasisConfig_backtester import bind_request_source
    source=tmp_path/"source.bin"
    source.write_bytes(b"altered")
    authoring={"schema_version":"stock_price_basis_authoring.v1","provider_quote_basis":"provider_split_adjusted","decision_basis":"raw","execution_transform":"identity_if_no_splits"}
    request={"simulation":{"cash_quantity_capability":{"stock_price_basis_policy":authoring}},"data_requirements":{"symbols":["QQQ"]}}
    binding={"schema_version":"stock_price_basis_policy.v2",**{k:authoring[k] for k in ("provider_quote_basis","decision_basis","execution_transform")},"basis_asof":"2024-01-01","source_cache_units":[{"path":str(source),"sha256":"0"*64}],"basis_tail":{"path":str(source),"sha256":"0"*64}}
    wrong=copy.deepcopy(binding)
    wrong["decision_basis"]="other"
    with pytest.raises(ValueError,match="stock_source_binding_intent_differs"):
        bind_request_source(copy.deepcopy(request),wrong,tmp_path/"manifest.json")
    with pytest.raises(ValueError,match="stock_source_binding_file_hash_differs"):
        bind_request_source(copy.deepcopy(request),binding,tmp_path/"manifest.json")
