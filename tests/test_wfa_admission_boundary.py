from pathlib import Path
import json
import shutil

import pytest


def test_perpetual_result_summary_schema_preserves_legacy_and_native_viability():
    from jsonschema import Draft202012Validator
    from backtester.PerpetualResult_backtester import VALIDATOR
    schema = VALIDATOR.schema['properties']['summary']
    terminal = {key: '0' for key in schema['properties']['terminal']['required']}
    terminal.update(mark=None, liquidation_required=False)
    legacy = {'terminal': terminal, 'actual_fills': 0, 'account_inputs': 0, 'execution_frames': 0, 'terminal_decisions': 0, 'delayed_open_decisions': 0, 'valuation_count': 0, 'journal_count': 0, 'performance': None, 'closed_trade_statistics_available': False}
    viability = {'schema_version': 'perpetual_wfa_viability.v1', 'active_executed_session_count': 0, 'exposed_session_count': 0, 'scored_session_count': 1, 'exposure_ratio': 0.0, 'nonzero_return_days': 0, 'activity_semantics': 'distinct_scored_sessions_with_executed_fills', 'exposure_semantics': 'session_close_position_or_executed_fill', 'returns_semantics': 'native_session_close_returns_excluding_first_anchor'}
    validator = Draft202012Validator(schema)
    assert validator.is_valid(legacy)
    marker = 'source_cut_before_later_open.v1'
    assert validator.is_valid({**legacy, 'valuation_boundary_contract': marker})
    assert validator.is_valid({**legacy, 'valuation_boundary_contract': marker, 'wfa_viability': viability})
    assert not validator.is_valid({**legacy, 'wfa_viability': viability})
    assert not validator.is_valid({**legacy, 'valuation_boundary_contract': 'other', 'wfa_viability': viability})
    assert not validator.is_valid({**legacy, 'valuation_boundary_contract': marker, 'wfa_viability': {**viability, 'unexpected': 1}})


@pytest.mark.parametrize('name,window,params,count', [
    ('wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json', {'history_start':'2026-06-01','start':'2026-06-01','end':'2026-06-18'}, {'short_ma':10,'long_ma':200}, 110),
    ('wfa-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-example.json', {'history_start':'2026-09-15','start':'2026-09-15','end':'2026-10-02'}, {'entry_drop_pct':1.0,'hold_bars':1}, 2),
])
def test_perpetual_v2_wfa_native_output_admission(name, window, params, count):
    from backtester.ExecutionCapabilityPreflight_backtester import ExecutionCapabilityPreflightError
    config = ConfigLoader().load_config(str(ROOT / 'backtester/contracts/strategy/examples' / name))
    strategy = config.backtester_config['strategy_run_config']
    request = build_engine_request(strategy, run_scope='validation_train_window', window=window, resolved_parameters=params)
    for mode in ('full', 'summary_only'):
        result = preflight_execution_capability(request, candidate_count=count, direct_artifacts_enabled=True, requested_materialization=mode)
        assert result.result_materialization == mode
    assert preflight_execution_capability(request, candidate_count=count, direct_artifacts_enabled=True).result_materialization == 'summary_only'
    test_request = build_engine_request(strategy, run_scope='validation_test_window', window=window, resolved_parameters=params)
    with pytest.raises(ExecutionCapabilityPreflightError):
        preflight_execution_capability(test_request, candidate_count=1, direct_artifacts_enabled=True, requested_materialization='summary_only')
    with pytest.raises(ExecutionCapabilityPreflightError):
        preflight_execution_capability(request, candidate_count=count, direct_artifacts_enabled=False, requested_materialization='summary_only')
    matrix = json.loads(json.dumps(strategy))
    matrix['platform']['workflow_id'] = 'parameter_matrix'
    matrix_request = build_engine_request(matrix, run_scope='matrix_batch', resolved_parameters=params)
    with pytest.raises(ExecutionCapabilityPreflightError):
        preflight_execution_capability(matrix_request, candidate_count=count, direct_artifacts_enabled=True, requested_materialization='summary_only')

from app.runtime import AppRuntimeService
from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
from validation_workflow.ConfigValidator_validation_workflow import ConfigValidator

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / "backtester/contracts/strategy/examples"
CONFIGS = sorted(EXAMPLES.glob("wfa-run-*.json"))
CONFIGS += [path for path in sorted((ROOT / "workspace/wfa").glob("*.json"))
            if path.name not in {item.name for item in CONFIGS}]


def test_allocation_search_validates_complete_vectors_and_preserves_base():
    from copy import deepcopy
    from backtester.StrategyRunConfig_backtester import prepare_wfa_allocation_search, materialize_wfa_allocation_candidate
    path = ROOT / "backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"
    base = json.loads(path.read_text(encoding="utf-8"))
    before = deepcopy(base)
    search = {"target": "allocation", "candidates": [
        {"id": "baseline", "weights": {"VTI": .3, "AVUV": .1, "VXUS": .2, "SGOL": .2, "DBMF": .2}},
        {"id": "equal", "weights": {"VTI": .2, "AVUV": .2, "VXUS": .2, "SGOL": .2, "DBMF": .2}},
    ]}
    template, checked = prepare_wfa_allocation_search(base, search)
    result = materialize_wfa_allocation_candidate(template, checked, "equal")
    assert result["allocation"]["weights"]["VTI"] == .2
    assert template["parameter_domains"]["allocation_profile"]["values"] == ["baseline", "equal"]
    assert base == before
    invalid = deepcopy(search)
    invalid["candidates"][1]["weights"]["VTI"] = float("nan")
    with pytest.raises(ValueError):
        prepare_wfa_allocation_search(base, invalid)


def test_allocation_search_allows_eighty_percent_with_unallocated_cash():
    from backtester.StrategyRunConfig_backtester import prepare_wfa_allocation_search, materialize_wfa_allocation_candidate
    base = json.loads((ROOT / "backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json").read_text(encoding="utf-8"))
    weights = {"VTI": .2, "AVUV": .1, "VXUS": .2, "SGOL": .1, "DBMF": .2}
    template, checked = prepare_wfa_allocation_search(base, {"target": "allocation", "candidates": [{"id": "keep_cash", "weights": weights}]})
    result = materialize_wfa_allocation_candidate(template, checked, "keep_cash")
    assert result["allocation"]["weights"] == weights
    assert result["allocation"]["cash_policy"] == "keep_unallocated_cash"
    base = json.loads((ROOT / "backtester/contracts/strategy/examples/strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json").read_text(encoding="utf-8"))
    base["risk"]["long_short"] = "long_only"
    with pytest.raises(ValueError, match="short policy"):
        prepare_wfa_allocation_search(base, {"target": "action", "action_index": 0, "candidates": [{"id": "negative", "weights": {"SPY": 1, "QQQ": -1}}]})


def test_pair_allocation_search_risk_and_identity_rejections():
    from copy import deepcopy
    from backtester.StrategyRunConfig_backtester import prepare_wfa_allocation_search, materialize_wfa_allocation_candidate
    base = json.loads((ROOT / "backtester/contracts/strategy/examples/strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json").read_text(encoding="utf-8"))
    search = {"target": "action", "action_index": 0, "candidates": [
        {"id": "full", "weights": {"SPY": 1, "QQQ": -1}},
        {"id": "half", "weights": {"SPY": .5, "QQQ": -.5}},
    ]}
    template, checked = prepare_wfa_allocation_search(base, search)
    assert materialize_wfa_allocation_candidate(template, checked, "half")["fill_model"]["actions"][0]["weights"] == {"SPY": .5, "QQQ": -.5}
    invalids = []
    for weights in ({"SPY": .5}, {"SPY": 1.5, "QQQ": -1.5}, {"SPY": .5, "QQQ": -.4}, {"SPY": True, "QQQ": -1}, {"SPY": 1, "QQQ": -1}):
        item = deepcopy(search)
        item["candidates"][1]["weights"] = weights
        invalids.append(item)
    for ident in ("full", "FULL", "bad id"):
        item = deepcopy(search)
        item["candidates"][1]["id"] = ident
        invalids.append(item)
    for bad in invalids:
        with pytest.raises(ValueError):
            prepare_wfa_allocation_search(base, bad)
    no_short = deepcopy(base)
    no_short["risk"]["allow_short"] = False
    with pytest.raises(ValueError):
        prepare_wfa_allocation_search(no_short, search)


def test_allocation_search_loader_validator_share_predata_admission(tmp_path):
    source = ROOT / "backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"
    destination = tmp_path / "workspace/runs/base.json"
    destination.parent.mkdir(parents=True)
    shutil.copy2(source, destination)
    wrapper = json.loads((ROOT / "backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json").read_text(encoding="utf-8"))
    wrapper["strategy_run_path"] = "workspace/runs/base.json"
    wrapper["allocation_search"] = {"target": "allocation", "candidates": [
        {"id": "baseline", "weights": {"VTI": .3, "AVUV": .1, "VXUS": .2, "SGOL": .2, "DBMF": .2}},
        {"id": "equal", "weights": {"VTI": .2, "AVUV": .2, "VXUS": .2, "SGOL": .2, "DBMF": .2}}]}
    from jsonschema import Draft202012Validator
    schema = json.loads((ROOT / "backtester/contracts/strategy/wfa-run.schema.json").read_text(encoding="utf-8"))
    assert not list(Draft202012Validator(schema).iter_errors(wrapper))
    file = tmp_path / "workspace/wfa/wfa.json"
    file.parent.mkdir(parents=True)
    file.write_text(json.dumps(wrapper))
    assert ConfigValidator(repo_root=tmp_path).validate_config(str(file))
    packet = ConfigLoader(repo_root=tmp_path).load_config(str(file))
    assert packet is not None
    assert packet.source_context["allocation_search"]["candidates"][1]["id"] == "equal"
    assert packet.backtester_config["strategy_run_config"]["parameter_domains"]["allocation_profile"]["values"] == ["baseline", "equal"]
    wrapper["allocation_search"]["candidates"][1]["weights"]["VTI"] = .8
    file.write_text(json.dumps(wrapper))
    assert not ConfigValidator(repo_root=tmp_path).validate_config(str(file))
    assert ConfigLoader(repo_root=tmp_path).load_config(str(file)) is None


@pytest.mark.parametrize("path", CONFIGS, ids=lambda path: path.stem)
def test_app_wfa_admission_reaches_engine_without_inventing_window(tmp_path, monkeypatch, path):
    """Exercise the app entrypoint, not just the already-correct WFA runner."""
    # The App runtime seeds its catalog from every bundled public example.
    examples = Path("backtester/contracts/strategy/examples")
    shutil.copytree(ROOT / examples, tmp_path / examples, dirs_exist_ok=True)
    raw = json.loads(path.read_text(encoding="utf-8"))
    strategy_relative = raw["strategy_run_path"]
    strategy_source = EXAMPLES / Path(strategy_relative).name
    if not strategy_source.exists():
        strategy_source = ROOT / strategy_relative
    strategy_target = tmp_path / strategy_relative
    strategy_target.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(strategy_source, strategy_target)
    local_path = tmp_path / "workspace/wfa" / path.name
    local_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(path, local_path)
    path = local_path
    packet = ConfigLoader(repo_root=tmp_path).load_config(str(path))
    assert packet is not None
    strategy = packet.backtester_config["strategy_run_config"]
    # A real window execution must still reject missing window bounds.
    with pytest.raises(ValueError, match="require workflow.window"):
        build_engine_request(strategy, run_scope="validation_train_window")
    request = build_engine_request(strategy, run_scope="single")
    workflow = strategy["platform"]["workflow_id"]
    assert request["workflow"]["workflow_id"] == workflow
    assert request["workflow"]["window"] is None
    from backtester.ExecutionCapabilityPreflight_backtester import validate_validation_input_capability
    assert validate_validation_input_capability(request) is None

    reached = []

    from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine

    class NoNetworkEngine:
        admission_request = staticmethod(WalkForwardEngine.admission_request)
        def __init__(self, config_data, **kwargs):
            reached.append(config_data)

        def run(self):
            return None  # Stop after admission; no network or strategy execution.

    runtime = AppRuntimeService(tmp_path)
    monkeypatch.setattr(runtime, "_wfa_dependencies", lambda: (
        ConfigLoader, object, NoNetworkEngine,
    ))
    result = runtime.run_wfa_config(str(path), lambda *_: None)
    assert len(reached) == 1
    assert result["status"] == "failed"  # Deliberate test stop, not admission failure.
    assert result["failure"]["stage"] == "validation_workflow"


def test_wfa_engine_preserves_failure_reason(monkeypatch):
    from types import SimpleNamespace
    from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine

    engine = WalkForwardEngine(SimpleNamespace(wfa_config={}))

    def fail():
        raise ValueError("source table is missing: example")

    monkeypatch.setattr(engine, "_run_canonical_workflow", fail)
    assert engine.run() is None
    assert engine.failure_message == "Validation workflow failed: source table is missing: example"


def test_validation_input_is_not_execution_and_preserves_fold_guards():
    from copy import deepcopy
    from backtester.ExecutionCapabilityPreflight_backtester import validate_validation_input_capability, ExecutionCapabilityPreflightError
    from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine
    names = ["wfa-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-example.json", "wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json", "wfa-run-btcusdt-binance-monthly-nth-weekday-same-session-example.json", "wfa-run-qqq-yfinance-daily-sma-cross-example.json"]
    for name in names:
        config = ConfigLoader().load_config(str(ROOT / "backtester/contracts/strategy/examples" / name))
        strategy = config.backtester_config["strategy_run_config"]
        request = build_engine_request(strategy, run_scope="single")
        assert request["workflow"]["window"] is None
        assert validate_validation_input_capability(request) is None
        with pytest.raises(ExecutionCapabilityPreflightError):
            preflight_execution_capability(request)
        bad = deepcopy(request)
        bad["strategy"]["strategy_profile_id"] = "missing_profile"
        with pytest.raises(ExecutionCapabilityPreflightError):
            validate_validation_input_capability(bad)
        with pytest.raises(ValueError):
            build_engine_request(strategy, run_scope="validation_train_window", window={"history_start": "2021-01-01", "start": "2022-01-01", "end": "2021-01-01"})
    # The owner admits the input; native evidence remains required at selection.
    for name in names[:2]:
        config = ConfigLoader().load_config(str(ROOT / "backtester/contracts/strategy/examples" / name))
        assert WalkForwardEngine.admission_request(config.backtester_config["strategy_run_config"], config.wfa_config)

@pytest.mark.parametrize('field,value', [('max_drawdown_floor',-.2),('min_profit_factor',1.2),('min_win_rate',.5),('min_trade_count',3)])
def test_wfa_contract_rejects_unsupported_before_load(field, value, monkeypatch):
    raw = json.loads((ROOT / 'backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json').read_text(encoding='utf-8'))
    raw['acceptance'][field] = value
    monkeypatch.setattr(ConfigLoader, '_load_wfa_strategy_run', lambda *_: pytest.fail('strategy read before admission'))
    with pytest.raises(ValueError, match=field):
        ConfigLoader()._freeze(raw, Path('unused.json'), json.dumps(raw).encode())

@pytest.mark.parametrize('objectives', [['sortino'], ['sharp'], [''], []])
def test_wfa_contract_rejects_unknown_before_load(objectives, monkeypatch):
    raw = json.loads((ROOT / 'backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json').read_text(encoding='utf-8'))
    raw['optimizer']['objectives'] = objectives
    monkeypatch.setattr(ConfigLoader, '_load_wfa_strategy_run', lambda *_: pytest.fail('strategy read before admission'))
    with pytest.raises(ValueError, match='objective'):
        ConfigLoader()._freeze(raw, Path('unused.json'), json.dumps(raw).encode())


def test_wfa_contract_direct_engine_rejects_before_build(monkeypatch):
    from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine
    monkeypatch.setattr('validation_workflow.WalkForwardEngine_validation_workflow.build_engine_request', lambda *a, **k: pytest.fail('built request before admission'))
    with pytest.raises(ValueError, match='sharp'):
        WalkForwardEngine.admission_request({}, {'optimizer': {'objectives':['sharp']}})


def test_wfa_contract_saved_configs_admit_without_market_data():
    from validation_workflow.UnifiedWFAConfig_validation_workflow import validate_unified_wfa_config
    paths = sorted((ROOT / 'workspace/wfa').glob('wfa-run-*.json')) or sorted(EXAMPLES.glob('wfa-run-*.json'))
    assert paths
    for path in paths:
        loaded = ConfigLoader().load_required(str(path))
        objectives = validate_unified_wfa_config(loaded.wfa_config)
        from validation_workflow.UnifiedWFAConfig_validation_workflow import objective_identity
        assert all(objective_identity(value)[0] == value for value in objectives)


def test_wfa_contract_validator_and_runner_reject_before_data(tmp_path):
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner
    raw = json.loads((ROOT / 'backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json').read_text(encoding='utf-8'))
    raw['acceptance']['min_trade_count'] = 3
    path = tmp_path / "wfa.json"
    path.write_text(json.dumps(raw), encoding="utf-8")
    errors = ConfigValidator().get_validation_errors(str(path))
    assert any('min_trade_count' in item and 'support' in item for item in errors)
    with pytest.raises(ValueError, match='min_trade_count'):
        UnifiedPortfolioWFARunner(market_data_bundle=None, strategy_config={}, wfa_config=raw)


def test_wfa_contract_other_evaluator_keeps_supported_gate():
    from validation_workflow.WFAAcceptanceEvaluator_validation_workflow import WFAAcceptanceEvaluator
    evaluator = WFAAcceptanceEvaluator({'min_trade_count': 3, 'min_oos_sharpe':None, 'min_oos_calmar':None, 'min_oos_is_ratio':None})
    assert 'trade_count_below_threshold' in evaluator.evaluate({'trade_count': 2}).reasons
    assert 'trade_count_below_threshold' not in evaluator.evaluate({'trade_count': 3}).reasons
