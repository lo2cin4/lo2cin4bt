from copy import deepcopy
import pytest
from backtester.ops import support_checker as checker


def test_asof_open_target_requires_every_materialized_reference_operand():
    action = {'signal':'entry','offset_bars':0,'price':'open','action':'set_target_weights','weights':{'SPY':1}}
    config = {'signals':{'entry':{'field':'reference_value','op':'gt','right_field':'reference_threshold'}},
        'computed_fields':[{'name':n,'evaluation_domain':{'kind':'reference_stream','feature_id':'vix'}} for n in ('reference_value','reference_threshold')],
        'data':{'external_features':[{'feature_id':'vix','alignment':{'policy_version':'asof_available.v1','session_relation':'latest_available_at_destination_cutoff','carry_policy':'bounded_by_max_age','order_cutoff':{'comparison':'available_time <= order_cutoff < destination_session_open'}}}]}}
    assert checker.timeline_action_has_deferred_asof_reference_dependency(action,config)
    for mutate in ('right_field','domain','cutoff','action','price'):
        bad=deepcopy(config); a=deepcopy(action)
        if mutate=='right_field': bad['signals']['entry']['right_field']='close'
        elif mutate=='domain': bad['computed_fields'][1].pop('evaluation_domain')
        elif mutate=='cutoff': bad['data']['external_features'][0]['alignment']['order_cutoff']['comparison']='invalid'
        elif mutate=='action': a['action']='enter'
        else: a['price']='close'
        assert not checker.timeline_action_has_deferred_asof_reference_dependency(a,bad), mutate


def test_strict_proof_does_not_ignore_execution_rhs():
    action={'signal':'entry','offset_bars':0,'price':'open','action':'set_target_weights'}
    feature={'feature_id':'vix','alignment':{'carry_policy':'forbidden','order_cutoff':{'comparison':'available_time <= order_cutoff < destination_session_open'}}}
    config={'signals':{'entry':{'field':'vix','op':'gt','right_field':'close'}},'data':{'external_features':[feature]}}
    assert not checker.timeline_action_has_sealed_pre_session_proof(action,config)



def test_asof_legacy_matrix_accepts_explicit_evaluation_window():
    import json
    from pathlib import Path
    from backtester.EngineRequest_backtester import build_engine_request
    config=json.loads(Path("backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json").read_text(encoding="utf8"))
    feature=json.loads(Path("backtester/contracts/strategy/examples/strategy-run-kospi-sndk-yfinance-daily-same-session-example.json").read_text(encoding="utf8"))["data"]["external_features"][0]
    feature["alignment"].update(policy_version="asof_available.v1",session_relation="latest_available_at_destination_cutoff",carry_policy="bounded_by_max_age")
    config["data"]["external_features"]=[feature]
    config["data"]["evaluation_policy"]={"contract_version":"evaluation-policy.v1","start_mode":"cold_start"}
    config["data"]["evaluation_window"]={"history_start":"2020-01-02","score_start":"2020-01-02","score_end":"2020-12-30"}
    config["data"]["start_date"]="2020-01-02";config["data"]["end_date"]="2021-01-04"
    config.pop("simulation",None)
    config["data"].pop("tradable_benchmark",None)
    request=build_engine_request(config)
    assert request["workflow"]["window"]=={"history_start":"2020-01-02","start":"2020-01-02","end":"2020-12-30"}


def test_preopen_signal_capability_rejects_wrong_weights_and_batch():
    import json
    from pathlib import Path
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import _validate_actions, ExecutionCapabilityPreflightError
    config = json.loads(Path("workspace/runs/strategy-run-spy-vix-7sigma-mean-exit.json").read_text(encoding="utf8"))
    request = build_engine_request(config)
    decision = request["strategy"]["decision_plan"]
    profile = {"allowed_actions": ["set_target_weights"]}
    _validate_actions(decision, profile, "selection_timing_portfolio", request)
    bad = deepcopy(request)
    bad["simulation"]["fill_model"]["actions"][0]["weights"] = {"SPY": 0.5}
    with pytest.raises(ExecutionCapabilityPreflightError):
        _validate_actions(decision, profile, "selection_timing_portfolio", bad)
    bad = deepcopy(request)
    bad["workflow"]["workflow_id"] = "parameter_matrix"
    with pytest.raises(ExecutionCapabilityPreflightError):
        _validate_actions(decision, profile, "selection_timing_portfolio", bad)
