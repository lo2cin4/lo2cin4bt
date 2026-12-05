import copy
import json
from pathlib import Path
import pytest


def test_initial_hold_strips_strategy_and_allows_zero_weights():
    from backtester.InitialHoldBenchmark_backtester import derive_hold_config

    config = json.loads(
        Path(
            "backtester/contracts/strategy/examples/strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json"
        ).read_text(encoding="utf-8-sig")
    )
    original = copy.deepcopy(config)
    declaration = dict(
        kind="buy_and_hold",
        weights={"QQQ": 1},
        execution_policy="first_session_close.v1",
    )
    derived = derive_hold_config(config, declaration)
    assert config == original
    assert derived["computed_fields"] == [] and derived["signals"] == {}
    assert derived["platform"]["strategy_profile_id"] == "allocation_portfolio"
    assert derived["allocation"]["weights"] == {"QQQ": 1, "TLT": 0, "GLD": 0}
    assert len(derived["fill_model"]["actions"]) == 1
    assert derived["rebalance"]["trigger"] == {"op": "calendar.first_session"}
    for weights in ({"QQQ": -1}, {"QQQ": 0.5}, {"NO_ASSET": 1}):
        with pytest.raises(ValueError):
            derive_hold_config(config, dict(declaration, weights=weights))


def test_perpetual_initial_target_is_not_timer():
    from backtester.InitialHoldBenchmark_backtester import derive_hold_config
    from backtester.EngineRequest_backtester import build_engine_request

    config = json.loads(
        Path(
            "backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json"
        ).read_text(encoding="utf-8-sig")
    )
    result = derive_hold_config(
        config,
        dict(
            kind="buy_and_hold",
            weights={"BTCUSDT": 1},
            execution_policy="first_eligible_open.v1",
        ),
    )
    build_engine_request(result)
    assert (
        result["fill_model"]["position_policy"]["on_entry_signal_while_holding"]
        == "ignore_new_signal"
    )
    assert result["fill_model"]["actions"] == [
        dict(
            signal="rebalance",
            action="set_target_weights",
            offset_bars=0,
            price="open",
            weights={"BTCUSDT": 1},
        )
    ]
    assert "target_net_exposure" not in result["risk"]
    bad = copy.deepcopy(result)
    bad["fill_model"]["actions"][0]["weights"] = {"BTCUSDT": -1}
    with pytest.raises(ValueError):
        build_engine_request(bad)


def test_same_session_close_exit_instructions_are_removed():
    from backtester.InitialHoldBenchmark_backtester import (
        derive_hold_config,
        comparison_terms,
    )
    from backtester.EngineRequest_backtester import build_engine_request

    config = json.loads(
        Path(
            "backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
        ).read_text(encoding="utf-8-sig")
    )
    original = build_engine_request(config)
    derived = derive_hold_config(
        config,
        dict(
            kind="buy_and_hold",
            weights={"BTC-USD": 1},
            execution_policy="first_session_close.v1",
        ),
    )
    assert not set(
        (
            "same_session_exit",
            "entry_time",
            "exit_time",
            "entry_price",
            "exit_price",
            "session_scope",
        )
    ) & set(derived["fill_model"])
    request = build_engine_request(derived)
    assert comparison_terms(request) == comparison_terms(original)
    changed = copy.deepcopy(request)
    changed["simulation"]["fill_model"]["cost"]["slippage"] += 0.01
    assert comparison_terms(changed) != comparison_terms(request)


def test_initial_hold_native_capabilities_keep_account_models():
    from backtester.InitialHoldBenchmark_backtester import derive_hold_config
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import (
        preflight_execution_capability,
    )

    for run, weights, policy, account in [
        (
            "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json",
            {"BTCUSDT": 1},
            "first_eligible_open.v1",
            "usdt_perpetual",
        ),
        (
            "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
            {"SPY": 1},
            "first_session_close.v1",
            "stock_margin",
        ),
    ]:
        config = json.loads(
            (Path("backtester/contracts/strategy/examples") / run).read_text(
                encoding="utf-8-sig"
            )
        )
        result = derive_hold_config(
            config, dict(kind="buy_and_hold", weights=weights, execution_policy=policy)
        )
        request = build_engine_request(result)
        preflight = preflight_execution_capability(
            request, candidate_count=1, requested_materialization="full"
        )
        assert preflight.account_model == account


def test_perpetual_saved_envelope_resume_never_redispatches(tmp_path, monkeypatch):
    from backtester.PerpetualBenchmark_backtester import execute_benchmark_account

    calls = []
    owner = tmp_path / "baseline" / "owner"

    def execute(request, manifest, **kwargs):
        calls.append(request["strategy"]["strategy_id"])
        owner.mkdir()
        return {"candidate_id": "baseline", "request_hash": "hash"}

    class Client:
        execute_engine_request = staticmethod(execute)

    monkeypatch.setattr(
        "backtester.PerpetualResult_backtester.validated_response",
        lambda envelope, *args: (envelope, {"result_hash": "valid"}, owner),
    )
    request = {"strategy": {"strategy_id": "baseline"}, "simulation": {}}
    first = execute_benchmark_account(
        request, {}, tmp_path, tmp_path / "baseline", Client(), idle_allowance=1
    )
    second = execute_benchmark_account(
        request, {}, tmp_path, tmp_path / "baseline", Client(), idle_allowance=1
    )
    assert first[0] == second[0] and calls == ["baseline"]


def test_cash_hold_uses_previous_reference_and_close_execution():
    from backtester.InitialHoldBenchmark_backtester import derive_hold_config

    for name in (
        "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json",
        "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json",
    ):
        config = json.loads(
            (Path("backtester/contracts/strategy/examples") / name).read_text(
                encoding="utf-8-sig"
            )
        )
        symbol = config["universe"]["symbols"][0]
        derived = derive_hold_config(
            config,
            dict(
                kind="buy_and_hold",
                weights={symbol: 1},
                execution_policy="first_session_close.v1",
            ),
        )
        cap = derived["simulation"]["cash_quantity_capability"]
        assert cap["execution_timing"]["reference_policy"] == "previous_completed_close"
        assert (
            cap["execution_timing"]["rebalance_ordering"] == "sell_then_canonical_buy"
        )
        assert cap["raw_price_source"]["execution_price_field"] == "close"


def test_source_identity_is_not_economics_but_currency_and_scales_are():
    from backtester.InitialHoldBenchmark_backtester import comparison_terms
    from backtester.EngineRequest_backtester import build_engine_request

    config = json.loads(
        Path(
            "backtester/contracts/strategy/examples/strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json"
        ).read_text(encoding="utf-8-sig")
    )
    request = build_engine_request(config)
    alternate = copy.deepcopy(request)
    cap = alternate["simulation"]["cash_quantity_capability"]
    cap["raw_price_source"]["source_identity"] = "other-sealed-provider-identity"
    cap["settlement_currency_source"]["instrument"] = "SPY"
    cap["settlement_currency_source"]["source_identity"] = "other-USD-source"
    assert comparison_terms(request) == comparison_terms(alternate)
    cap["money_scale"] += 1
    assert comparison_terms(request) != comparison_terms(alternate)


def test_cold_cash_hold_uses_existing_one_session_delay():
    from backtester.InitialHoldBenchmark_backtester import derive_hold_config
    from backtester.EngineRequest_backtester import build_engine_request

    config = json.loads(
        Path(
            "backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
        ).read_text(encoding="utf-8-sig")
    )
    result = derive_hold_config(
        config,
        dict(
            kind="buy_and_hold",
            weights={"BTC-USD": 1},
            execution_policy="first_eligible_close.v1",
        ),
        initial_offset=1,
    )
    request = build_engine_request(result)
    assert request["simulation"]["fill_model"]["actions"] == [
        dict(
            signal="rebalance",
            action="set_target_weights",
            offset_bars=1,
            price="close",
        )
    ]
    assert request["strategy"]["decision_plan"]["computed_fields"] == []


def test_cash_nonfinancial_opening_anchor_normalization_preserves_strict_nav():
    from metricstracker.PerpetualBenchmarkReport_metricstracker import (
        _normalize_cash_opening_anchors,
    )

    accounts = [
        {
            "valuations": [
                dict(
                    observation_time_ns="15319",
                    session_label=label,
                    opening_equity_anchor=True,
                    equity_atoms="100",
                ),
                dict(
                    observation_time_ns="20000",
                    session_label="2018-06-19",
                    opening_equity_anchor=False,
                    equity_atoms=str(nav),
                ),
            ]
        }
        for label, nav in [("2018-06-19", 110), ("2018-06-18", 120)]
    ]
    references = [
        dict(
            kind="initial_cash_reference",
            financial_valuation=False,
            trade=False,
            session_label=a["valuations"][0]["session_label"],
            timestamp="1970-01-01T00:00:00.000015319Z",
        )
        for a in accounts
    ]
    original = copy.deepcopy(accounts)
    policy = _normalize_cash_opening_anchors(accounts, references, "2018-06-19")
    assert policy["policy"] == "nonfinancial_opening_cash_anchor_formal_session.v1"
    assert (
        accounts[0]["valuations"][0]["session_label"]
        == accounts[1]["valuations"][0]["session_label"]
        == "2018-06-19"
    )
    assert accounts[1]["valuations"][1] == original[1]["valuations"][1]
    wrong = copy.deepcopy(original)
    wrong[1]["valuations"][1]["observation_time_ns"] = "20001"
    with pytest.raises(ValueError):
        _normalize_cash_opening_anchors(wrong, references, "2018-06-19")
    bad = copy.deepcopy(references)
    bad[1]["financial_valuation"] = True
    with pytest.raises(ValueError):
        _normalize_cash_opening_anchors(copy.deepcopy(original), bad, "2018-06-19")

@pytest.mark.parametrize("policy_case", ["absent", "partial", "present", "invalid"])
def test_prepare_initial_source_policies_are_authoritative(monkeypatch, policy_case):
    from backtester import InitialHoldBenchmark_backtester as initial
    from backtester import EngineRequest_backtester as engine
    from backtester.ExecutionCapabilityPreflight_backtester import ExecutionCapabilityPreflightError

    root = Path("backtester/contracts/strategy/examples")
    def read(p):
        return json.loads(p.read_text(encoding="utf-8-sig"))
    primary_config = read(root / "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json")
    source_config = read(root / "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json")
    primary = engine.build_engine_request(primary_config)
    primary["workflow"]["window"] = dict(history_start="2018-06-19", start="2018-06-19", end="2026-07-31")
    source_request = engine.build_engine_request(source_config)
    source_cap = source_request["simulation"]["cash_quantity_capability"]
    symbol = source_config["universe"]["symbols"][0]
    sample = dict(stock_price_basis_policy=copy.deepcopy(source_cap["stock_price_basis_policy"]), corporate_actions=copy.deepcopy(source_cap["corporate_actions"]))
    primary["simulation"]["cash_quantity_capability"]["instrument_policies"] = {"VOO": sample}
    if policy_case == "absent":
        source_cap.pop("instrument_policies", None)
    else:
        source_cap["instrument_policies"] = ({s: sample for s in source_config["universe"]["symbols"]} if policy_case == "present" else {symbol: sample})
        if policy_case == "invalid":
            source_cap["instrument_policies"]["INVALID"] = sample
    source = dict(config=source_config, request=source_request)
    monkeypatch.setattr(initial, "resolve_source", lambda *args: source)
    monkeypatch.setattr(initial, "registry_config", lambda *args: primary_config)
    actual_build = engine.build_engine_request
    class ReachedBuild(Exception):
        pass
    def checked_build(config, **kwargs):
        cap = config["simulation"]["cash_quantity_capability"]
        try:
            actual_build(config, **kwargs)
        except ExecutionCapabilityPreflightError as exc:
            if policy_case != "invalid":
                raise
            assert exc.code == "unknown_instrument_policy"
            assert exc.details["field_path"] == "simulation.cash_quantity_capability.instrument_policies"
            raise ReachedBuild() from exc
        if policy_case == "invalid":
            pytest.fail("invalid source policy was accepted")
        if policy_case == "absent":
            assert "instrument_policies" not in cap
        else:
            assert cap["instrument_policies"] == source_cap["instrument_policies"]
        raise ReachedBuild()
    monkeypatch.setattr(engine, "build_engine_request", checked_build)
    declaration = dict(kind="buy_and_hold", weights={symbol: 1}, execution_policy="first_session_close.v1")
    with pytest.raises(ReachedBuild):
        initial.prepare_initial(None, "primary", "candidate", declaration, primary, {}, None, {}, None, [])


@pytest.mark.parametrize("case", ["matching", "different", "ordinary", "bad_context"])
def test_prepare_initial_wfa_acquisition_bounds(monkeypatch, case):
    from backtester import InitialHoldBenchmark_backtester as initial
    from backtester import EngineRequest_backtester as engine

    path = Path("backtester/contracts/strategy/examples/strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json")
    config = json.loads(path.read_text(encoding="utf-8-sig"))
    primary = engine.build_engine_request(config)
    window = {"history_start": "2020-10-12", "start": "2020-10-12", "end": "2023-08-31"}
    primary["workflow"]["window"] = window
    source_config = copy.deepcopy(config)
    source_config["data"].update(start_date="2020-10-12", end_date="2023-08-31" if case in ("matching", "bad_context") else "2024-01-01")
    source = {"run_id": "other" if case == "different" else "primary", "config": source_config, "request": primary}
    monkeypatch.setattr(initial, "resolve_source", lambda *args: source)
    monkeypatch.setattr(initial, "registry_config", lambda *args: config)
    context = {"normalized_strategy_run": {"data": {"start_date": "2015-01-01", "end_date": "2026-08-01"}}}
    if case == "ordinary":
        context = None
    if case == "bad_context":
        context["normalized_strategy_run"]["data"].pop("end_date")
    class ReachedBuild(Exception):
        pass
    def check_build(actual, **kwargs):
        expected = ("2015-01-01", "2026-08-01") if case == "matching" else ("2020-10-12", "2024-01-01")
        assert (actual["data"]["start_date"], actual["data"]["end_date"]) == expected
        assert actual["data"]["evaluation_window"] == {"history_start": window["history_start"], "score_start": window["start"], "score_end": window["end"]}
        raise ReachedBuild()
    monkeypatch.setattr(engine, "build_engine_request", check_build)
    declaration = {"kind": "buy_and_hold", "weights": {"QQQ": 1}, "execution_policy": "first_session_close.v1"}
    with pytest.raises(ValueError if case == "bad_context" else ReachedBuild):
        initial.prepare_initial(None, "primary", "candidate", declaration, primary, {}, None, {}, None, [], verified_wfa_context=context)


def test_benchmark_source_search_does_not_use_ui_latest_100(tmp_path):
    from app.runtime.registry import AppRegistry
    from backtester.InitialHoldBenchmark_backtester import resolve_source

    registry = AppRegistry(tmp_path)
    registry_path = registry.app_paths["run_registry"]
    for i in range(101):
        (registry_path / f"new{i}.json").write_text(json.dumps({
            "run_id": f"new{i}", "status": "completed", "created_at": f"2026-11-12T{i:03d}",
            "provider": "unrelated", "symbols": ["OTHER"],
        }))
    (registry_path / "old.json").write_text(json.dumps({
        "run_id": "old", "status": "completed", "created_at": "2026-11-01T00:00:00",
    }))
    assert [x["run_id"] for x in registry.list_benchmark_source_runs(provider="yfinance", symbols={"SPY"})] == ["old"]

    class MissingPackages:
        def load_committed(self, run_id):
            raise FileNotFoundError(run_id)

    registry.result_packages = MissingPackages()
    primary = {"data_requirements": {"provider_config": {"provider": "yfinance"}}}
    with pytest.raises(ValueError, match="no committed same-provider source for SPY"):
        resolve_source(registry, "current", primary, {"weights": {"SPY": 1}}, tmp_path / "manifest.json")


def test_perpetual_calendar_profile_binds_explicit_short_consent():
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.InitialHoldBenchmark_backtester import derive_hold_config

    example = Path("backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json")
    config = json.loads(example.read_text(encoding="utf-8"))
    symbol, = config["universe"]["symbols"]
    hold = derive_hold_config(config, dict(kind="buy_and_hold", weights={symbol: 1}, execution_policy="first_eligible_open.v1"))
    hold["allocation"]["weights"] = {symbol: -0.5}
    hold["fill_model"]["actions"][0]["weights"] = {symbol: -0.5}
    hold["risk"].update(allow_short=True, long_short="long_short")
    request = build_engine_request(hold)
    assert request["strategy"]["profile_contract"]["allow_short"] is True
    hold["risk"].update(allow_short=False, long_short="long_only")
    with pytest.raises(ValueError, match="allow_short"):
        build_engine_request(hold)

def test_cash_first_eligible_open_benchmark_keeps_economics_and_uses_no_signal():
    from backtester.InitialHoldBenchmark_backtester import derive_hold_config

    source = Path(
        "backtester/contracts/strategy/examples/strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json"
    )
    config = json.loads(source.read_text(encoding="utf-8-sig"))
    config["risk"]["requires_previous_source_session_proof"] = True
    decl = {"kind": "buy_and_hold", "weights": {"QQQ": 1}, "execution_policy": "first_eligible_open.v1"}
    derived = derive_hold_config(config, decl, initial_offset=1)
    assert derived["fill_model"]["actions"] == [
        {"signal": "rebalance", "action": "set_target_weights", "offset_bars": 1, "price": "open"}
    ]
    assert derived["simulation"]["cash_quantity_capability"]["raw_price_source"]["execution_price_field"] == "close"
    assert "requires_previous_source_session_proof" not in derived["risk"]
    assert derived["simulation"]["cash_quantity_capability"]["fee_model"] == config["simulation"]["cash_quantity_capability"]["fee_model"]
    assert derived["simulation"]["cash_quantity_capability"]["slippage_model"] == config["simulation"]["cash_quantity_capability"]["slippage_model"]
    assert derived["signals"] == {} and derived["computed_fields"] == []
    with pytest.raises(ValueError):
        derive_hold_config(config, dict(decl, weights={"QQQ": 1, "TLT": -0.5, "GLD": 0.5}))
