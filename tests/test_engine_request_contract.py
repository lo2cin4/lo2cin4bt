from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]
from referencing import Registry, Resource


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_CONTRACT_ROOT = REPO_ROOT / "backtester" / "contracts" / "runtime"
PROFILE_SOURCES = {
    "selection_timing_portfolio": (
        "backtester/contracts/strategy/examples/"
        "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json"
    ),
    "allocation_portfolio": (
        "backtester/contracts/strategy/examples/"
        "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"
    ),
    "rotation_portfolio": (
        "backtester/contracts/strategy/examples/"
        "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json"
    ),
    "calendar_event_portfolio": (
        "backtester/contracts/strategy/examples/"
        "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
    ),
    "pair_spread_portfolio": (
        "backtester/contracts/strategy/examples/"
        "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json"
    ),
    "multi_leg_event_portfolio": (
        "backtester/contracts/strategy/examples/"
        "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json"
    ),
}


def _load(relative_path: str) -> dict:
    return json.loads((REPO_ROOT / relative_path).read_text(encoding="utf-8"))


def _engine_request_validator() -> Draft202012Validator:
    schema_path = RUNTIME_CONTRACT_ROOT / "engine-request-v2.schema.json"
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    bar_time_schema_path = RUNTIME_CONTRACT_ROOT / "bar-time-contract-v1.schema.json"
    bar_time_schema = json.loads(bar_time_schema_path.read_text(encoding="utf-8"))
    external_feature_schema_path = (
        RUNTIME_CONTRACT_ROOT / "external-feature-time-v1.schema.json"
    )
    external_feature_schema = json.loads(
        external_feature_schema_path.read_text(encoding="utf-8")
    )
    registry = (
        Registry()
        .with_resource(
            bar_time_schema["$id"],
            Resource.from_contents(bar_time_schema),
        )
        .with_resource(
            external_feature_schema["$id"],
            Resource.from_contents(external_feature_schema),
        )
    )
    return Draft202012Validator(schema, registry=registry)


def test_six_profiles_build_one_engine_request_contract() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    validator = _engine_request_validator()
    fixture_payload = json.loads(
        (
            RUNTIME_CONTRACT_ROOT
            / "examples"
            / "engine-request-profile-fixtures-v2.json"
        ).read_text(encoding="utf-8")
    )
    fixtures = {
        item["strategy"]["strategy_profile_id"]: item
        for item in fixture_payload["requests"]
    }

    assert fixture_payload["schema_version"] == "engine_request_profile_fixtures.v2"
    assert set(fixtures) == set(PROFILE_SOURCES)
    for profile_id, source_path in PROFILE_SOURCES.items():
        request = contract_mod.build_engine_request(_load(source_path))

        validator.validate(request)
        assert request == fixtures[profile_id]
        assert request["schema_version"] == "engine_request.v2"
        assert request["contract_id"] == "lo2cin4bt.engine_request.v2"
        assert request["strategy"]["strategy_mode_id"] == "multi_asset_portfolio"
        assert request["strategy"]["strategy_profile_id"] == profile_id
        assert request["strategy"]["strategy_id"] == (
            f"{request['strategy']['base_strategy_id']}:"
            f"{request['workflow']['workflow_id']}:fixed"
        )
        assert request["request_hash"] == contract_mod.engine_request_hash(request)
        assert "producer_family" not in json.dumps(request)
        assert "portfolio_config" not in json.dumps(request)


def test_candidate_identity_is_exactly_three_segments_and_fail_closed() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])

    assert (
        contract_mod.canonical_candidate_id("alpha", "single_backtest")
        == "alpha:single_backtest:fixed"
    )
    assert (
        contract_mod.canonical_parameter_suffix({"short_ma": 10, "long_ma": 200})
        == "long_ma_200_short_ma_10"
    )
    with pytest.raises(ValueError, match="base_strategy_id"):
        contract_mod.canonical_candidate_id("", "single_backtest")
    with pytest.raises(ValueError, match="workflow_id"):
        contract_mod.canonical_candidate_id("alpha", "unknown")
    with pytest.raises(ValueError, match="parameter_suffix"):
        contract_mod.canonical_candidate_id("alpha", "single_backtest", "")
    with pytest.raises(ValueError, match="must use"):
        contract_mod.validate_canonical_candidate_id("alpha")


def test_engine_request_rejects_candidate_identity_drift() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request = contract_mod.build_engine_request(
        _load(PROFILE_SOURCES["selection_timing_portfolio"])
    )
    request["strategy"]["strategy_id"] = "other:single_backtest:fixed"
    request["request_hash"] = contract_mod.engine_request_hash(request)

    with pytest.raises(ValueError, match="base_strategy_id"):
        contract_mod.validate_engine_request(request)


def test_engine_request_requires_explicit_base_strategy_id() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = _load(PROFILE_SOURCES["selection_timing_portfolio"])
    config.pop("metadata")

    with pytest.raises(ValueError, match="base_strategy_id"):
        contract_mod.build_engine_request(config)


def test_engine_request_uses_canonical_ops_and_typed_actions() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request = contract_mod.build_engine_request(
        _load(PROFILE_SOURCES["selection_timing_portfolio"])
    )

    operations = request["strategy"]["decision_plan"]["required_operations"]
    actions = request["strategy"]["decision_plan"]["required_actions"]
    assert "indicator.momentum" in operations
    assert set(actions).issubset({"enter", "exit", "flatten", "set_target_weights"})


def test_engine_request_rejects_injected_retired_factor_pipeline() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request = contract_mod.build_engine_request(
        _load(PROFILE_SOURCES["selection_timing_portfolio"])
    )
    request["strategy"]["decision_plan"]["factor_pipeline"] = {
        "schema_version": "factor_pipeline.v1",
        "construction": [{"name": "momentum", "op": "factor.price_momentum"}],
    }
    request["request_hash"] = contract_mod.engine_request_hash(request)

    schema_errors = list(_engine_request_validator().iter_errors(request))
    assert any(
        list(error.path) == ["strategy", "decision_plan", "factor_pipeline"]
        for error in schema_errors
    )

    with pytest.raises(
        ValueError,
        match=r"factor_pipeline is retired.*computed_fields\[\].*shared Rust",
    ):
        contract_mod.validate_engine_request(request)


def test_engine_request_materializes_explicit_account_venue_and_clock_defaults() -> (
    None
):
    config_mod = __import__(
        "backtester.StrategyRunConfig_backtester", fromlist=["dummy"]
    )
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])

    normalized = config_mod.normalize_strategy_run_config(
        _load(PROFILE_SOURCES["allocation_portfolio"])
    )
    request = contract_mod.build_engine_request(normalized)

    expected_account = {
        "base_currency": "USD",
        "balance_mode": "normalized_equity",
        "starting_balance": 1_000_000.0,
        "position_mode": "netting",
        "account_type": "cash",
        "leverage_limit": 1.0,
    }
    for key, value in expected_account.items():
        assert normalized["simulation"]["account"][key] == value
    assert normalized["simulation"]["venue"] == {
        "venue_id": "SIM",
        "oms_type": "netting",
        "book_type": "bar",
        "routing": "simulated",
        "settlement_days": 0,
    }
    assert normalized["simulation"]["clock"] == {
        "mode": "historical_event_time",
        "event_ordering": "event_time_then_sequence",
        "tie_breaker": "source_then_sequence",
    }
    for key, value in normalized["simulation"]["account"].items():
        assert request["simulation"]["account"][key] == value
    assert request["simulation"]["venue"] == normalized["simulation"]["venue"]
    assert request["simulation"]["clock"] == normalized["simulation"]["clock"]


def test_engine_request_uses_user_account_and_venue_values_instead_of_hardcoded_values() -> (
    None
):
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = _load(PROFILE_SOURCES["pair_spread_portfolio"])
    config["data"].pop("tradable_benchmark")
    config["simulation"] = {
        "account": {
            "base_currency": "HKD",
            "balance_mode": "cash",
            "starting_balance": 1_000_000.0,
            "position_mode": "hedging",
            "account_type": "margin",
            "leverage_limit": 2.5,
        },
        "venue": {
            "venue_id": "SIM-HK",
            "oms_type": "hedging",
            "book_type": "bar",
            "routing": "simulated",
            "settlement_days": 2,
        },
        "clock": {
            "mode": "historical_event_time",
            "event_ordering": "event_time_then_sequence",
            "tie_breaker": "source_then_sequence",
        },
    }

    request = contract_mod.build_engine_request(config)

    assert request["simulation"]["account"]["base_currency"] == "HKD"
    assert request["simulation"]["account"]["starting_balance"] == 1_000_000.0
    assert request["simulation"]["account"]["position_mode"] == "hedging"
    assert request["simulation"]["venue"]["venue_id"] == "SIM-HK"
    assert request["simulation"]["venue"]["settlement_days"] == 2


def test_strategy_config_rejects_account_and_venue_position_mode_mismatch() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = _load(PROFILE_SOURCES["allocation_portfolio"])
    config["data"].pop("tradable_benchmark")
    config["simulation"] = {
        "account": {"position_mode": "hedging"},
        "venue": {"oms_type": "netting"},
    }

    with pytest.raises(ValueError, match="position_mode must match venue.oms_type"):
        contract_mod.build_engine_request(config)


def test_engine_request_rejects_unknown_operation_without_exception_path() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = _load(PROFILE_SOURCES["selection_timing_portfolio"])
    config["computed_fields"][0]["op"] = "indicator.magic"

    with pytest.raises(ValueError, match="indicator.magic"):
        contract_mod.build_engine_request(config)


def test_engine_request_rejects_unknown_profile() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = _load(PROFILE_SOURCES["selection_timing_portfolio"])
    config["platform"]["strategy_profile_id"] = "ai_magic_strategy"

    with pytest.raises(ValueError, match="ai_magic_strategy"):
        contract_mod.build_engine_request(config)


def test_candidate_binding_does_not_mutate_public_strategy_config() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = _load(PROFILE_SOURCES["calendar_event_portfolio"])
    original = copy.deepcopy(config)

    request = contract_mod.build_engine_request(
        config,
        request_id="calendar-window-001",
        run_scope="validation_test_window",
        resolved_parameters={"month_week": 2, "weekday": "monday"},
        window={
            "history_start": "2023-12-01",
            "start": "2024-01-01",
            "end": "2024-03-31",
        },
    )

    assert config == original
    assert request["request_id"] == "calendar-window-001"
    assert request["workflow"]["run_scope"] == "validation_test_window"
    assert request["workflow"]["resolved_parameters"] == {
        "month_week": 2,
        "weekday": "monday",
    }
    assert "resolved_parameters" not in config


@pytest.mark.parametrize(
    "uncompiled_payload",
    [
        _load(PROFILE_SOURCES["selection_timing_portfolio"]),
        {
            "dataloader": {"source": "multi_asset"},
            "backtester": {
                "strategy_mode": "multi_asset_portfolio",
                "portfolio_config": {},
            },
        },
    ],
)
def test_unified_runtime_rejects_every_uncompiled_config_shape(
    uncompiled_payload: dict,
) -> None:
    runner_mod = __import__(
        "backtester.UnifiedBacktestRunner_backtester", fromlist=["dummy"]
    )

    with pytest.raises(ValueError, match="EngineRequest"):
        runner_mod.UnifiedBacktestRunnerBacktester().run(
            market_data_bundle=object(),
            engine_request=uncompiled_payload,
        )


def test_validation_window_adapter_is_one_resolved_internal_run() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    request = contract_mod.build_engine_request(
        _load(PROFILE_SOURCES["calendar_event_portfolio"]),
        request_id="calendar-train-001",
        run_scope="validation_train_window",
        resolved_parameters={"month_week": 2, "weekday": "monday"},
        window={
            "history_start": "2023-12-01",
            "start": "2024-01-01",
            "end": "2024-03-31",
        },
    )

    internal_run = contract_mod.strategy_run_from_engine_request(request)

    assert request["workflow"]["run_scope"] == "validation_train_window"
    assert internal_run["platform"]["workflow_id"] == "single_backtest"
    assert internal_run["parameter_domains"] == {}
    assert "execution_selection" not in internal_run["combo_limits"]
    assert request["workflow"]["resolved_parameters"] == {"month_week": 2, "weekday": "monday"}


def test_validation_window_requires_explicit_ordered_history_start() -> None:
    contract_mod = __import__("backtester.EngineRequest_backtester", fromlist=["dummy"])
    config = _load(PROFILE_SOURCES["calendar_event_portfolio"])

    with pytest.raises(ValueError, match="history_start"):
        contract_mod.build_engine_request(
            config,
            request_id="calendar-window-missing-history",
            run_scope="validation_test_window",
            window={"start": "2024-01-01", "end": "2024-03-31"},
        )

    with pytest.raises(ValueError, match="history_start.*start.*end"):
        contract_mod.build_engine_request(
            config,
            request_id="calendar-window-invalid-order",
            run_scope="validation_test_window",
            window={
                "history_start": "2024-02-01",
                "start": "2024-01-01",
                "end": "2024-03-31",
            },
        )


def test_matrix_validation_scope_reuses_only_canonical_registry_and_resets(monkeypatch):
    import backtester.EngineRequest_backtester as engine
    request = engine.build_engine_request(_load(PROFILE_SOURCES["selection_timing_portfolio"]))
    original = engine.build_registry
    calls = []
    def counted(*args, **kwargs):
        calls.append(1)
        return original(*args, **kwargs)
    monkeypatch.setattr(engine, "build_registry", counted)
    with engine.matrix_request_validation_scope():
        engine.validate_engine_request(request)
        engine.validate_engine_request(request)
        assert len(calls) == 1
        bad = copy.deepcopy(request)
        bad["strategy"]["decision_plan"]["required_operations"] = ["nonexistent.fake"]
        bad["request_hash"] = engine.engine_request_hash(bad)
        with pytest.raises(ValueError, match="Unknown EngineRequest operations"):
            engine.validate_engine_request(bad)
        with engine.matrix_request_validation_scope():
            engine.validate_engine_request(request)
            assert len(calls) == 2
        engine.validate_engine_request(request)
        assert len(calls) == 2
    engine.validate_engine_request(request)
    assert len(calls) == 3
    with engine.matrix_request_validation_scope():
        engine.validate_engine_request(request)
    assert len(calls) == 4
    attempts = []
    def flaky():
        attempts.append(1)
        if len(attempts) == 1:
            raise RuntimeError("registry unavailable")
        return original()
    monkeypatch.setattr(engine, "build_registry", flaky)
    with engine.matrix_request_validation_scope():
        with pytest.raises(RuntimeError, match="registry unavailable"):
            engine.validate_engine_request(request)
        engine.validate_engine_request(request)
    assert len(attempts) == 2
