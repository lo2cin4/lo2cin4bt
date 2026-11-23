"""The original calendar actions must be admitted as cash scheduled bar proxies."""
import json
from copy import deepcopy
from pathlib import Path

from backtester.EngineRequest_backtester import build_engine_request
from tests.test_cash_v3_ordinary_request_atoms import _cash_v3_config


def cash_calendar_config():
    root = Path(__file__).resolve().parents[1]
    config = json.loads((root / "backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json").read_text())
    config["platform"]["workflow_id"] = "single_backtest"
    config.get("combo_limits", {}).pop("execution_selection", None)
    config["signals"]["entry"]["ordinal"] = 1
    config["signals"]["entry"]["weekday"] = "monday"
    config["simulation"] = deepcopy(_cash_v3_config()["simulation"])
    capability = config["simulation"]["cash_quantity_capability"]
    capability["schema_version"] = "cash_quantity_execution.v4"
    capability["execution_timing"] = {"mode": "scheduled_bar_proxy"}
    capability["raw_price_source"].update(provider="coinbase", connector="coinbase_rust_v1", source_identity="coinbase:BTC-USD:raw")
    capability["settlement_currency_source"].update(provider="coinbase", connector="coinbase_rust_v1", instrument="BTC-USD", source_identity="coinbase:BTC-USD:USD")
    config["simulation"]["instrument_terms"][0].update(symbol="BTC-USD", instrument_id="BTC-USD")
    return config


def test_cash_calendar_keeps_original_same_session_actions():
    config = cash_calendar_config()
    request = build_engine_request(config)
    assert request["simulation"]["cash_quantity_capability"]["execution_timing"]["mode"] == "scheduled_bar_proxy"
    assert request["simulation"]["fill_model"]["actions"] == config["fill_model"]["actions"]
    assert request["data_requirements"]["symbols"] == ["BTC-USD"]


def test_cash_coinbase_preflight_identifies_new_cash_account():
    from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
    result = preflight_execution_capability(build_engine_request(cash_calendar_config()))
    assert result.account_model == "cash_spot"
    assert result.output_capability_id == "cash_spot_single_full"


def test_cash_calendar_v4_cross_caller_handoff(tmp_path):
    import pytest
    from autorunner.DataLoader_autorunner import DataLoaderAutorunner
    from dataloader.bundle_loader import _cash_execution_terms_from_spec
    from dataloader.provider_ingress import _ProviderIngressMixin
    request = build_engine_request(cash_calendar_config())
    sim = request["simulation"]
    inputs = {k: sim[k] for k in ("cash_quantity_capability", "instrument_terms")}
    forwarded = DataLoaderAutorunner._cash_v3_handoff_spec(request, **inputs)
    spec = {**forwarded, "symbols": ["BTC-USD"], "adjustment_policy": "raw"}
    cap, terms = _cash_execution_terms_from_spec(spec)
    assert cap == inputs["cash_quantity_capability"] and terms[0].symbol == "BTC-USD"
    source = {**spec, "bar_spec": {"unit": "day", "step": 1}, "stream_role": "execution",
        "connector_id": "coinbase_rust_v1", "window": {},
        "cash_evidence_ownership_capability": {"test_only": True},
        "cash_evidence_output_root": str(tmp_path), "session_windows": [{"test_only": True}],
        "calendar_rules_version": "test-calendar"}
    payload = _ProviderIngressMixin._native_provider_ingress_payload(source, provider="coinbase", output_root=tmp_path)
    assert payload["cash_execution_evidence"]["cash_quantity_capability"] == cap
    assert payload["cash_execution_evidence"]["instrument_terms"] == inputs["instrument_terms"]
    assert payload["product_ids"] == ["BTC-USD"]
    with pytest.raises(ValueError, match="must match EngineRequest simulation"):
        DataLoaderAutorunner._cash_v3_handoff_spec(request,
            cash_quantity_capability={**cap, "base_currency": "EUR"}, instrument_terms=inputs["instrument_terms"])
