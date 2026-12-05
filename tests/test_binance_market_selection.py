"""Market selection must survive CONFIG -> native ingress, without cash fallback."""
import hashlib
import pytest
import json
import os
from pathlib import Path

from dataloader.provider_ingress import _ProviderIngressMixin
from runtime_contracts.provider_authority import MarketDataContractError
from backtester.EngineRequest_backtester import build_engine_request
from tests.test_cash_position_blocks import position_case


def request(market="usdt_perpetual"):
    return {
        "bar_spec": {"step": 1, "unit": "day"},
        "symbols": ["BTCUSDT", "ETHUSDT"],
        "window": {"start": "2025-01-02T00:00:00Z", "end_exclusive": "2025-01-05T00:00:00Z"},
        "canonical_source_id": "execution_daily", "connector_id": "binance_rust_v1",
        "stream_role": "execution", "request_id": "market-test",
        "provider_options": {"market_type": market},
    }


@pytest.mark.parametrize("market", ["spot", "usdt_perpetual"])
def test_native_payload_preserves_market(tmp_path, market):
    payload = _ProviderIngressMixin._native_provider_ingress_payload(
        request(market), provider="binance", output_root=tmp_path,
    )
    assert payload["market_type"] == market
    assert payload["symbols"] == ["BTCUSDT", "ETHUSDT"]


def test_omitted_market_retains_existing_spot_default(tmp_path):
    raw = request()
    raw.pop("provider_options")
    assert _ProviderIngressMixin._native_provider_ingress_payload(raw, provider="binance", output_root=tmp_path)["market_type"] == "spot"


def test_archived_contract_spec_pin_is_shared_by_request_and_native_ingress(monkeypatch, tmp_path):
    from dataloader.binance_contract_spec import BUILTIN_SPEC_PATH

    content = BUILTIN_SPEC_PATH.read_bytes()
    override = tmp_path / "override.json"
    override.write_bytes(content)
    digest = hashlib.sha256(content).hexdigest()
    monkeypatch.setenv("LO2CIN4BT_BINANCE_CONTRACT_SPEC_PATH", str(override))
    monkeypatch.setenv("LO2CIN4BT_BINANCE_CONTRACT_SPEC_SHA256", digest)
    monkeypatch.setattr("backtester.EngineRequest_backtester.validate_engine_request", lambda _request: None)
    folder = Path("backtester/contracts/strategy/examples")
    config = json.loads(next(folder.glob("strategy-run-btcusdt-binance-1m-sma-wide-*.json")).read_bytes())
    compiled = build_engine_request(config)
    assert compiled["data_requirements"]["provider_config"]["provider_options"]["archived_contract_spec_sha256"] == digest
    ingress = _ProviderIngressMixin._native_provider_ingress_payload(request(), provider="binance", output_root=tmp_path)
    assert ingress["archived_contract_spec_sha256"] == digest
    spot = _ProviderIngressMixin._native_provider_ingress_payload(request("spot"), provider="binance", output_root=tmp_path)
    assert "archived_contract_spec_sha256" not in spot


def test_market_option_is_not_silently_accepted_by_other_native_provider(tmp_path):
    with pytest.raises(MarketDataContractError, match="only for Binance"):
        _ProviderIngressMixin._native_provider_ingress_payload(request(), provider="coinbase", output_root=tmp_path)


def test_python_provider_cannot_silently_ignore_market_selection():
    from tests.test_dataloader_market_data_loader import _provider_spec
    spec = _provider_spec("yfinance", symbols=["SPY"])
    spec["provider_options"] = {"market_type": "usdt_perpetual"}
    with pytest.raises(MarketDataContractError, match="only for Binance"):
        _ProviderIngressMixin._python_provider_ingress_request(spec, provider="yfinance", connector_id="yfinance_python_v1")


@pytest.mark.parametrize("market", ["futures", "coin_perpetual", "", None, 1])
def test_invalid_market_never_defaults_to_spot(tmp_path, market):
    with pytest.raises(MarketDataContractError, match="market_type"):
        _ProviderIngressMixin._native_provider_ingress_payload(
            request(market), provider="binance", output_root=tmp_path,
        )


def test_cash_evidence_cannot_be_created_from_perpetual(tmp_path):
    raw = request()
    raw["cash_quantity_capability"] = {"schema_version": "cash_quantity_execution.v3"}
    with pytest.raises(MarketDataContractError, match="perpetual.*cash"):
        _ProviderIngressMixin._native_provider_ingress_payload(raw, provider="binance", output_root=tmp_path)


def test_strategy_execution_waits_for_perpetual_account_model():
    config, _ = position_case()
    config["data"]["provider"] = "binance"
    for stream in config["data"]["bar_time"]["streams"]:
        if stream.get("source", {}).get("provider_id"):
            stream["source"]["provider_id"] = "binance"
    config["data"]["provider_options"] = {"market_type": "usdt_perpetual"}
    with pytest.raises(ValueError, match="perpetual_account_not_supported"):
        build_engine_request(config)


@pytest.mark.parametrize("market", [None, "futures", "coin_perpetual", 1])
def test_direct_rust_rejects_bad_market_without_downloading(tmp_path, market):
    from runtime_transport.rust_core_bridge import run_binance_market_data_ingress_via_cli
    payload = _ProviderIngressMixin._native_provider_ingress_payload(request(), provider="binance", output_root=tmp_path)
    payload["market_type"] = market
    with pytest.raises(RuntimeError, match="market_type"):
        run_binance_market_data_ingress_via_cli(payload)
    assert not (tmp_path / "binance-native.parquet").exists()


@pytest.mark.parametrize("mutation", ["cash", "reference"])
def test_direct_rust_perpetual_rejects_unimplemented_evidence_routes(tmp_path, mutation):
    from runtime_transport.rust_core_bridge import run_binance_market_data_ingress_via_cli
    payload = _ProviderIngressMixin._native_provider_ingress_payload(request(), provider="binance", output_root=tmp_path)
    if mutation == "cash":
        payload["cash_execution_evidence"] = {}
    else:
        payload["stream_role"] = "reference"
    with pytest.raises(RuntimeError, match="perpetual ingress requires execution role without cash evidence"):
        run_binance_market_data_ingress_via_cli(payload)
    assert not (tmp_path / "binance-native.parquet").exists()


def test_direct_rust_perpetual_bundle_cannot_use_cash_runtime(tmp_path_factory):
    from dataclasses import replace
    from tests.test_cash_v3_evaluation_policy_integration import _sealed_cash_bundle
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
    config, case = position_case()
    compiled = build_engine_request(config, window={"history_start": "2024-01-02", "start": "2024-01-02", "end": "2024-01-11"})
    root = tmp_path_factory.mktemp("perp_gate")
    bundle = _sealed_cash_bundle(request=compiled, case=replace(case, request=compiled), tmp_path=root)
    manifest = bundle.read_manifest()
    manifest["execution_stream"]["market_type"] = "usdt_perpetual"
    with pytest.raises(RuntimeError, match="perpetual_account_not_supported"):
        _ENGINE_SERVICE_CLIENT.execute_engine_request(compiled, manifest, market_data_bundle_root=str(bundle.manifest_path.parent), artifact_output_dir=str(root / "rejected"), artifact_run_id="perpetual")
    assert not (root / "rejected").exists()


@pytest.mark.skipif(os.environ.get("LO2CIN4BT_LIVE_BINANCE") != "1", reason="explicit live provider acceptance")
def test_live_two_symbols_use_formal_loader_and_seal(tmp_path):
    import pyarrow.parquet as pq
    from dataloader.market_data_loader import MultiAssetMarketDataLoader
    repo = Path(__file__).resolve().parents[1]
    spec = json.loads((repo / "workspace/data/binance-usdt-perpetual-daily.json").read_text(encoding="utf-8"))
    evidence = Path(os.environ.get("LO2CIN4BT_PERPETUAL_EVIDENCE", str(tmp_path)))
    bundle = MultiAssetMarketDataLoader(repo_root=repo).load_bundle(spec, output_root=evidence / "sealed")
    manifest = bundle.read_manifest()
    assert manifest["execution_stream"]["market_type"] == "usdt_perpetual"
    assert manifest["execution_stream"]["symbols"] == ["BTCUSDT", "ETHUSDT"]
    path = bundle.manifest_path.parent / manifest["tables"]["execution_rows"]["path"]
    table = pq.read_table(path)
    assert table.num_rows == 6
    assert table.schema.metadata[b"market_type"] == b"usdt_perpetual"
    rows = table.to_pylist()
    btc = [row for row in rows if row["symbol"] == "BTCUSDT"]
    assert [row["open"] for row in btc] == [94580.9, 96967.6, 98145.7]
    assert [row["close"] for row in btc] == [96967.5, 98145.7, 98173.2]
    # Return a durable locator, without rewriting the sealed manifest.
    (evidence / "acceptance.json").write_text(json.dumps({"manifest": str(bundle.manifest_path), "bundle_id": manifest["bundle_id"], "rows": table.num_rows, "symbols": spec["symbols"], "market_type": "usdt_perpetual", "scope": "OHLCV ingress only; account, funding and mark integration pending"}, indent=2), encoding="utf-8")
