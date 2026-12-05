import json
from pathlib import Path

import pytest

from backtester.InitialHoldBenchmark_backtester import author_missing_benchmark_source
from dataloader.cash_execution_evidence import _atoms_from_float_v3


@pytest.mark.parametrize("prefix", ["strategy-run-us-etf", "strategy-run-us-sector-etf"])
def test_benchmark_source_is_derived_from_same_provider_declaration(prefix):
    path = next(Path("backtester/contracts/strategy/examples").glob(f"{prefix}*.json"))
    config = json.loads(path.read_bytes())
    declaration = config["data"]["tradable_benchmark"]
    request = {"data_requirements": {"provider_config": {"provider": "yfinance"}}}
    identities = []
    source = author_missing_benchmark_source(
        config, declaration, request, lambda *identity: identities.append(identity)
    )
    assert identities == [("yfinance", "SPY", "USD")]
    assert source["universe"]["symbols"] == ["SPY"]
    assert source["simulation"]["account"] == config["simulation"]["account"]
    assert source["data"]["bar_time"] == config["data"]["bar_time"]
    assert "tradable_benchmark" not in source["data"]
    assert source["simulation"]["instrument_terms"][0]["symbol"] == "SPY"
    assert config["data"]["tradable_benchmark"] == declaration

    request["data_requirements"]["provider_config"]["provider"] = "coinbase"
    with pytest.raises(ValueError, match="same-provider"):
        author_missing_benchmark_source(config, declaration, request, lambda *_: pytest.fail("provider contacted"))


def test_split_adjusted_provider_quote_cannot_relax_native_tick_proof():
    restored_open = 40.529998779296875
    adjusted_open = 5.066249847412109
    assert restored_open == adjusted_open * 8
    assert _atoms_from_float_v3(restored_open, scale=3, increment=1, field="open")["atoms"] == "40530"
    with pytest.raises(ValueError, match="outside half binary32 ULP"):
        _atoms_from_float_v3(adjusted_open, scale=3, increment=1, field="open")


@pytest.mark.parametrize("version", ["v2", "v3"])
def test_wfa_child_requires_a_fresh_benchmark_stock_binding(version):
    path = next(Path("backtester/contracts/strategy/examples").glob("strategy-run-us-etf*.json"))
    config = json.loads(path.read_bytes())
    capability = config["simulation"]["cash_quantity_capability"]
    old = capability["stock_price_basis_policy"]
    old.pop("basis_asof_policy")
    old.update(schema_version=f"stock_price_basis_policy.{version}", basis_asof="2025-01-03",
               source_cache_units=[{"symbol": "NOT_THE_BENCHMARK"}], basis_tail={"path": "previous"})
    if version == "v3":
        old.update(execution_transform="restore_historical_share_units",
                   source_unit_policy="split_adjusted_prices_dividends_volume_to_asof.v1",
                   derived_price_normalization="simulation_price_grid_half_up.v1")
    source = author_missing_benchmark_source(
        config, config["data"]["tradable_benchmark"],
        {"data_requirements": {"provider_config": {"provider": "yfinance"}},
         "workflow": {"window": {"end": config["data"]["end_date"]}}}, lambda *_: None,
    )
    new_policy = source["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"]
    assert new_policy["schema_version"] == ("stock_price_basis_authoring.v2" if version == "v3"
                                           else "stock_price_basis_authoring.v1")
    assert new_policy["execution_transform"] == old["execution_transform"]
    assert new_policy["basis_asof_policy"] == "retrieval_time"
    assert source["data"]["end_date"] > config["data"]["end_date"]
    assert not {"source_cache_units", "basis_tail", "basis_asof"} & new_policy.keys()
    assert capability["stock_price_basis_policy"] is old
