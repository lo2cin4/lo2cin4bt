from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    new_strategy_account_defaults,
)
import pytest


@pytest.mark.parametrize("declaration", ["cash_quantity_capability", "perpetual_execution_config"])
def test_c2_new_strategy_defaults_to_declared_real_account(declaration):
    raw = {"simulation": {declaration: {}}}
    result = new_strategy_account_defaults(raw)
    assert result["simulation"]["account"]["balance_mode"] == "cash"
    assert "account" not in raw["simulation"]


@pytest.mark.parametrize("raw", [
    {},
    {"simulation": {"account": {"balance_mode": "normalized_equity"}}},
    {"simulation": {"account": {"balance_mode": "cash"}}},
    {"simulation": {"cash_quantity_capability": {}, "perpetual_execution_config": {}}},
])
def test_c2_new_strategy_cannot_implicitly_create_normalized_equity(raw):
    with pytest.raises(StrategyRunConfigError, match="normalized_equity_new_run_retired"):
        new_strategy_account_defaults(raw)


def test_c2_editor_preflight_selects_new_account_guard_but_keeps_existing_reader(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from scripts import strategy_config

    modes = []

    def prepare(_path, *, content, new_account_only=False):
        assert content == b"{}"
        modes.append(new_account_only)
        return SimpleNamespace(engine_request={"request_hash": "fake", "workflow": {}}), None

    monkeypatch.setattr(strategy_config, "prepare_strategy_run", prepare)
    target = tmp_path / "new.json"
    strategy_config.check_content(target, b"{}")
    target.write_bytes(b"{}")
    strategy_config.check_content(target, b"{}")
    target.write_bytes(
        b'{"schema_version":"strategy_run","simulation":{"account":{"balance_mode":"normalized_equity"}}}'
    )
    strategy_config.check_content(target, b"{}")
    assert modes == [True, True, False]
