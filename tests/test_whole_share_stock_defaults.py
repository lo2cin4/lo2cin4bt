import copy
import json
from pathlib import Path

import pytest

from backtester.EngineRequest_backtester import build_engine_request, validate_engine_request
from backtester.InitialHoldBenchmark_backtester import derive_hold_config
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config

ROOT = Path(__file__).resolve().parents[1]
STOCK = ROOT / 'backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json'
CRYPTO = ROOT / 'backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json'


def load(path):
    return json.loads(path.read_text(encoding='utf8'))


def test_missing_stock_step_defaults_to_one_share():
    config = load(STOCK)
    del config['simulation']['cash_quantity_capability']['quantity_increment']
    normalized = normalize_strategy_run_config(config)
    assert normalized['simulation']['cash_quantity_capability']['quantity_increment'] == 1_000_000


@pytest.mark.parametrize('scale', [-1, 10, '6', True])
def test_missing_stock_step_rejects_invalid_scale(scale):
    config = load(STOCK)
    capability = config['simulation']['cash_quantity_capability']
    del capability['quantity_increment']
    capability['quantity_scale'] = scale
    with pytest.raises(ValueError, match='quantity_scale'):
        normalize_strategy_run_config(config)


@pytest.mark.parametrize('step', [1, 1_500_000])
def test_new_stock_request_rejects_fractional_step(step):
    config = load(STOCK)
    config['simulation']['cash_quantity_capability']['quantity_increment'] = step
    assert normalize_strategy_run_config(config)['simulation']['cash_quantity_capability']['quantity_increment'] == step
    with pytest.raises(ValueError, match='whole.share'):
        build_engine_request(config)


def test_stock_larger_lot_and_benchmark_inherit():
    config = load(STOCK)
    config['simulation']['cash_quantity_capability']['quantity_increment'] = 2_000_000
    request = build_engine_request(config)
    assert request['simulation']['cash_quantity_capability']['quantity_increment'] == 2_000_000
    hold = derive_hold_config(config, {'kind':'buy_and_hold','weights':{'QQQ':1},'execution_policy':'first_session_close.v1'})
    assert hold['simulation']['cash_quantity_capability']['quantity_increment'] == 2_000_000


def test_nonstock_and_historical_reader_are_unchanged():
    config = load(CRYPTO)
    before = copy.deepcopy(config['simulation']['cash_quantity_capability'])
    normalized = normalize_strategy_run_config(config)
    assert normalized['simulation']['cash_quantity_capability'] == before
    path = ROOT / 'outputs/app/run_snapshots/20261026_5f0853a47700/bound_engine_request.json'
    if path.exists():
        request = load(path)
        assert request['simulation']['cash_quantity_capability']['quantity_increment'] == 1
        validate_engine_request(request)
