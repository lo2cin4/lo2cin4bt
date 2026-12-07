"""Canonical Run Center examples shared by catalog and execution admission."""
from pathlib import Path

INCLUDED_STRATEGY_EXAMPLE_FILENAMES = frozenset(
    {
        "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json",
        "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json",
        "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json",
        "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json",
        "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json",
        "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",
        "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
        "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json",
        "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json",
        "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json",
        "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json",
    }
)


def builtin_configs(product_root: Path, module: str) -> dict[str, Path]:
    root = product_root / "backtester" / "contracts" / "strategy" / "examples"
    if module == "autorunner":
        examples = (root / name for name in sorted(INCLUDED_STRATEGY_EXAMPLE_FILENAMES))
    elif module == "wfa":
        examples = sorted(root.glob("wfa-run-*.json"))
    else:
        return {}
    return {
        path.name: path for path in examples
        if path.is_file() and path.resolve() == path
    }
