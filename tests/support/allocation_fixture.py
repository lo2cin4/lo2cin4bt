"""Raw local five-asset fixture; all production computation stays in Rust."""

import csv
import json
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
SYMBOLS = ["VTI", "AVUV", "VXUS", "SGOL", "DBMF"]
DATES = [
    "2023-01-03",  # First official XNYS session of the year.
    "2023-12-28",
    "2023-12-29",
    "2024-01-02",
    "2024-01-03",
    "2024-12-31",
    "2025-01-02",
    "2025-01-03",
]
PRICES = [
    [100, 100, 100, 100, 100],
    [100, 100, 100, 100, 100],
    [100, 100, 100, 100, 100],
    [110, 90, 100, 120, 80],
    [121, 81, 110, 120, 88],
    [100, 100, 120, 100, 110],
    [120, 80, 100, 110, 100],
    [120, 80, 100, 110, 100],
]
WEIGHTS = [0.25, 0.10, 0.20, 0.15, 0.10]
# Every official session is explicitly authored. Prices are constant between
# declared changes, giving long zero-trade/zero-P&L intervals without missing bars.
import exchange_calendars as xcals

_CONTROL_PRICES = dict(zip(DATES, PRICES))
DATES = [
    str(d.date())
    for d in xcals.get_calendar("XNYS").sessions_in_range(DATES[0], DATES[-1])
]
PRICES = []
_current = None
for _date in DATES:
    if _date in _CONTROL_PRICES:
        _current = _CONTROL_PRICES[_date]
    PRICES.append(list(_current))


def prepare(root: Path) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    dataset = root / "workspace/datasets"
    dataset.mkdir(parents=True, exist_ok=True)
    config = json.loads(
        (
            REPO
            / "backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"
        ).read_text(encoding="utf-8")
    )
    config["platform"]["display_label"] = (
        "Allocation 22A | Five assets cash annual | local CSV"
    )
    config["metadata"]["strategy_id"] = "allocation_22a"
    config["metadata"]["notes"] = [
        "Synthetic acceptance prices; these are not historical ETF observations.",
        "Weights VTI25/AVUV10/VXUS20/SGOL15/DBMF10 percent; retain20 percent cash.",
        "Explicit XNYS session rows, constant prices between authored control points.",
        "Annual same-close full fills; fee .001 plus slippage .0005; no benchmark claim.",
    ]
    config["allocation"]["weights"] = dict(zip(SYMBOLS, WEIGHTS))
    # The independent oracle verifies the historical fractional-weight ledger
    # from a 100-unit account. The public example now runs a whole-share cash
    # account and requires corporate-action evidence that raw synthetic CSV
    # cannot provide. Pin the historical test-only account explicitly.
    config["simulation"] = {
        "account": {"balance_mode": "normalized_equity", "starting_balance": 100},
    }
    data = config["data"]
    data.pop("benchmark")
    data.pop("tradable_benchmark", None)
    data.update(provider="csv", start_date=DATES[0], end_date="2025-01-04")
    data["bar_time"]["streams"][0]["source"] = {
        "kind": "external",
        "provider_id": "csv",
    }
    for field in ["open", "high", "low", "close", "volume"]:
        path = dataset / (field + ".csv")
        with path.open("x", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(["Time", *SYMBOLS])
            for date, prices in zip(DATES, PRICES):
                writer.writerow([date, *([1000] * 5 if field == "volume" else prices)])
        data[field] = {"path": str(path), "time_column": "Time"}
    # Explicit file-input session authority from installed exchange calendars.
    # This is fixture metadata, not a mocked connector or a computed result.
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq
    import exchange_calendars as xcals
    from tests.v230_contract_oracle import logical_rows_hash

    cal = xcals.get_calendar("XNYS")
    fields = [
        {"name": n, "arrow_type": t, "nullable": False, "semantic_role": r}
        for n, t, r in [
            ("calendar_id", "utf8", "calendar_identity"),
            ("session_label", "utf8", "official_session_label"),
            ("open_timestamp", "timestamp_ns_utc", "session_open"),
            ("close_timestamp", "timestamp_ns_utc", "session_close"),
            ("session_kind", "utf8", "session_kind"),
        ]
    ]
    rows = [
        {
            "calendar_id": "XNYS",
            "session_label": d,
            "open_timestamp": cal.session_open(pd.Timestamp(d))
            .isoformat()
            .replace("+00:00", "Z"),
            "close_timestamp": cal.session_close(pd.Timestamp(d))
            .isoformat()
            .replace("+00:00", "Z"),
            "session_kind": "regular",
        }
        for d in DATES
    ]
    schema = pa.schema(
        [
            pa.field(
                f["name"],
                pa.timestamp("ns", tz="UTC")
                if f["arrow_type"] == "timestamp_ns_utc"
                else pa.string(),
                nullable=False,
            )
            for f in fields
        ]
    )
    table_rows = [
        {k: pd.Timestamp(v) if k.endswith("timestamp") else v for k, v in row.items()}
        for row in rows
    ]
    session_path = dataset / "sessions.parquet"
    pq.write_table(pa.Table.from_pylist(table_rows, schema=schema), session_path)
    data["session_window_authority"] = {
        "calendar_id": "XNYS",
        "rules_version": "exchange-calendars-" + xcals.__version__,
        "logical_rows_hash": logical_rows_hash(rows, fields),
        "table_path": str(session_path),
    }
    target = root / "workspace/runs/allocation-22a.json"
    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("x", encoding="utf-8") as f:
        json.dump(config, f, indent=2)
    return target
