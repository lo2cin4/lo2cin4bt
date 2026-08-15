from __future__ import annotations

from pathlib import Path

import pandas as pd

from dataloader.market_data_bundle import SessionWindow, seal_execution_ingress_as_v3


REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURE_ROOT = REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1"


def test_sealed_v3_execution_bundle_is_the_runtime_source_of_truth(
    tmp_path: Path,
) -> None:
    sessions = pd.read_parquet(FIXTURE_ROOT / "tables" / "session_windows_xnys.parquet")
    windows = [
        SessionWindow(
            str(row.session_label),
            row.open_timestamp.isoformat().replace("+00:00", "Z"),
            row.close_timestamp.isoformat().replace("+00:00", "Z"),
        )
        for row in sessions.itertuples()
    ]
    bundle = seal_execution_ingress_as_v3(
        ingress_path=FIXTURE_ROOT / "tables" / "execution_rows.parquet",
        session_windows=windows,
        spec={
            "symbols": ["SNDK"],
            "adjustment_policy": "split_dividend_adjusted",
            "execution_stream": {
                "stream_id": "execution_1d",
                "session_scope": "regular",
                "bar_spec": {"step": 1, "unit": "day"},
                "timestamp_semantics": {
                    "timestamp_convention": "bar_close",
                    "interval_boundary": "left_open_right_closed",
                    "availability_policy": "bar_close",
                },
            },
            "session_model": {
                "calendar_id": "XNYS",
                "timezone": "America/New_York",
                "session_scope": "regular",
                "rules_version": "fixture-v1",
            },
        },
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        output_root=tmp_path,
    )

    manifest = bundle.read_manifest()
    assert manifest["schema_version"] == "market_data_bundle.v3"
    assert manifest["compatibility_policy"] == "reject_v2_without_fallback"
    assert bundle.load_frames()["close"].index.name == "Time"
    assert bundle.load_execution_timeline()["session_label"].tolist() == [
        "2024-03-08",
        "2024-03-11",
        "2024-07-03",
        "2024-07-05",
    ]
