from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from dataloader.market_data_bundle import MarketDataBundleV3


def _execution_rows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "source_row_id": ["a-1", "b-1", "a-2", "b-2"],
            "execution_stream_id": ["execution_1d"] * 4,
            "symbol": ["AAA", "BBB", "AAA", "BBB"],
            "session_label": [
                "2024-01-02",
                "2024-01-02",
                "2024-01-03",
                "2024-01-03",
            ],
            "event_timestamp": pd.to_datetime(
                [
                    "2024-01-02T21:00:00Z",
                    "2024-01-02T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                ],
                utc=True,
            ),
            "available_timestamp": pd.to_datetime(
                [
                    "2024-01-02T21:00:00Z",
                    "2024-01-02T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                    "2024-01-03T21:00:00Z",
                ],
                utc=True,
            ),
            "open": [100.0, 200.0, 101.0, 202.0],
            "high": [101.0, 201.0, 102.0, 203.0],
            "low": [99.0, 199.0, 100.0, 201.0],
            "close": [100.5, 200.5, 101.5, 202.5],
            "volume": [10.0, 20.0, 11.0, 21.0],
        }
    )


def _manifest() -> dict:
    return {
        "execution_stream": {
            "stream_id": "execution_1d",
            "symbols": ["AAA", "BBB"],
            "calendar_id": "XNYS",
            "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
            },
        }
    }


def _session_windows() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "session_label": ["2024-01-02", "2024-01-03"],
            "open_timestamp": pd.to_datetime(
                ["2024-01-02T14:30:00Z", "2024-01-03T14:30:00Z"], utc=True
            ),
            "close_timestamp": pd.to_datetime(
                ["2024-01-02T21:00:00Z", "2024-01-03T21:00:00Z"], utc=True
            ),
        }
    )


def test_v3_multi_symbol_projection_uses_unique_time_symbol_keys_and_one_timeline_row(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _execution_rows()
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: _manifest())
    monkeypatch.setattr(
        MarketDataBundleV3,
        "_table",
        lambda _self, table_id: (
            rows.copy() if table_id == "execution_rows" else _session_windows()
        ),
    )
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")

    frames = bundle.load_frames()
    timeline = bundle.load_execution_timeline()

    assert frames["close"].shape == (2, 2)
    assert frames["close"].columns.tolist() == ["AAA", "BBB"]
    assert timeline.index.tolist() == frames["close"].index.tolist()
    assert timeline.index.is_unique
    assert timeline["external_execution_sequence"].tolist() == [0, 1]


def test_v3_multi_symbol_projection_rejects_duplicate_time_symbol_pair(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = pd.concat(
        [_execution_rows(), _execution_rows().iloc[[0]]], ignore_index=True
    )
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: _manifest())
    monkeypatch.setattr(
        MarketDataBundleV3,
        "_table",
        lambda _self, _table_id: rows.copy(),
    )
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")

    with pytest.raises(ValueError, match="time/symbol"):
        bundle.load_frames()


def test_v3_multi_symbol_timeline_rejects_symbol_lifecycle_disagreement(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = _execution_rows()
    rows.loc[1, "available_timestamp"] = pd.Timestamp("2024-01-02T21:00:01Z")
    monkeypatch.setattr(MarketDataBundleV3, "read_manifest", lambda _self: _manifest())
    monkeypatch.setattr(
        MarketDataBundleV3,
        "_table",
        lambda _self, table_id: (
            rows.copy() if table_id == "execution_rows" else _session_windows()
        ),
    )
    bundle = MarketDataBundleV3(tmp_path / "manifest.json")

    with pytest.raises(ValueError, match="lifecycle"):
        bundle.load_execution_timeline()
