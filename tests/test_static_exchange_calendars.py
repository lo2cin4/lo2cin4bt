"""Parity and integrity tests for M2-A precompiled static exchange calendars."""

from __future__ import annotations

import csv
import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

from runtime_contracts.calendar_windows import resolve_calendar_window

REPO_ROOT = Path(__file__).resolve().parents[1]
STATIC_DIR = REPO_ROOT / "rust" / "lo2cin4bt_core" / "data" / "static_calendars"


def _load_static_rows(calendar_id: str) -> dict[str, tuple[int, int, int]]:
    path = STATIC_DIR / f"{calendar_id}.csv"
    rows: dict[str, tuple[int, int, int]] = {}
    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == [
            "session_label",
            "open_utc_sec",
            "duration_sec",
            "early_close",
        ]
        for row in reader:
            rows[row["session_label"]] = (
                int(row["open_utc_sec"]),
                int(row["duration_sec"]),
                int(row["early_close"]),
            )
    return rows


def test_static_calendar_manifest_checksums_and_counts() -> None:
    manifest = json.loads((STATIC_DIR / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["schema_version"] == "static_exchange_calendars.v1"
    assert set(manifest["calendars"].keys()) == {"XNYS", "XKRX", "XHKG"}

    for cid, meta in manifest["calendars"].items():
        raw_text = (STATIC_DIR / meta["file"]).read_text(encoding="utf-8").replace("\r\n", "\n")
        digest = hashlib.sha256(raw_text.encode("utf-8")).hexdigest()
        assert digest == meta["sha256"], f"{cid} SHA-256 mismatch"
        rows = _load_static_rows(cid)
        assert len(rows) == meta["session_count"]
        labels = list(rows.keys())
        assert labels == sorted(labels)
        assert labels[0] == meta["first_session"]
        assert labels[-1] == meta["last_session"]


@pytest.mark.parametrize("calendar_id", ["XNYS", "XKRX"])
def test_static_calendar_matches_exchange_calendars_1_to_1(calendar_id: str) -> None:
    """Verify exact session labels and UTC open/close seconds across DST & holidays."""
    static_rows = _load_static_rows(calendar_id)
    resolution = resolve_calendar_window(
        calendar_id,
        "2020-01-01T00:00:00Z",
        "2025-01-01T00:00:00Z",
    )
    runtime_by_label = {
        s.session_label: (
            int(s.open_timestamp.value // 1_000_000_000),
            int((s.close_timestamp.value - s.open_timestamp.value) // 1_000_000_000),
        )
        for s in resolution.sessions
    }
    static_slice = {
        label: (open_sec, dur_sec)
        for label, (open_sec, dur_sec, _) in static_rows.items()
        if "2020-01-01" <= label < "2025-01-01"
    }
    assert static_slice == runtime_by_label


def test_xnys_known_early_closes_and_holidays() -> None:
    xnys = _load_static_rows("XNYS")
    # 2024-07-03: Independence Day eve early close (09:30..13:00 EDT = 13:30..17:00 UTC)
    open_sec, dur_sec, early = xnys["2024-07-03"]
    assert pd.Timestamp(open_sec, unit="s", tz="UTC") == pd.Timestamp("2024-07-03T13:30:00Z")
    assert dur_sec == 3 * 3600 + 30 * 60
    assert early == 1
    # 2024-07-04: Independence Day holiday
    assert "2024-07-04" not in xnys
    # 2024-11-29: Day after Thanksgiving early close (09:30..13:00 EST = 14:30..18:00 UTC)
    open_sec_bf, dur_sec_bf, early_bf = xnys["2024-11-29"]
    assert pd.Timestamp(open_sec_bf, unit="s", tz="UTC") == pd.Timestamp("2024-11-29T14:30:00Z")
    assert dur_sec_bf == 3 * 3600 + 30 * 60
    assert early_bf == 1
