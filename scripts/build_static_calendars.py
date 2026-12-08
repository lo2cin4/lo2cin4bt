"""Build-time compiler for deterministic precompiled static exchange calendars.

Compiles `exchange_calendars` schedules (`XNYS`, `XKRX`, `XHKG`) over a fixed
coverage window into compact, SHA-256-verified CSV tables embedded directly
into `rust/lo2cin4bt_core` so Rust (and lightweight Python callers) can resolve
session opens, closes, DST shifts, and early closes in microseconds without
importing `exchange_calendars` at runtime.

Usage:
    python scripts/build_static_calendars.py
    python scripts/build_static_calendars.py --check
"""

from __future__ import annotations

import argparse
from datetime import date, timedelta
import hashlib
import json
from pathlib import Path
import sys
from typing import Any

import exchange_calendars as xcals  # type: ignore[import-untyped]
import pandas as pd
from exchange_calendars.exchange_calendar_xhkg import (  # type: ignore[import-untyped]
    XHKGExchangeCalendar,
)
from exchange_calendars.exchange_calendar_xkrx import (  # type: ignore[import-untyped]
    XKRXExchangeCalendar,
)
from exchange_calendars.exchange_calendar_xnys import (  # type: ignore[import-untyped]
    XNYSExchangeCalendar,
)

SCHEMA_VERSION = "static_exchange_calendars.v1"
COVERAGE_START = date(1990, 1, 1)
COVERAGE_END_INCLUSIVE = date(2035, 12, 31)

CALENDAR_SPECS: tuple[tuple[str, type[Any], str], ...] = (
    ("XNYS", XNYSExchangeCalendar, "America/New_York"),
    ("XKRX", XKRXExchangeCalendar, "Asia/Seoul"),
    ("XHKG", XHKGExchangeCalendar, "Asia/Hong_Kong"),
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[1]


def _output_dir() -> Path:
    return _repo_root() / "rust" / "lo2cin4bt_core" / "data" / "static_calendars"


def _compile_calendar(
    calendar_id: str,
    calendar_cls: type[Any],
    expected_timezone: str,
) -> tuple[str, dict[str, Any]]:
    # XKRX's special-offset lookup can apply an unmatched holiday offset to
    # the last materialized session. Match the runtime's padded construction.
    padding = timedelta(days=8) if calendar_id == "XKRX" else timedelta()
    cal = calendar_cls(start=COVERAGE_START, end=COVERAGE_END_INCLUSIVE + padding)
    tz_name = str(cal.tz)
    if tz_name != expected_timezone:
        raise RuntimeError(
            f"{calendar_id} timezone mismatch: expected {expected_timezone}, got {tz_name}"
        )
    schedule = cal.schedule
    if schedule.empty:
        raise RuntimeError(f"{calendar_id} generated empty schedule")

    early_close_dates = {pd.Timestamp(ts).date() for ts in cal.early_closes}

    rows: list[tuple[str, int, int, bool]] = []
    duration_counts: dict[int, int] = {}
    previous_label = ""
    for label, row in schedule.iterrows():
        session_date = pd.Timestamp(label).date()
        if session_date < COVERAGE_START or session_date > COVERAGE_END_INCLUSIVE:
            continue
        session_label = session_date.isoformat()
        if session_label <= previous_label:
            raise RuntimeError(
                f"{calendar_id} schedule not strictly increasing at {session_label}"
            )
        previous_label = session_label

        opened = pd.Timestamp(row["open"])
        closed = pd.Timestamp(row["close"])
        opened_utc = opened.tz_localize("UTC") if opened.tzinfo is None else opened.tz_convert("UTC")
        closed_utc = closed.tz_localize("UTC") if closed.tzinfo is None else closed.tz_convert("UTC")

        if opened_utc.nanosecond != 0 or closed_utc.nanosecond != 0:
            raise RuntimeError(
                f"{calendar_id} sub-second timestamp unsupported on {session_label}"
            )
        open_sec = int(opened_utc.value // 1_000_000_000)
        close_sec = int(closed_utc.value // 1_000_000_000)
        duration_sec = close_sec - open_sec
        if duration_sec <= 0:
            raise RuntimeError(
                f"{calendar_id} non-positive session duration on {session_label}: {duration_sec}"
            )
        is_early_close = session_date in early_close_dates
        rows.append((session_label, open_sec, duration_sec, is_early_close))
        duration_counts[duration_sec] = duration_counts.get(duration_sec, 0) + 1

    if not rows:
        raise RuntimeError(f"{calendar_id} produced zero sessions inside coverage window")

    regular_duration_sec = max(
        duration_counts.items(),
        key=lambda item: (item[1], item[0]),
    )[0]
    early_close_count = sum(1 for _, _, _, is_early in rows if is_early)

    lines = ["session_label,open_utc_sec,duration_sec,early_close"]
    for session_label, open_sec, duration_sec, is_early in rows:
        lines.append(f"{session_label},{open_sec},{duration_sec},{1 if is_early else 0}")
    csv_text = "\n".join(lines) + "\n"
    csv_sha256 = hashlib.sha256(csv_text.encode("utf-8")).hexdigest()

    meta = {
        "calendar_id": calendar_id,
        "timezone": tz_name,
        "file": f"{calendar_id}.csv",
        "coverage_start": COVERAGE_START.isoformat(),
        "coverage_end_inclusive": COVERAGE_END_INCLUSIVE.isoformat(),
        "first_session": rows[0][0],
        "last_session": rows[-1][0],
        "session_count": len(rows),
        "regular_duration_sec": regular_duration_sec,
        "early_close_count": early_close_count,
        "sha256": csv_sha256,
    }
    return csv_text, meta


def compile_all() -> tuple[dict[str, str], dict[str, Any]]:
    files: dict[str, str] = {}
    calendars_meta: dict[str, Any] = {}
    for calendar_id, calendar_cls, expected_tz in CALENDAR_SPECS:
        csv_text, meta = _compile_calendar(calendar_id, calendar_cls, expected_tz)
        files[f"{calendar_id}.csv"] = csv_text
        calendars_meta[calendar_id] = meta

    manifest = {
        "schema_version": SCHEMA_VERSION,
        "source_package": f"exchange_calendars-{xcals.__version__}",
        "coverage_start": COVERAGE_START.isoformat(),
        "coverage_end_inclusive": COVERAGE_END_INCLUSIVE.isoformat(),
        "calendars": calendars_meta,
    }
    return files, manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify committed static calendar artifacts match exchange_calendars output.",
    )
    args = parser.parse_args(argv)

    out_dir = _output_dir()
    files, manifest = compile_all()
    manifest_text = json.dumps(manifest, indent=2, sort_keys=False) + "\n"

    if args.check:
        mismatches: list[str] = []
        for name, expected in [*files.items(), ("manifest.json", manifest_text)]:
            target = out_dir / name
            if not target.exists():
                mismatches.append(f"missing: {target}")
                continue
            actual = target.read_text(encoding="utf-8")
            if actual != expected:
                mismatches.append(f"mismatch: {target}")
        if mismatches:
            for item in mismatches:
                print(item, file=sys.stderr)
            return 1
        print(
            f"OK: static calendars verified ({manifest['source_package']}, "
            f"{COVERAGE_START}..{COVERAGE_END_INCLUSIVE})"
        )
        return 0

    out_dir.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (out_dir / name).write_text(content, encoding="utf-8", newline="\n")
    (out_dir / "manifest.json").write_text(manifest_text, encoding="utf-8", newline="\n")

    for cid, meta in manifest["calendars"].items():
        print(
            f"Compiled {cid}: {meta['session_count']} sessions "
            f"({meta['first_session']}..{meta['last_session']}), "
            f"early_closes={meta['early_close_count']}, "
            f"sha256={meta['sha256'][:12]}..."
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
