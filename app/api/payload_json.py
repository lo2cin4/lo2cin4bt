"""Strict JSON artifact serialization shared by app payload projectors."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Any, Optional

import numpy as np
import pandas as pd

from runtime_contracts.windows_path_io import (
    io_path,
    read_text as io_read_text,
)


def position_side(position_size: Any) -> str:
    size = as_float(position_size)
    if math.isnan(size) or size == 0:
        return "flat"
    return "long" if size > 0 else "short"


def to_iso(value: Any) -> Optional[str]:
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    if hasattr(value, "isoformat"):
        try:
            return str(value.isoformat())
        except Exception:
            return str(value)
    return str(value)


def as_float(value: Any) -> float:
    if value is None:
        return float("nan")
    try:
        return float(value)
    except Exception:
        return float("nan")


def load_json(path: Path, default: Any) -> Any:
    if not os.path.exists(io_path(path)):
        return default
    try:
        return json.loads(io_read_text(path, encoding="utf-8-sig"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"Unable to read JSON artifact {path}: {exc}") from exc


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = json.dumps(
        json_cache_safe_value(payload),
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
        default=str,
    ).encode("utf-8")
    path.write_bytes(encoded)


def json_cache_safe_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): json_cache_safe_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [json_cache_safe_value(item) for item in value]
    if isinstance(value, np.integer):
        return int(value)
    if isinstance(value, np.floating):
        numeric = float(value)
        return numeric if math.isfinite(numeric) else None
    if isinstance(value, float):
        return value if math.isfinite(value) else None
    try:
        if value is not None and pd.isna(value):
            return None
    except (TypeError, ValueError):
        return value
    return value
