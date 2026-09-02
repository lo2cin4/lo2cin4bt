from __future__ import annotations

import json
import math
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, cast

import numpy as np
import pandas as pd

from app.api.payload_json import (
    as_float,
    json_cache_safe_value,
    load_json,
    to_iso,
    write_json,
)
from app.runtime.result_package import ResultPackageError
from .payload_support import (
    METRIC_KEY_MAP,
)

# Mixin attributes are supplied by AppPayloadService composition.
# mypy: disable-error-code="attr-defined"


class _TabularMixin:
    @classmethod
    def _consecutive_return_streaks(cls, returns: pd.Series) -> tuple[int, int]:
        max_wins = 0
        max_losses = 0
        current_wins = 0
        current_losses = 0
        for value in pd.to_numeric(returns, errors="coerce").dropna().tolist():
            numeric = float(value)
            if numeric > 0:
                current_wins += 1
                current_losses = 0
            elif numeric < 0:
                current_losses += 1
                current_wins = 0
            else:
                current_wins = 0
                current_losses = 0
            max_wins = max(max_wins, current_wins)
            max_losses = max(max_losses, current_losses)
        return max_wins, max_losses

    def _drawdown_duration(
        self, drawdown: pd.Series, time_values: Any
    ) -> Dict[str, Any]:
        numeric_drawdown = pd.to_numeric(drawdown, errors="coerce")
        if (
            numeric_drawdown.isna().any()
            or not np.isfinite(numeric_drawdown.to_numpy()).all()
        ):
            raise ValueError("Drawdown series contains missing or non-finite values")
        in_drawdown = numeric_drawdown < 0.0
        times = (
            pd.to_datetime(time_values, errors="coerce")
            if time_values is not None
            else pd.Series(dtype="datetime64[ns]")
        )
        max_periods = 0
        max_days: Optional[int] = None
        current_start_index: Optional[int] = None
        current_periods = 0
        for index, active in enumerate(in_drawdown.tolist()):
            if active:
                if current_start_index is None:
                    current_start_index = index
                    current_periods = 0
                current_periods += 1
                if current_periods > max_periods:
                    max_periods = current_periods
                    if len(times) > index and current_start_index is not None:
                        start_time = times.iloc[current_start_index]
                        end_time = times.iloc[index]
                        if pd.notna(start_time) and pd.notna(end_time):
                            max_days = int(max(0, (end_time - start_time).days))
            else:
                current_start_index = None
                current_periods = 0
        return {"periods": max_periods, "days": max_days}

    def _tail_mean(
        self, returns: pd.Series, threshold: Optional[float]
    ) -> Optional[float]:
        if threshold is None:
            return None
        tail = pd.to_numeric(returns, errors="coerce").dropna()
        tail = tail[tail <= float(threshold)]
        if tail.empty:
            return None
        return self._finite_or_none(tail.mean())

    @staticmethod
    def _coerce_datetime_series(values: Any, index: Any = None) -> pd.Series:
        parsed = pd.to_datetime(values, errors="coerce", utc=True)
        if isinstance(parsed, pd.Series):
            return parsed.dt.tz_convert(None)
        return pd.Series(pd.DatetimeIndex(parsed).tz_convert(None), index=index)

    def _coerce_equity_frame(self, equity_df: pd.DataFrame) -> pd.DataFrame:
        if equity_df.empty:
            return pd.DataFrame(columns=["Time", "Equity_value"])
        frame = equity_df.copy()
        time_source: Any = frame["Time"] if "Time" in frame.columns else None
        if time_source is None:
            for candidate in (
                "time",
                "Date",
                "date",
                "Datetime",
                "datetime",
                "Timestamp",
                "timestamp",
            ):
                if candidate in frame.columns:
                    time_source = frame[candidate]
                    break
        time_series = (
            self._coerce_datetime_series(time_source, index=frame.index)
            if time_source is not None
            else pd.Series(pd.NaT, index=frame.index, dtype="datetime64[ns]")
        )
        if time_series.notna().sum() == 0 and not isinstance(
            frame.index, pd.RangeIndex
        ):
            time_series = self._coerce_datetime_series(frame.index, index=frame.index)
        if "Equity_value" not in frame.columns:
            for candidate in ("equity_value", "Equity", "equity", "Value", "value"):
                if candidate in frame.columns:
                    frame["Equity_value"] = frame[candidate]
                    break
        if "Equity_value" not in frame.columns:
            return pd.DataFrame(columns=["Time", "Equity_value"])
        frame["Time"] = time_series
        frame["Equity_value"] = pd.to_numeric(frame["Equity_value"], errors="coerce")
        return (
            frame.dropna(subset=["Time", "Equity_value"])
            .sort_values("Time")
            .reset_index(drop=True)
        )

    def _frame_preview(
        self, frame: pd.DataFrame, *, limit: int
    ) -> List[Dict[str, Any]]:
        if frame.empty:
            return []
        preview = frame.head(limit).copy()
        for column in preview.columns:
            if pd.api.types.is_datetime64_any_dtype(preview[column]):
                preview[column] = preview[column].map(self._to_iso)
            else:
                preview[column] = preview[column].map(self._json_safe_value)
        return self._records_from_frame(preview.where(pd.notna(preview), None))

    @staticmethod
    def _records_from_frame(frame: pd.DataFrame) -> List[Dict[str, Any]]:
        return [
            {
                str(key): value
                for key, value in dict(cast(Dict[Any, Any], record)).items()
            }
            for record in frame.to_dict(orient="records")
        ]

    def _finite_or_none(self, value: Any) -> Optional[float]:
        parsed = self._as_float(value)
        return parsed if math.isfinite(parsed) else None

    def _required_record_number(
        self,
        record: Dict[str, Any],
        *keys: str,
    ) -> float:
        for key in keys:
            if key in record and record[key] is not None:
                parsed = self._finite_or_none(record[key])
                if parsed is None:
                    raise ValueError(f"Invalid numeric result field: {key}")
                return parsed
        raise ValueError(f"Missing numeric result field: {'/'.join(keys)}")

    @staticmethod
    def _required_numeric_column(
        frame: pd.DataFrame,
        column: str,
    ) -> pd.Series:
        if column not in frame.columns:
            raise ValueError(f"Canonical result is missing required column: {column}")
        values = pd.to_numeric(frame[column], errors="coerce")
        if values.isna().any() or not np.isfinite(values.to_numpy()).all():
            raise ValueError(
                f"Canonical result contains invalid numeric values in {column}"
            )
        return values.astype(float)

    def _optional_bool(self, value: Any) -> Optional[bool]:
        if value is None:
            return None
        if isinstance(value, bool):
            return value
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        if isinstance(value, str):
            text = value.strip().lower()
            if not text:
                return None
            if text in {"1", "true", "yes", "y", "on"}:
                return True
            if text in {"0", "false", "no", "n", "off"}:
                return False
        try:
            return bool(int(value))
        except (TypeError, ValueError):
            return bool(value)

    def _json_safe_value(self, value: Any) -> Any:
        if isinstance(value, (list, tuple)):
            return [self._json_safe_value(item) for item in value]
        if hasattr(value, "tolist"):
            converted = value.tolist()
            if converted is not value:
                return self._json_safe_value(converted)
        if isinstance(value, float) and not math.isfinite(value):
            return None
        return value

    def _downsample_xy(
        self,
        x_values: List[Any],
        y_values: List[Any],
        *,
        max_points: int,
    ) -> tuple[List[Any], List[Any]]:
        if len(x_values) <= max_points or len(y_values) <= max_points:
            return x_values, y_values
        if max_points <= 2:
            return [x_values[0], x_values[-1]], [y_values[0], y_values[-1]]
        stride = max(1, len(x_values) // (max_points - 1))
        sampled_x = x_values[::stride]
        sampled_y = y_values[::stride]
        if sampled_x[-1] != x_values[-1]:
            sampled_x.append(x_values[-1])
            sampled_y.append(y_values[-1])
        return sampled_x, sampled_y

    @staticmethod
    def _normalized_market_frame(frame: Any) -> Optional[pd.DataFrame]:
        if not isinstance(frame, pd.DataFrame) or frame.empty:
            return None
        normalized = frame.copy()
        normalized.index = pd.to_datetime(normalized.index, errors="coerce").normalize()
        normalized = normalized[~normalized.index.isna()].sort_index()
        return normalized.apply(pd.to_numeric, errors="coerce")

    def _market_price_at(
        self,
        frame: Optional[pd.DataFrame],
        raw_time: Any,
        asset: str,
    ) -> Optional[float]:
        if frame is None or not asset:
            return None
        timestamp = pd.to_datetime(raw_time, errors="coerce")
        if pd.isna(timestamp):
            return None
        date_key = pd.Timestamp(timestamp).normalize()
        if date_key not in frame.index:
            return None
        if asset in frame.columns:
            return self._finite_or_none(frame.at[date_key, asset])
        if len(frame.columns) == 1:
            return self._finite_or_none(frame.iloc[frame.index.get_loc(date_key), 0])
        return None

    def ensure_statanalyser_summary_payload(
        self,
        run_id: str,
        *,
        force: bool = False,
    ) -> Path:
        path = self._chart_path(run_id, "statanalyser_summary_payload.json")
        if path.exists() and not force:
            return path
        summary_path = self._snapshot_path(run_id, "statanalyser_summary.json")
        if not summary_path.exists():
            raise FileNotFoundError("statanalyser summary snapshot missing")
        payload = {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-statanalyser-summary-payload-v1",
            "run_id": run_id,
            "summary": self._load_json(summary_path, {}),
            "generated_at": self._now_iso(),
            "artifact_source_refs": [str(summary_path)],
        }
        self._write_json(path, payload)
        return path

    @staticmethod
    def _file_size(path: Path) -> Optional[int]:
        try:
            return int(path.stat().st_size)
        except Exception:
            return None

    @staticmethod
    def _mean(rows: List[Dict[str, Any]], key: str) -> Optional[float]:
        numeric = [
            _TabularMixin._as_float(row.get(key))
            for row in rows
            if not math.isnan(_TabularMixin._as_float(row.get(key)))
        ]
        if not numeric:
            return None
        return float(sum(numeric) / len(numeric))

    @staticmethod
    def _std(rows: List[Dict[str, Any]], key: str) -> Optional[float]:
        numeric = [
            _TabularMixin._as_float(row.get(key))
            for row in rows
            if not math.isnan(_TabularMixin._as_float(row.get(key)))
        ]
        if not numeric:
            return None
        mean = sum(numeric) / len(numeric)
        variance = sum((value - mean) ** 2 for value in numeric) / len(numeric)
        return float(variance**0.5)

    @classmethod
    def _filtered_strategy_id_tokens(
        cls,
        tokens: List[str],
        asset_label: str,
        params: Dict[str, Any],
    ) -> List[str]:
        if not tokens:
            return []
        lowered = [token.lower() for token in tokens]
        param_start = len(tokens)
        if isinstance(params, dict):
            for key in params.keys():
                key_tokens = [token for token in str(key).lower().split("_") if token]
                if not key_tokens:
                    continue
                for index in range(0, len(lowered) - len(key_tokens) + 1):
                    if lowered[index : index + len(key_tokens)] == key_tokens:
                        param_start = min(param_start, index)
        core_tokens = tokens[:param_start]

        asset_tokens = {
            token.lower()
            for token in re.split(r"[^A-Za-z0-9]+", str(asset_label or ""))
            if token.strip()
        }
        stop_tokens = {
            "backtest",
            "demo",
            "example",
            "matrix",
            "portfolio",
            "price",
            "prices",
            "run",
            "selection",
            "single",
            "strategy",
            "sweep",
            "test",
            "yf",
            "yfinance",
        }
        return [
            token
            for token in core_tokens
            if token.lower() not in asset_tokens
            and token.lower() not in stop_tokens
            and not re.fullmatch(r"v\d+|\d+", token.lower())
        ]

    @staticmethod
    def _humanize_strategy_tokens(tokens: List[str]) -> str:
        acronyms = {
            "adx",
            "atr",
            "btc",
            "ema",
            "etf",
            "gld",
            "ma",
            "macd",
            "ohlcv",
            "qqq",
            "rsi",
            "sma",
            "spy",
            "usdt",
            "vix",
            "voo",
            "wfa",
        }
        words: List[str] = []
        for token in tokens:
            clean = str(token).strip()
            if not clean:
                continue
            lower = clean.lower()
            if lower in acronyms:
                words.append(lower.upper())
            else:
                words.append(lower[:1].upper() + lower[1:])
        return " ".join(words).strip()

    def _metric_float(self, metric_row: Dict[str, Any], key: str) -> float:
        return self._as_float(metric_row.get(METRIC_KEY_MAP[key]))

    def _extract_last_trade_time(self, subset: pd.DataFrame) -> Optional[str]:
        if subset.empty or "Trade_action" not in subset.columns:
            return None
        actions = self._required_numeric_column(subset, "Trade_action").astype(int)
        closed = subset[actions == 4]
        if closed.empty:
            return None
        return self._to_iso(closed.iloc[-1]["Time"])

    def _build_last_trade_time_map(
        self, trade_df: pd.DataFrame
    ) -> Dict[str, Optional[str]]:
        if trade_df.empty:
            return {}
        action_series = self._required_numeric_column(
            trade_df,
            "Trade_action",
        ).astype(int)
        closed = trade_df.loc[
            action_series == 4, ["Backtest_id", "Time", "Close_time"]
        ].copy()
        if closed.empty:
            return {}
        closed["event_time"] = closed["Close_time"].where(
            closed["Close_time"].notna(), closed["Time"]
        )
        closed = closed.sort_values(["Backtest_id", "event_time"])
        latest = closed.groupby("Backtest_id", sort=False)["event_time"].last()
        return {
            str(backtest_id): self._to_iso(value)
            for backtest_id, value in latest.items()
        }

    def _sort_value(self, value: Any, *, ascending: bool) -> float:
        cast = self._as_float(value)
        if math.isnan(cast):
            return float("inf") if ascending else float("-inf")
        return cast

    def _load_backtest_index_map(self, run_id: str) -> Dict[str, Dict[str, Any]]:
        index_path = self._snapshot_path(run_id, "backtest_result_index.json")
        payload = self._load_json(index_path, {})
        rows = payload.get("backtests", []) if isinstance(payload, dict) else []
        mapping: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            mapping[str(row.get("backtest_id", ""))] = row
        return mapping

    def _match_backtest_ref(
        self,
        execution_plan_hash: Any,
        semantic_combo: Dict[str, Any],
    ) -> Optional[Dict[str, str]]:
        target_hash = str(execution_plan_hash or "")
        if not target_hash:
            return None
        for run in self.registry.list_runs(module="autorunner"):
            if str(run.get("status", "")) not in {"completed", "partial"}:
                continue
            index_map = self._load_backtest_index_map(str(run.get("run_id")))
            for backtest_id, row in index_map.items():
                if str(row.get("execution_plan_hash", "")) != target_hash:
                    continue
                if row.get("semantic_combo", {}) == semantic_combo:
                    return {
                        "run_id": str(run.get("run_id")),
                        "backtest_id": backtest_id,
                    }
        return None

    @staticmethod
    def _record_backtest_ref(record: Dict[str, Any]) -> Optional[Dict[str, str]]:
        run_id = str(record.get("linked_backtest_run_id") or "").strip()
        backtest_id = str(record.get("linked_backtest_id") or "").strip()
        if run_id and backtest_id:
            return {"run_id": run_id, "backtest_id": backtest_id}
        linked = record.get("linked_backtest")
        if isinstance(linked, dict):
            run_id = str(linked.get("run_id") or "").strip()
            backtest_id = str(linked.get("backtest_id") or "").strip()
            if run_id and backtest_id:
                return {"run_id": run_id, "backtest_id": backtest_id}
        return None

    @staticmethod
    def _parse_json_object(raw: Any) -> Dict[str, Any]:
        if isinstance(raw, dict):
            return raw
        if raw is None or (isinstance(raw, str) and not raw.strip()):
            return {}
        if isinstance(raw, str) and raw.strip():
            try:
                value = json.loads(raw)
            except json.JSONDecodeError as exc:
                raise ValueError("WFA payload field must be a JSON object") from exc
            if not isinstance(value, dict):
                raise ValueError("WFA payload field must be a JSON object")
            return value
        raise ValueError("WFA payload field must be a JSON object")

    def _artifact_path(self, run_id: str, artifact_type: str) -> Optional[Path]:
        try:
            manifest = self.registry.load_artifact_manifest(run_id)
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                return None
            raise
        candidates: List[Path] = []
        snapshot_root = self.registry.resolve_run_paths(run_id)[
            "snapshot_dir"
        ].resolve()
        for artifact in (
            manifest.get("artifacts", []) if isinstance(manifest, dict) else []
        ):
            if artifact.get("artifact_type") != artifact_type:
                continue
            try:
                candidates.append(self.registry.verified_artifact_path(run_id, artifact))
            except ResultPackageError as exc:
                if not exc.is_preverification_absence:
                    raise
            except ValueError:
                continue
        if not candidates:
            return None
        candidates.sort(
            key=lambda value: (
                0 if snapshot_root in value.resolve().parents else 1,
                "_audit" in value.name.lower(),
                "_metadata" in value.name.lower(),
                value.name.lower().endswith(".json"),
                value.name.lower(),
            )
        )
        return candidates[0]

    def _artifact_paths(self, run_id: str, artifact_type: str) -> List[Path]:
        try:
            manifest = self.registry.load_artifact_manifest(run_id)
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                return []
            raise
        candidates: List[Path] = []
        snapshot_root = self.registry.resolve_run_paths(run_id)[
            "snapshot_dir"
        ].resolve()
        for artifact in (
            manifest.get("artifacts", []) if isinstance(manifest, dict) else []
        ):
            if artifact.get("artifact_type") != artifact_type:
                continue
            try:
                candidates.append(self.registry.verified_artifact_path(run_id, artifact))
            except ResultPackageError as exc:
                if not exc.is_preverification_absence:
                    raise
            except ValueError:
                continue
        candidates.sort(
            key=lambda value: (
                0 if snapshot_root in value.resolve().parents else 1,
                "_audit" in value.name.lower(),
                "_metadata" in value.name.lower(),
                value.name.lower().endswith(".json"),
                value.name.lower(),
            )
        )
        return candidates

    def _safe_manifest_artifact_path(self, path_text: str) -> Optional[Path]:
        text = str(path_text or "").strip()
        if not text:
            return None
        try:
            path = Path(text)
            if not path.is_absolute():
                path = self.repo_root / path
            resolved = path.resolve()
            repo_root = self.repo_root.resolve()
            if resolved != repo_root and repo_root not in resolved.parents:
                return None
            if not resolved.exists() or not resolved.is_file():
                return None
            return resolved
        except Exception:
            return None

    @staticmethod
    def _payload_source_refs_exist(payload: Dict[str, Any]) -> bool:
        refs = payload.get("artifact_source_refs", [])
        if not isinstance(refs, list):
            return True
        return all(Path(str(ref)).exists() for ref in refs if str(ref).strip())

    def _chart_path(self, run_id: str, name: str) -> Path:
        return self.registry.resolve_run_paths(run_id)["chart_payload_dir"] / name

    def _snapshot_path(self, run_id: str, name: str) -> Path:
        return self.registry.resolve_run_paths(run_id)["snapshot_dir"] / name

    def _source_strategy_config(self, run_id: str) -> Dict[str, Any]:
        snapshot = self._load_json(self._snapshot_path(run_id, "run_snapshot.json"), {})
        resolved = (
            snapshot.get("resolved_configs", {}) if isinstance(snapshot, dict) else {}
        )
        for key in ("run_config", "strategy_run"):
            ref = resolved.get(key, {}) if isinstance(resolved, dict) else {}
            raw_path = (
                str(ref.get("config_path", "")).strip() if isinstance(ref, dict) else ""
            )
            if not raw_path:
                continue
            path = Path(raw_path)
            if path.is_file():
                loaded = self._load_json(path, {})
                if isinstance(loaded, dict):
                    return loaded
        return {}

    @staticmethod
    def _to_iso(value: Any) -> Optional[str]:
        return to_iso(value)

    @staticmethod
    def _as_float(value: Any) -> float:
        return as_float(value)

    @staticmethod
    def _load_json(path: Path, default: Any) -> Any:
        return load_json(path, default)

    @staticmethod
    def _write_json(path: Path, payload: Any) -> None:
        write_json(path, payload)

    @staticmethod
    def _json_cache_safe_value(value: Any) -> Any:
        return json_cache_safe_value(value)

    @staticmethod
    def _now_iso() -> str:
        return datetime.now().astimezone().isoformat(timespec="seconds")
