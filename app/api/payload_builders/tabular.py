from __future__ import annotations

import json
import math
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, cast

import pandas as pd

from app.api.payload_json import (
    as_float,
    load_json,
    to_iso,
    write_json,
)
from app.runtime.result_package import ResultPackageError

# Mixin attributes are supplied by AppPayloadService composition.
# mypy: disable-error-code="attr-defined"


class _TabularMixin:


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
            manifest = self.registry.load_artifact_manifest(run_id, artifact_types=frozenset({artifact_type}))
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
    def _now_iso() -> str:
        return datetime.now().astimezone().isoformat(timespec="seconds")
