"""Canonical WFA run config loader.

The public input is always a ``wfa_run`` config referencing one canonical
``strategy_run``. This loader resolves that reference and prepares the thin
runtime packet consumed by the unified validation workflow.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    is_wfa_run_schema_version,
    normalize_strategy_run_config,
    normalize_wfa_run_config,
    prepare_wfa_allocation_search,
    plan_strategy_execution,
)
from backtester.PerpetualBenchmark_backtester import primary_config
from metricstracker.MetricConfig_metricstracker import resolve_metric_config
from utils import show_error
from validation_workflow.strategy_source import REPO_ROOT, resolve_wfa_strategy_source, resolve_wfa_wrapper_path


CANONICAL_WFA_CONFIG_REQUIRED = "WFA configs must use schema_version=wfa_run; legacy WFA runtime shells are not supported."


def config_bytes(config: dict, *, sort_keys: bool = True) -> bytes:
    return json.dumps(config, sort_keys=sort_keys, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


@dataclass(frozen=True)
class FrozenConfigDocument:
    path: Path
    raw_bytes: bytes
    normalized_bytes: bytes

    def raw(self) -> dict:
        return json.loads(self.raw_bytes.decode("utf-8-sig"))

    def normalized(self) -> dict:
        return json.loads(self.normalized_bytes)

    def fingerprints(self) -> dict:
        return {
            "source_path": str(self.path),
            "source_sha256": hashlib.sha256(self.raw_bytes).hexdigest(),
            "normalized_sha256": hashlib.sha256(config_bytes(self.normalized())).hexdigest(),
        }


@dataclass(frozen=True)
class FrozenWfaConfig:
    wrapper: FrozenConfigDocument
    strategy: FrozenConfigDocument

    def fingerprints(self) -> dict:
        return {"wrapper": self.wrapper.fingerprints(), "strategy": self.strategy.fingerprints()}


class WFAConfigData:
    """Resolved runtime packet for one canonical validation workflow."""

    def __init__(self, config_dict: Dict[str, Any], file_path: str, frozen: FrozenWfaConfig):
        self.frozen = frozen
        self.file_path = str(file_path)
        self.file_name = Path(file_path).name
        self.raw_config = deepcopy(config_dict)
        self.source_context = deepcopy(config_dict.get("source_context", {}))
        self.wfa_config = deepcopy(config_dict.get("wfa_config", {}))
        self.dataloader_config = deepcopy(config_dict.get("dataloader", {}))
        self.backtester_config = deepcopy(config_dict.get("backtester", {}))
        self.metricstracker_config = deepcopy(config_dict.get("metricstracker", {}))

        for section in (
            self.wfa_config,
            self.dataloader_config,
            self.backtester_config,
            self.metricstracker_config,
        ):
            section.setdefault("__config_file_path", self.file_path)

        self._execution_config_bytes = config_bytes(self.execution_configs())

    def execution_configs(self) -> Dict[str, Any]:
        return {
            "wfa_config": self.wfa_config,
            "dataloader_config": self.dataloader_config,
            "backtester_config": self.backtester_config,
            "metricstracker_config": self.metricstracker_config,
        }

    def frozen_execution_configs(self) -> Dict[str, Any]:
        if config_bytes(self.execution_configs()) != self._execution_config_bytes:
            raise ValueError("wfa_frozen_config_mismatch: execution config changed after admission")
        return json.loads(self._execution_config_bytes)

    def config_fingerprints(self) -> Dict[str, Any]:
        return {
            **self.frozen.fingerprints(),
            "execution_config_sha256": hashlib.sha256(self._execution_config_bytes).hexdigest(),
        }

    def get_summary(self) -> Dict[str, Any]:
        windowing = (
            self.wfa_config.get("windowing", {})
            if isinstance(self.wfa_config.get("windowing"), dict)
            else {}
        )
        return {
            "file_name": self.file_name,
            "file_path": self.file_path,
            "workflow_id": str(self.wfa_config.get("workflow_id") or ""),
            "window_mode": str(windowing.get("mode") or "rolling"),
            "train_ratio": windowing.get("train_ratio"),
            "test_ratio": windowing.get("test_ratio"),
            "step_size": windowing.get("step_size"),
            "dataloader_source": self.dataloader_config.get("source", "unknown"),
            "strategy_mode": self.backtester_config.get("strategy_mode", "unknown"),
        }


class ConfigLoader:
    """Load only canonical ``wfa_run`` configs."""

    def __init__(self, *, repo_root: Path | None = None) -> None:
        self.last_error: Optional[str] = None
        self.repo_root = REPO_ROOT if repo_root is None else resolve_wfa_wrapper_path(repo_root)

    def load_config(self, config_file: str) -> Optional[WFAConfigData]:
        self.last_error = None
        try:
            return self.load_required(config_file)
        except (OSError, ValueError) as exc:
            self.last_error = str(exc)
            show_error("VALIDATION_WORKFLOW", f"Unable to load config: {exc}")
            return None

    def load_required(self, config_file: str) -> WFAConfigData:
        path = resolve_wfa_wrapper_path(config_file, repo_root=self.repo_root)
        try:
            wrapper_bytes = path.read_bytes()
        except FileNotFoundError as exc:
            raise ValueError("Config file not found") from exc
        except OSError as exc:
            raise ValueError(f"Failed to load config: {exc}") from exc
        try:
            payload = json.loads(wrapper_bytes.decode("utf-8-sig"))
        except (ValueError, UnicodeError) as exc:
            raise ValueError(f"Invalid JSON: {exc}") from exc
        frozen = self._freeze(payload, path, wrapper_bytes)
        return WFAConfigData(self._runtime_shell_from_wfa_run(frozen), str(path), frozen)

    def load_configs(self, config_files: List[str]) -> List[WFAConfigData]:
        loaded: List[WFAConfigData] = []
        for config_file in config_files:
            config_data = self.load_config(config_file)
            if config_data is not None:
                loaded.append(config_data)
        return loaded

    def _freeze(self, payload: Any, path: Path, wrapper_bytes: bytes) -> FrozenWfaConfig:
        from validation_workflow.UnifiedWFAConfig_validation_workflow import validate_unified_wfa_config

        if not isinstance(payload, dict):
            raise ValueError("Config must be a JSON object")
        if not is_wfa_run_schema_version(payload.get("schema_version")):
            raise StrategyRunConfigError(CANONICAL_WFA_CONFIG_REQUIRED)
        normalized = normalize_wfa_run_config(payload, source_path=path, repo_root=self.repo_root)
        validate_unified_wfa_config(normalized)
        reference = normalized["strategy_run_path"]
        try:
            strategy_path = self._resolve_wfa_strategy_run_path(reference, str(path), repo_root=self.repo_root)
            strategy = self._load_wfa_strategy_run(strategy_path)
        except FileNotFoundError as exc:
            raise ValueError(f"strategy_run_path does not exist: {reference}") from exc
        except (json.JSONDecodeError, UnicodeError) as exc:
            raise ValueError(f"strategy_run_path contains invalid JSON: {exc}") from exc
        except OSError as exc:
            raise ValueError(f"wfa_run validation failed: {exc}") from exc
        return FrozenWfaConfig(FrozenConfigDocument(path, wrapper_bytes, config_bytes(normalized, sort_keys=False)), strategy)

    def _runtime_shell_from_wfa_run(self, frozen: FrozenWfaConfig) -> Dict[str, Any]:
        normalized_wfa = frozen.wrapper.normalized()
        strategy_path = frozen.strategy.path
        original_strategy = frozen.strategy.normalized()
        original_limits = self._dict(original_strategy.get("combo_limits"))
        source_context = {
            "strategy_path": str(strategy_path),
            "normalized_strategy_run": deepcopy(original_strategy),
            "removed_combo_guards": {key: deepcopy(original_limits[key]) for key in
                ("execution_selection", "hard_cap_combos", "window_cap_combos") if key in original_limits},
            "tradable_benchmark": deepcopy(self._dict(original_strategy.get("data")).get("tradable_benchmark")),
        }
        # The original is validated before projecting a separate WFA execution copy.
        strategy_run_config = primary_config(original_strategy) if source_context["tradable_benchmark"] is not None else deepcopy(original_strategy)
        limits = self._dict(strategy_run_config.get("combo_limits"))
        for key in ("execution_selection", "hard_cap_combos", "window_cap_combos"):
            limits.pop(key, None)
        wfa_platform = self._dict(normalized_wfa.get("platform"))

        if "allocation_search" in normalized_wfa:
            strategy_run_config, checked = prepare_wfa_allocation_search(strategy_run_config, normalized_wfa["allocation_search"])
            source_context["allocation_search"] = checked
            source_context["allocation_search_wrapper_sha256"] = frozen.wrapper.fingerprints()["source_sha256"]
            source_context["allocation_search_base_sha256"] = frozen.strategy.fingerprints()["source_sha256"]
            source_context["allocation_search_template"] = deepcopy(strategy_run_config)
        strategy_platform = deepcopy(self._dict(strategy_run_config.get("platform")))
        strategy_platform["workflow_id"] = wfa_platform["workflow_id"]
        strategy_run_config["platform"] = strategy_platform
        strategy_run_config = normalize_strategy_run_config(strategy_run_config)

        data_config = self._dict(strategy_run_config.get("data"))
        universe = self._dict(strategy_run_config.get("universe"))
        symbols = [
            str(item).strip().upper()
            for item in list(universe.get("symbols") or [])
            if str(item).strip()
        ]
        backtester_config = self._backtester_config_from_strategy_run(
            strategy_run_config, strategy_path=strategy_path
        )
        backtester_config["source_context"] = deepcopy(source_context)
        return {
            "schema_version": "wfa_run",
            "strategy_run_path": normalized_wfa["strategy_run_path"],
            "source_context": source_context,
            "platform": deepcopy(wfa_platform),
            "wfa_config": self._wfa_config_from_strategy_run(normalized_wfa),
            "dataloader": self._dataloader_config_from_strategy_run(
                data_config,
                symbols,
            ),
            "backtester": backtester_config,
            "metricstracker": resolve_metric_config(
                strategy_run_config.get("metricstracker", {}),
                source_config=strategy_run_config,
                default_enable=True,
            ),
        }

    def _load_wfa_strategy_run(self, strategy_path: Path) -> FrozenConfigDocument:
        raw_bytes = strategy_path.read_bytes()
        payload = json.loads(raw_bytes.decode("utf-8-sig"))
        if not isinstance(payload, dict):
            raise StrategyRunConfigError("strategy_run_path must point to a JSON object config")
        normalized = normalize_strategy_run_config(payload, source_path=strategy_path, repo_root=self.repo_root)
        return FrozenConfigDocument(strategy_path, raw_bytes, config_bytes(normalized, sort_keys=False))

    @staticmethod
    def _resolve_wfa_strategy_run_path(
        strategy_path: str, config_file: str, *, repo_root: Path | None = None,
    ) -> Path:
        return resolve_wfa_strategy_source(Path(config_file), strategy_path, repo_root=repo_root)

    @staticmethod
    def _wfa_config_from_strategy_run(normalized_wfa: Dict[str, Any]) -> Dict[str, Any]:
        platform = ConfigLoader._dict(normalized_wfa.get("platform"))
        optimizer = ConfigLoader._dict(normalized_wfa.get("optimizer"))
        return {
            "workflow_id": str(platform.get("workflow_id") or ""),
            "engine": normalized_wfa.get("engine") or optimizer.get("engine"),
            "windowing": deepcopy(ConfigLoader._dict(normalized_wfa.get("windowing"))),
            "optimizer": deepcopy(optimizer),
            "acceptance": deepcopy(
                ConfigLoader._dict(normalized_wfa.get("acceptance"))
            ),
            "outputs": deepcopy(ConfigLoader._dict(normalized_wfa.get("outputs"))),
        }

    @staticmethod
    def _dataloader_config_from_strategy_run(
        data_config: Dict[str, Any],
        symbols: List[str],
    ) -> Dict[str, Any]:
        return {
            "source": "multi_asset",
            "start_date": str(data_config.get("start_date") or "2020-01-01"),
            "asset_symbols": list(symbols),
            "bar_time": deepcopy(data_config["bar_time"]),
            "stream_binding": deepcopy(data_config["stream_binding"]),
        }

    @staticmethod
    def _backtester_config_from_strategy_run(
        strategy_run_config: Dict[str, Any],
        *,
        strategy_path: Path,
    ) -> Dict[str, Any]:
        return {
            "strategy_mode": "multi_asset_portfolio",
            "strategy_run_config": deepcopy(strategy_run_config),
            "strategy_config_file_path": str(strategy_path),
            "execution_plan": plan_strategy_execution(strategy_run_config),
        }

    @staticmethod
    def _dict(value: Any) -> Dict[str, Any]:
        return value if isinstance(value, dict) else {}
