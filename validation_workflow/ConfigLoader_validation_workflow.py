"""Canonical WFA run config loader.

The public input is always a ``wfa_run`` config referencing one canonical
``strategy_run``. This loader resolves that reference and prepares the thin
runtime packet consumed by the unified validation workflow.
"""

from __future__ import annotations

from copy import deepcopy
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
    validate_repo_relative_json_path,
)
from backtester.PerpetualBenchmark_backtester import primary_config
from metricstracker.MetricConfig_metricstracker import resolve_metric_config
from utils import show_error


class WFAConfigData:
    """Resolved runtime packet for one canonical validation workflow."""

    def __init__(self, config_dict: Dict[str, Any], file_path: str):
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

    def __init__(self) -> None:
        self.last_error: Optional[str] = None

    def load_config(self, config_file: str) -> Optional[WFAConfigData]:
        self.last_error = None
        try:
            path = Path(config_file)
            with path.open("r", encoding="utf-8-sig") as handle:
                payload = json.load(handle)
            if not isinstance(payload, dict) or not is_wfa_run_schema_version(
                payload.get("schema_version")
            ):
                raise StrategyRunConfigError(
                    "Validation workflow requires a canonical wfa_run config"
                )
            runtime_packet = self._runtime_shell_from_wfa_run(payload, str(path))
            return WFAConfigData(runtime_packet, str(path))
        except (
            OSError,
            json.JSONDecodeError,
            StrategyRunConfigError,
            ValueError,
        ) as exc:
            self.last_error = str(exc)
            show_error("VALIDATION_WORKFLOW", f"Unable to load config: {exc}")
            return None

    def load_configs(self, config_files: List[str]) -> List[WFAConfigData]:
        loaded: List[WFAConfigData] = []
        for config_file in config_files:
            config_data = self.load_config(config_file)
            if config_data is not None:
                loaded.append(config_data)
        return loaded

    def _runtime_shell_from_wfa_run(
        self,
        config_dict: Dict[str, Any],
        config_file: str,
    ) -> Dict[str, Any]:
        normalized_wfa = normalize_wfa_run_config(
            config_dict,
            source_path=Path(config_file),
        )
        from validation_workflow.UnifiedWFAConfig_validation_workflow import validate_unified_wfa_config
        validate_unified_wfa_config(normalized_wfa)
        strategy_path = self._resolve_wfa_strategy_run_path(
            str(normalized_wfa.get("strategy_run_path") or ""),
            config_file,
        )
        original_strategy = self._load_wfa_strategy_run(strategy_path)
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
            source_context["allocation_search_wrapper_sha256"] = hashlib.sha256(Path(config_file).read_bytes()).hexdigest()
            source_context["allocation_search_base_sha256"] = hashlib.sha256(strategy_path.read_bytes()).hexdigest()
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

    def _load_wfa_strategy_run(
        self,
        strategy_path: Path,
    ) -> Dict[str, Any]:
        with strategy_path.open("r", encoding="utf-8-sig") as handle:
            payload = json.load(handle)
        if not isinstance(payload, dict):
            raise StrategyRunConfigError(
                "Referenced strategy_run must be a JSON object"
            )
        return normalize_strategy_run_config(payload, source_path=strategy_path)

    @staticmethod
    def _resolve_wfa_strategy_run_path(strategy_path: str, config_file: str) -> Path:
        validate_repo_relative_json_path(strategy_path, field_name="strategy_run_path")
        config_parent = Path(config_file).resolve().parent
        candidates = [config_parent / strategy_path]
        if "/" in strategy_path.replace("\\", "/"):
            for parent in [config_parent, *config_parent.parents]:
                if (parent / "workspace").exists() or (parent / "backtester").exists():
                    candidates.append(parent / strategy_path)
        candidates.append(Path.cwd() / strategy_path)
        for candidate in candidates:
            if candidate.exists():
                return candidate.resolve()
        raise FileNotFoundError(
            f"Referenced strategy_run does not exist: {strategy_path}"
        )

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
