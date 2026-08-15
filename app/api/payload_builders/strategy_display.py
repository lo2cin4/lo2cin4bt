from __future__ import annotations

import json
import math
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from app.api.payload_json import (
    position_side,
)
from app.api.time_context import strategy_time_summary
from backtester.StrategyRunConfig_backtester import (
    is_wfa_run_schema_version,
    normalize_strategy_run_config,
    plan_strategy_execution,
)

# Mixin attributes are supplied by AppPayloadService composition.
# mypy: disable-error-code="attr-defined"


class _StrategyDisplayMixin:
    @classmethod
    def _strategy_rule_display_overrides(cls, *configs: Any) -> Dict[str, str]:
        candidates: List[Any] = []
        for config in configs:
            if not isinstance(config, dict):
                continue
            candidates.extend(
                [
                    config.get("strategy_rules"),
                    config.get("presentation", {}).get("strategy_rules")
                    if isinstance(config.get("presentation"), dict)
                    else None,
                    config.get("display", {}).get("strategy_rules")
                    if isinstance(config.get("display"), dict)
                    else None,
                    config.get("metadata", {}).get("strategy_rules")
                    if isinstance(config.get("metadata"), dict)
                    else None,
                ]
            )
        out: Dict[str, str] = {}
        key_aliases = {
            "mode": "mode_label",
            "entry": "entry_rule",
            "exit": "exit_rule",
            "domain": "parameter_domain_label",
            "parameter_domain": "parameter_domain_label",
        }
        for candidate in candidates:
            if not isinstance(candidate, dict):
                continue
            for key, value in candidate.items():
                normalized_key = key_aliases.get(str(key), str(key))
                if normalized_key not in {
                    "mode_label",
                    "entry_rule",
                    "exit_rule",
                    "parameter_domain_label",
                    "execution_label",
                    "cost_label",
                    "risk_label",
                }:
                    continue
                if normalized_key in {"entry_rule", "exit_rule"}:
                    if isinstance(value, dict):
                        text = cls._render_rule_node(value).strip()
                    else:
                        text = str(value or "").strip()
                        if text.startswith("{") and text.endswith("}"):
                            try:
                                parsed_rule = json.loads(text)
                            except json.JSONDecodeError:
                                parsed_rule = None
                            if isinstance(parsed_rule, dict):
                                text = cls._render_rule_node(parsed_rule).strip()
                else:
                    text = str(value or "").strip()
                if text:
                    out[normalized_key] = text
        return out

    @staticmethod
    def _exact_local_timestamp_label(value: Any, timezone_label: str) -> str:
        timestamp = pd.Timestamp(value)
        if timestamp.tzinfo is None:
            raise ValueError(
                "event_timestamp display requires timezone-aware timestamps"
            )
        return timestamp.tz_convert(timezone_label).isoformat()

    @staticmethod
    def _semantic_combo_label(combo: Dict[str, Any]) -> str:
        if not isinstance(combo, dict) or not combo:
            return "Combo not recorded"
        return " | ".join(f"{key}={combo[key]}" for key in sorted(combo.keys()))

    @staticmethod
    def _semantic_combo_parts(combo: Dict[str, Any]) -> List[str]:
        if not isinstance(combo, dict) or not combo:
            return []
        preferred_order = [
            "short_ma",
            "long_ma",
            "fast_ma",
            "slow_ma",
            "entry_ma",
            "exit_ma",
            "lookback",
            "sma_period",
            "threshold",
            "vix_threshold",
            "vix_max",
            "target_weight",
        ]
        order_rank = {key: index for index, key in enumerate(preferred_order)}
        original_rank = {str(key): index for index, key in enumerate(combo.keys())}
        keys = sorted(
            [str(key) for key in combo.keys()],
            key=lambda key: (
                order_rank.get(key, len(preferred_order) + original_rank.get(key, 0)),
                original_rank.get(key, 0),
            ),
        )
        return [f"{key}={combo[key]}" for key in keys]

    @classmethod
    def _clean_strategy_id_label(cls, strategy_id: Any, params: Dict[str, Any]) -> str:
        text = str(strategy_id or "").strip()
        if not text:
            return ""
        return cls._portfolio_strategy_table_label(
            run_id=text,
            metadata={},
            config={},
            strategy_id=text,
            params=params if isinstance(params, dict) else {},
        )

    @staticmethod
    def _looks_like_internal_strategy_label(label: Any) -> bool:
        text = str(label or "").strip()
        if not text or "_" not in text:
            return False
        return bool(re.fullmatch(r"[A-Za-z0-9_-]+", text))

    def _build_backtest_label(self, backtest_id: str, combo: Dict[str, Any]) -> str:
        semantic_combo = (
            combo.get("semantic_combo", {}) if isinstance(combo, dict) else {}
        )
        strategy_display_label = (
            combo.get("strategy_display_label") if isinstance(combo, dict) else None
        )
        if (
            isinstance(strategy_display_label, str)
            and strategy_display_label.strip()
            and not strategy_display_label.startswith("Strategy ")
        ):
            if self._looks_like_internal_strategy_label(strategy_display_label):
                return self._clean_strategy_id_label(
                    strategy_display_label, semantic_combo
                )
            return strategy_display_label
        semantic_run_label = (
            combo.get("semantic_run_label") if isinstance(combo, dict) else None
        )
        if isinstance(semantic_run_label, str) and semantic_run_label.strip():
            if self._looks_like_internal_strategy_label(semantic_run_label):
                return self._clean_strategy_id_label(semantic_run_label, semantic_combo)
            return semantic_run_label
        if isinstance(semantic_combo, dict) and semantic_combo:
            return " | ".join(self._semantic_combo_parts(semantic_combo))
        strategy_id = combo.get("strategy_id") if isinstance(combo, dict) else None
        if (
            isinstance(strategy_id, str)
            and strategy_id.strip()
            and not strategy_id.startswith("_")
        ):
            if self._looks_like_internal_strategy_label(strategy_id):
                return self._clean_strategy_id_label(strategy_id, semantic_combo)
            return str(strategy_id)
        return f"Strategy {str(backtest_id)[:8]}"

    def _label_source(self, combo: Dict[str, Any]) -> str:
        if not isinstance(combo, dict) or not combo:
            return "internal_id_fallback"
        if combo.get("strategy_display_label") and not str(
            combo.get("strategy_display_label")
        ).startswith("Strategy "):
            return "strategy_display_label"
        if combo.get("semantic_run_label"):
            return "semantic_run_label"
        if combo.get("semantic_combo"):
            return "semantic_combo"
        if combo.get("strategy_id") and not str(combo.get("strategy_id")).startswith(
            "_"
        ):
            return "strategy_id"
        return "internal_id_fallback"

    @staticmethod
    def _parse_semantic_combo(raw: Any) -> Dict[str, Any]:
        if isinstance(raw, dict):
            if not raw:
                raise ValueError("WFA semantic_combo cannot be empty")
            return raw
        if isinstance(raw, str) and raw.strip():
            text = raw.strip()
            try:
                value = json.loads(text)
            except json.JSONDecodeError as exc:
                raise ValueError("WFA semantic_combo must be a JSON object") from exc
            if not isinstance(value, dict) or not value:
                raise ValueError("WFA semantic_combo must be a non-empty JSON object")
            return value
        raise ValueError("WFA semantic_combo is required")

    def _strategy_summary(self, run_id: str) -> Dict[str, Any]:
        snapshot = self._load_json(self._snapshot_path(run_id, "run_snapshot.json"), {})
        resolved = (
            snapshot.get("resolved_configs", {}) if isinstance(snapshot, dict) else {}
        )
        run_config = (
            resolved.get("run_config", {}) if isinstance(resolved, dict) else {}
        )
        run_config_ref = (
            str(run_config.get("config_path", "")).strip()
            if isinstance(run_config, dict)
            else ""
        )
        run_config_path = Path(run_config_ref) if run_config_ref else None
        source_config = (
            self._load_json(run_config_path, {})
            if run_config_path is not None and run_config_path.is_file()
            else {}
        )
        if not isinstance(source_config, dict):
            source_config = {}
        source_is_wfa_run = bool(
            is_wfa_run_schema_version(source_config.get("schema_version"))
        )
        forced_workflow_id = ""
        strategy_source_config = source_config
        strategy_source_path = run_config_path
        if source_is_wfa_run:
            wfa_platform = (
                source_config.get("platform", {})
                if isinstance(source_config.get("platform"), dict)
                else {}
            )
            forced_workflow_id = str(wfa_platform.get("workflow_id") or "").strip()
            embedded_backtester = (
                resolved.get("backtester_config", {})
                if isinstance(resolved, dict)
                else {}
            )
            if isinstance(embedded_backtester, dict):
                embedded_strategy = embedded_backtester.get("strategy_run_config")
                if isinstance(embedded_strategy, dict) and embedded_strategy:
                    strategy_source_config = embedded_strategy
                    strategy_source_path = Path("__embedded_strategy_run__.json")
        normalized_config = self._normalized_strategy_config(
            strategy_source_config,
            strategy_source_path,
        )
        platform_config = source_config.get("platform", {})
        if not isinstance(platform_config, dict):
            platform_config = {}
        dataloader_config = (
            resolved.get("dataloader_config", {}) if isinstance(resolved, dict) else {}
        )
        backtester_config = (
            resolved.get("backtester_config", {}) if isinstance(resolved, dict) else {}
        )
        contract_refs = (
            snapshot.get("contract_refs", {}) if isinstance(snapshot, dict) else {}
        )
        strategy_ref = (
            contract_refs.get("strategy_contract", {})
            if isinstance(contract_refs, dict)
            else {}
        )
        strategy_ref_path = (
            str(strategy_ref.get("path", "")).strip()
            if isinstance(strategy_ref, dict)
            else ""
        )
        strategy_path = Path(strategy_ref_path) if strategy_ref_path else None
        if strategy_path is None or not strategy_path.is_file():
            raw_path = (
                backtester_config.get("strategy_contract_path")
                if isinstance(backtester_config, dict)
                else None
            )
            if isinstance(raw_path, str) and raw_path.strip():
                candidate = self.repo_root / raw_path
                if candidate.is_file():
                    strategy_path = candidate
        strategy = (
            self._load_json(strategy_path, {})
            if strategy_path is not None and strategy_path.is_file()
            else {}
        )
        if not isinstance(strategy, dict):
            strategy = {}
        data_context = strategy.get("data_context", {})
        if not isinstance(data_context, dict):
            data_context = {}
        trading_params = (
            backtester_config.get("trading_params", {})
            if isinstance(backtester_config, dict)
            else {}
        )
        if not isinstance(trading_params, dict):
            trading_params = {}
        parameter_domains = strategy.get("parameter_domains", {})
        source = (
            str(dataloader_config.get("source", "")).strip()
            if isinstance(dataloader_config, dict)
            else ""
        )
        yfinance_config = (
            dataloader_config.get("yfinance_config", {})
            if isinstance(dataloader_config, dict)
            else {}
        )
        asset_label = (
            str(data_context.get("primary_instrument") or "").strip()
            or (
                str(yfinance_config.get("symbol") or "").strip()
                if isinstance(yfinance_config, dict)
                else ""
            )
            or ("Dataset" if source and source.lower() != "yfinance" else "")
        )
        time_display = strategy_time_summary(data_context)
        frequency_label = time_display["frequency_label"]
        period_label = self._render_period_label(dataloader_config)
        transaction_cost = trading_params.get("transaction_cost")
        slippage = trading_params.get("slippage")
        trade_delay = trading_params.get("trade_delay")
        trade_price = trading_params.get("trade_price")
        strategy_platform_config = (
            strategy_source_config.get("platform", {})
            if isinstance(strategy_source_config, dict)
            else {}
        )
        if not isinstance(strategy_platform_config, dict):
            strategy_platform_config = {}
        strategy_mode_id = str(
            strategy_platform_config.get("strategy_mode_id")
            or platform_config.get("strategy_mode_id")
            or platform_config.get("product_mode_id")
            or ""
        ).strip()
        workflow_id = str(platform_config.get("workflow_id") or "").strip()
        if forced_workflow_id:
            workflow_id = forced_workflow_id
        if not workflow_id:
            workflow_id = self._infer_workflow_id(
                run_config_path=run_config_path,
                source_config=source_config,
                parameter_domains=parameter_domains,
            )
        mode_label = self._render_strategy_mode_label(
            strategy=strategy,
            backtester_config=backtester_config,
            parameter_domains=parameter_domains,
            strategy_mode_id=strategy_mode_id,
        )
        summary = {
            "strategy_id": strategy.get("strategy_id"),
            "name": (
                strategy.get("name")
                or strategy.get("strategy_id")
                or (strategy_path.stem if strategy_path is not None else "")
            ),
            "description": strategy.get("description"),
            "strategy_contract_path": (
                str(strategy_path)
                if strategy_path is not None and strategy_path.is_file()
                else ""
            ),
            "asset_label": asset_label,
            "period_label": period_label,
            "frequency_label": frequency_label,
            "calendar_label": time_display["calendar_id"],
            "timezone_label": time_display["timezone"],
            "strategy_mode_id": strategy_mode_id,
            "mode_label": mode_label,
            "workflow_id": workflow_id,
            "workflow_label": self._workflow_label(workflow_id),
            "execution_label": self._render_execution_label(trade_delay, trade_price),
            "cost_label": self._render_cost_label(transaction_cost, slippage),
            "entry_rule": self._render_rule_node(strategy.get("entry")),
            "exit_rule": self._render_rule_node(strategy.get("exit")),
            "parameter_domains": parameter_domains
            if isinstance(parameter_domains, dict)
            else {},
            "parameter_domain_label": self._render_parameter_domains(parameter_domains),
            "mode_registry_path": str(self._mode_registry_path()),
            "available_mode_labels": self._strategy_mode_labels(status="planned"),
            "source": "strategy_contract",
        }
        if normalized_config:
            summary = self._apply_normalized_strategy_summary(
                summary, normalized_config
            )
        raw_display_rules = self._strategy_rule_display_overrides(
            strategy_source_config
        )
        raw_parameter_domains = (
            strategy_source_config.get("parameter_domains", {})
            if isinstance(strategy_source_config, dict)
            else {}
        )
        if raw_display_rules:
            if not str(summary.get("mode_label") or "").strip():
                summary["mode_label"] = raw_display_rules.get("mode_label", "")
            if not str(summary.get("entry_rule") or "").strip():
                summary["entry_rule"] = raw_display_rules.get("entry_rule", "")
            if not str(summary.get("exit_rule") or "").strip():
                summary["exit_rule"] = raw_display_rules.get("exit_rule", "")
            if not str(summary.get("parameter_domain_label") or "").strip():
                summary["parameter_domain_label"] = raw_display_rules.get(
                    "parameter_domain_label", ""
                )
        if not isinstance(summary.get("parameter_domains"), dict) or not summary.get(
            "parameter_domains"
        ):
            if isinstance(raw_parameter_domains, dict) and raw_parameter_domains:
                summary["parameter_domains"] = raw_parameter_domains
                if not str(summary.get("parameter_domain_label") or "").strip():
                    summary["parameter_domain_label"] = self._render_parameter_domains(
                        raw_parameter_domains
                    )
        if forced_workflow_id:
            summary["workflow_id"] = forced_workflow_id
            summary["workflow_label"] = self._workflow_label(forced_workflow_id)
        return summary

    def _normalized_strategy_config(
        self,
        source_config: Any,
        source_path: Optional[Path],
    ) -> Dict[str, Any]:
        if not isinstance(source_config, dict) or not source_config:
            return {}
        return normalize_strategy_run_config(
            source_config,
            source_path=(
                source_path
                if source_path is not None and source_path.is_file()
                else None
            ),
            repo_root=self.repo_root,
        )

    def _apply_normalized_strategy_summary(
        self,
        summary: Dict[str, Any],
        normalized: Dict[str, Any],
    ) -> Dict[str, Any]:
        out = dict(summary)
        platform = (
            normalized.get("platform", {})
            if isinstance(normalized.get("platform"), dict)
            else {}
        )
        data = (
            normalized.get("data", {})
            if isinstance(normalized.get("data"), dict)
            else {}
        )
        universe = (
            normalized.get("universe", {})
            if isinstance(normalized.get("universe"), dict)
            else {}
        )
        signals = (
            normalized.get("signals", {})
            if isinstance(normalized.get("signals"), dict)
            else {}
        )
        selection = (
            normalized.get("selection", {})
            if isinstance(normalized.get("selection"), dict)
            else {}
        )
        allocation = (
            normalized.get("allocation", {})
            if isinstance(normalized.get("allocation"), dict)
            else {}
        )
        rebalance = (
            normalized.get("rebalance", {})
            if isinstance(normalized.get("rebalance"), dict)
            else {}
        )
        fill_model = (
            normalized.get("fill_model", {})
            if isinstance(normalized.get("fill_model"), dict)
            else {}
        )
        if not fill_model:
            fill_model = (
                normalized.get("execution", {})
                if isinstance(normalized.get("execution"), dict)
                else {}
            )
        risk = (
            normalized.get("risk", {})
            if isinstance(normalized.get("risk"), dict)
            else {}
        )
        metadata = (
            normalized.get("metadata", {})
            if isinstance(normalized.get("metadata"), dict)
            else {}
        )
        parameter_domains = (
            normalized.get("parameter_domains", {})
            if isinstance(normalized.get("parameter_domains"), dict)
            else {}
        )
        display_rules = self._strategy_rule_display_overrides(normalized)
        symbols = [
            str(item).strip().upper()
            for item in universe.get("symbols", [])
            if str(item).strip()
        ]
        strategy_mode_id = str(
            platform.get("strategy_mode_id") or out.get("strategy_mode_id") or ""
        ).strip()
        strategy_profile_id = str(
            platform.get("strategy_profile_id") or out.get("strategy_profile_id") or ""
        ).strip()
        strategy_preset_id = str(
            platform.get("strategy_preset_id") or out.get("strategy_preset_id") or ""
        ).strip()
        workflow_id = str(
            platform.get("workflow_id") or out.get("workflow_id") or ""
        ).strip()
        cost = (
            fill_model.get("cost", {})
            if isinstance(fill_model.get("cost"), dict)
            else {}
        )
        benchmark = data.get("benchmark")
        if isinstance(benchmark, dict):
            benchmark_label = benchmark.get("label") or benchmark.get("symbol") or ""
        else:
            benchmark_label = str(benchmark or "")
        time_display = strategy_time_summary(data)

        out.update(
            {
                "strategy_id": metadata.get("strategy_id") or out.get("strategy_id"),
                "asset_label": ", ".join(symbols)
                if symbols
                else out.get("asset_label", ""),
                "frequency_label": time_display["frequency_label"],
                "decision_frequency_label": time_display["decision_frequency_label"],
                "calendar_label": time_display["calendar_id"],
                "timezone_label": time_display["timezone"],
                "execution_stream_id": time_display.get("execution_stream_id"),
                "execution_bar_spec": time_display.get("execution_bar_spec"),
                "decision_stream_id": time_display.get("decision_stream_id"),
                "decision_bar_spec": time_display.get("decision_bar_spec"),
                "time_context": time_display["time_context"],
                "strategy_mode_id": strategy_mode_id,
                "strategy_profile_id": strategy_profile_id,
                "strategy_preset_id": strategy_preset_id,
                "mode_label": display_rules.get("mode_label")
                or self._render_strategy_identity_label(
                    strategy_profile_id=strategy_profile_id,
                    strategy_preset_id=strategy_preset_id,
                    strategy_mode_id=strategy_mode_id,
                )
                or out.get("mode_label", ""),
                "workflow_id": workflow_id,
                "workflow_label": self._workflow_label(workflow_id),
                "execution_label": self._render_normalized_execution_label(fill_model)
                or out.get("execution_label", ""),
                "cost_label": self._render_cost_label(
                    cost.get("transaction_cost"),
                    cost.get("slippage"),
                ),
                "entry_rule": display_rules.get("entry_rule")
                or self._render_normalized_entry_rule(signals, selection, rebalance),
                "exit_rule": display_rules.get("exit_rule")
                or self._render_normalized_exit_rule(signals, rebalance, allocation),
                "parameter_domains": parameter_domains,
                "parameter_domain_label": display_rules.get("parameter_domain_label")
                or self._render_parameter_domains(parameter_domains),
                "benchmark_label": benchmark_label,
                "risk_label": self._render_risk_label(risk),
                "source": "strategy_run",
            }
        )
        out["execution_plan"] = plan_strategy_execution(normalized)
        return out

    def _mode_registry_path(self) -> Path:
        return (
            self.repo_root
            / "backtester"
            / "contracts"
            / "strategy"
            / "mode-registry-v1.json"
        )

    @staticmethod
    def _workflow_label(workflow_id: str) -> str:
        labels = {
            "single_backtest": "Single backtest",
            "parameter_matrix": "Parameter matrix",
            "walk_forward_analysis": "Validation workflow (WFA)",
            "rolling_validation": "Validation workflow (rolling)",
            "statanalyser": "Stat analyser",
        }
        workflow = str(workflow_id or "").strip()
        return labels.get(
            workflow, workflow.replace("_", " ").title() if workflow else ""
        )

    @staticmethod
    def _infer_workflow_id(
        *,
        run_config_path: Optional[Path],
        source_config: Any,
        parameter_domains: Any,
    ) -> str:
        del run_config_path, parameter_domains
        platform = (
            source_config.get("platform", {}) if isinstance(source_config, dict) else {}
        )
        if isinstance(platform, dict):
            workflow_id = str(platform.get("workflow_id") or "").strip()
            if workflow_id:
                return workflow_id
        return "single_backtest"

    def _strategy_mode_labels(self, *, status: str) -> List[str]:
        registry = self._load_json(self._mode_registry_path(), {})
        modes = registry.get("modes", []) if isinstance(registry, dict) else []
        labels: List[str] = []
        for mode in modes:
            if not isinstance(mode, dict):
                continue
            if str(mode.get("status", "")).strip().lower() != status:
                continue
            label = str(mode.get("label", "")).strip()
            if label:
                labels.append(label)
        return labels

    def _strategy_mode_label(self, mode_id: str) -> str:
        if not mode_id:
            return ""
        registry = self._load_json(self._mode_registry_path(), {})
        modes = registry.get("modes", []) if isinstance(registry, dict) else []
        for mode in modes:
            if not isinstance(mode, dict):
                continue
            if str(mode.get("id", "")).strip() == mode_id:
                return str(mode.get("label", "")).strip()
        return mode_id.replace("_", " ").title()

    def _strategy_preset_label(self, preset_id: str) -> str:
        if not preset_id:
            return ""
        registry = self._load_json(self._mode_registry_path(), {})
        presets = (
            registry.get("strategy_presets", []) if isinstance(registry, dict) else []
        )
        for preset in presets:
            if not isinstance(preset, dict):
                continue
            if str(preset.get("id", "")).strip() == preset_id:
                return self._humanize_strategy_tokens(str(preset_id).split("_"))
        return preset_id.replace("_", " ").title()

    def _render_strategy_identity_label(
        self,
        *,
        strategy_profile_id: str = "",
        strategy_preset_id: str = "",
        strategy_mode_id: str = "",
    ) -> str:
        if strategy_profile_id:
            return self._strategy_profile_label(strategy_profile_id)
        if strategy_preset_id:
            return self._strategy_preset_label(strategy_preset_id)
        return self._strategy_mode_label(strategy_mode_id)

    @classmethod
    def _render_strategy_identity_label_static(
        cls,
        *,
        strategy_profile_id: str = "",
        strategy_preset_id: str = "",
        strategy_mode_id: str = "",
    ) -> str:
        if strategy_profile_id:
            return cls._humanize_strategy_tokens(strategy_profile_id.split("_"))
        if strategy_preset_id:
            return cls._humanize_strategy_tokens(strategy_preset_id.split("_"))
        if strategy_mode_id:
            return cls._humanize_strategy_tokens(strategy_mode_id.split("_"))
        return ""

    @staticmethod
    def _render_period_label(dataloader_config: Any) -> str:
        if not isinstance(dataloader_config, dict):
            return ""
        start = str(dataloader_config.get("start_date") or "").strip()
        end = str(dataloader_config.get("end_date") or "").strip()
        if start and end:
            return f"{start} -> {end}"
        if start:
            return f"{start} -> latest available"
        if end:
            return f"through {end}"
        return ""

    def _render_strategy_mode_label(
        self,
        *,
        strategy: Dict[str, Any],
        backtester_config: Any,
        parameter_domains: Any,
        strategy_mode_id: str = "",
    ) -> str:
        platform = (
            strategy.get("platform", {})
            if isinstance(strategy.get("platform"), dict)
            else {}
        )
        explicit_label = self._render_strategy_identity_label(
            strategy_profile_id=str(platform.get("strategy_profile_id") or "").strip(),
            strategy_preset_id=str(platform.get("strategy_preset_id") or "").strip(),
            strategy_mode_id=strategy_mode_id,
        )
        if explicit_label:
            return explicit_label
        if isinstance(parameter_domains, dict) and parameter_domains:
            return "Selection Timing Portfolio"
        strategy_mode = (
            str(backtester_config.get("strategy_mode") or "").strip()
            if isinstance(backtester_config, dict)
            else ""
        )
        return (
            f"{strategy_mode} semantic backtest"
            if strategy_mode
            else "Semantic backtest"
        )

    @classmethod
    def _render_execution_label(cls, trade_delay: Any, trade_price: Any) -> str:
        price = str(trade_price or "").strip() or "configured price"
        delay = cls._as_float(trade_delay)
        if math.isnan(delay):
            return f"Execute at {price}"
        if delay == 0:
            timing = "signal bar"
        elif delay == 1:
            timing = "next bar after signal"
        else:
            timing = (
                f"{int(delay)} bars after signal"
                if delay.is_integer()
                else f"{delay:g} bars after signal"
            )
        return f"{timing} at {price}"

    @staticmethod
    def _render_normalized_execution_label(execution: Any) -> str:
        if not isinstance(execution, dict):
            return ""
        timing = str(execution.get("timing") or "").strip()
        price = str(
            execution.get("price") or execution.get("entry_price") or ""
        ).strip()
        if timing and price:
            return f"{timing.replace('_', ' ')} at {price.replace('_', ' ')}"
        if timing:
            return timing.replace("_", " ")
        if price:
            return f"Execute at {price.replace('_', ' ')}"
        return ""

    @classmethod
    def _render_cost_label(cls, transaction_cost: Any, slippage: Any) -> str:
        cost = cls._as_float(transaction_cost)
        slip = cls._as_float(slippage)
        parts: List[str] = []
        if not math.isnan(cost):
            parts.append(f"transaction cost {cost:.4g}")
        if not math.isnan(slip):
            parts.append(f"slippage {slip:.4g}")
        return "; ".join(parts)

    @classmethod
    def _render_rule_node(cls, node: Any) -> str:
        if not isinstance(node, dict):
            return str(node) if node is not None else ""
        op = str(node.get("op", "") or "").strip()
        if op in {"and", "or"}:
            rows = [
                cls._render_rule_node(item)
                for item in node.get("nodes", [])
                if item is not None
            ]
            rows = [item for item in rows if item]
            joiner = " AND " if op == "and" else " OR "
            return f"({joiner.join(rows)})" if rows else op.upper()
        left = node.get("left")
        if left is None and "field" in node:
            left = node.get("field")
        right = node.get("right")
        if right is None and "right_field" in node:
            right = node.get("right_field")
        if op in {"lt", "lte", "gt", "gte", "eq", "neq"}:
            symbols = {
                "lt": "<",
                "lte": "<=",
                "gt": ">",
                "gte": ">=",
                "eq": "=",
                "neq": "!=",
            }
            return f"{cls._render_operand(left)} {symbols[op]} {cls._render_operand(right)}"
        if op in {"cross_up", "cross_down", "crosses_above", "crosses_below"}:
            verb = (
                "crosses above"
                if op in {"cross_up", "crosses_above"}
                else "crosses below"
            )
            return f"{cls._render_operand(left)} {verb} {cls._render_operand(right)}"
        if op == "timer_bars":
            return f"hold for {cls._render_operand(node.get('value'))} bars"
        return json.dumps(node, ensure_ascii=False, sort_keys=True)

    @classmethod
    def _render_normalized_entry_rule(
        cls, signals: Any, selection: Any, rebalance: Any
    ) -> str:
        if (
            isinstance(signals, dict)
            and isinstance(signals.get("entry"), dict)
            and signals.get("entry")
        ):
            rendered = cls._render_rule_node(signals.get("entry"))
            side = str(signals.get("side") or "").replace("_", " ").strip()
            if side:
                return f"{side} entry on {rendered}"
            return rendered
        if isinstance(selection, dict) and selection:
            pieces: List[str] = []
            eligible = selection.get("eligible")
            if eligible:
                pieces.append(f"eligible: {cls._render_rule_node(eligible)}")
            rank_by = selection.get("rank_by")
            top_n = selection.get("top_n")
            if rank_by or top_n:
                pieces.append(f"select top {top_n or '-'} by {rank_by or '-'}")
            return "; ".join(pieces)
        if isinstance(rebalance, dict) and isinstance(rebalance.get("trigger"), dict):
            op = rebalance["trigger"].get("op")
            if op:
                return f"Rebalance on {op}"
        return ""

    @classmethod
    def _render_normalized_exit_rule(
        cls, signals: Any, rebalance: Any, allocation: Any
    ) -> str:
        if (
            isinstance(signals, dict)
            and isinstance(signals.get("exit"), dict)
            and signals.get("exit")
        ):
            return cls._render_rule_node(signals.get("exit"))
        if isinstance(rebalance, dict) and rebalance:
            return "Replaced or resized at next rebalance"
        if isinstance(allocation, dict) and allocation.get("method"):
            return f"Target allocation by {allocation.get('method')}"
        return ""

    @staticmethod
    def _render_risk_label(risk: Any) -> str:
        if not isinstance(risk, dict) or not risk:
            return ""
        pieces: List[str] = []
        if risk.get("max_positions") is not None:
            pieces.append(f"max positions {risk.get('max_positions')}")
        if risk.get("max_gross_exposure") is not None:
            pieces.append(f"max gross {risk.get('max_gross_exposure')}")
        if risk.get("long_short"):
            pieces.append(str(risk.get("long_short")).replace("_", " "))
        return "; ".join(pieces)

    @classmethod
    def _render_operand(cls, value: Any) -> str:
        if isinstance(value, dict):
            if "field" in value:
                return str(value.get("field"))
            if "param_ref" in value:
                return f"${value.get('param_ref')}"
            if "feature" in value:
                source = str(value.get("source", "") or "").strip()
                params = value.get("params", {})
                if isinstance(params, dict) and params:
                    rendered_params = ", ".join(
                        f"{key}={cls._render_operand(param_value)}"
                        for key, param_value in sorted(params.items())
                    )
                    if source:
                        return f"{value.get('feature')}({source}, {rendered_params})"
                    return f"{value.get('feature')}({rendered_params})"
                return str(value.get("feature"))
            return json.dumps(value, ensure_ascii=False, sort_keys=True)
        return str(value)

    @staticmethod
    def _position_side(position_size: Any) -> str:
        return position_side(position_size)
