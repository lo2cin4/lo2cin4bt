from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
from runtime_contracts.timeframe_contracts import validate_bar_time_contract

from backtester.StrategyRunConfig_backtester import (
    is_strategy_run_schema_version,
    is_wfa_run_schema_version,
    normalize_strategy_run_config,
)
from utils.path_resolver import (
    resolve_input_path,
)

from .module_identity import VALIDATION_WORKFLOW_CANONICAL, module_matches
from .runtime_support import (
    _audit_reader_cls,
    _constituents_validator_api,
)
from .run_orchestration import _RunOrchestrationMixin


# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


class _DataLineageMixin:
    def _lineage_raw_config_with_embedded_strategy_run(
        self,
        raw_config: Dict[str, Any],
        config_file: Path,
    ) -> Dict[str, Any]:
        is_wfa_run = bool(is_wfa_run_schema_version(raw_config.get("schema_version")))
        if not is_wfa_run:
            return raw_config
        lineage_config = copy.deepcopy(raw_config)
        strategy_run_config = self._lineage_resolve_embedded_strategy_run(
            raw_config, config_file
        )
        if not isinstance(strategy_run_config, dict) or not strategy_run_config:
            return lineage_config
        lineage_config["strategy_run_config"] = copy.deepcopy(strategy_run_config)
        for key in ("universe", "data", "fill_model"):
            value = strategy_run_config.get(key)
            if isinstance(value, dict):
                lineage_config[key] = copy.deepcopy(value)
        computed_fields = strategy_run_config.get("computed_fields")
        if isinstance(computed_fields, list):
            lineage_config["computed_fields"] = copy.deepcopy(computed_fields)
        return lineage_config

    def _lineage_resolve_embedded_strategy_run(
        self,
        raw_config: Dict[str, Any],
        config_file: Path,
    ) -> Dict[str, Any]:
        strategy_run_path = self._workflow_strategy_run_path(
            raw_config, config_file=config_file
        )
        if not strategy_run_path:
            return {}
        resolved = self._resolve_optional_config_path(
            strategy_run_path, config_file=config_file
        )
        if resolved is None or not resolved.exists():
            raise FileNotFoundError(
                f"WFA strategy_run_path does not exist: {strategy_run_path}"
            )
        try:
            payload = json.loads(resolved.read_text(encoding="utf-8-sig"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError(
                f"Unable to read WFA strategy config {resolved}: {exc}"
            ) from exc
        return self._lineage_normalize_strategy_config(
            payload,
            resolved,
        )

    def _lineage_normalize_strategy_config(
        self,
        payload: Dict[str, Any],
        source_path: Path,
    ) -> Dict[str, Any]:
        if not isinstance(payload, dict):
            raise ValueError(
                f"Strategy config {source_path} must contain a JSON object"
            )
        return normalize_strategy_run_config(
            payload,
            source_path=source_path,
            repo_root=self.repo_root,
        )

    def _build_dataloader_health(
        self,
        *,
        run_id: str,
        dataloader_config: Dict[str, Any],
        data: pd.DataFrame,
        primary_artifact: Optional[Path],
    ) -> Dict[str, Any]:
        total_cells = int(data.shape[0] * data.shape[1]) if not data.empty else 0
        missing_ratio = (
            float(data.isna().sum().sum() / total_cells) if total_cells else None
        )
        source_list = self._source_list_from_config(dataloader_config)
        audit_reader = _audit_reader_cls()
        quality = (
            audit_reader.summarize_quality(primary_artifact) if primary_artifact else {}
        )
        audit_meta = (
            audit_reader.load_metadata(primary_artifact) if primary_artifact else {}
        )
        audit_available = bool(
            primary_artifact and quality.get("audit_available") is True
        )
        return {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-dataloader-health-v1",
            "run_id": run_id,
            "source_list": source_list,
            "primary_source": source_list[0]["source_id"] if source_list else "unknown",
            "missing_ratio": missing_ratio,
            "audit_available": audit_available,
            "fill_ratio": (float(quality["fill_ratio"]) if audit_available else None),
            "stale_ratio": (float(quality["stale_ratio"]) if audit_available else None),
            "max_age_bars": (int(quality["max_age_bars"]) if audit_available else None),
            "join_mode": "mixed" if len(source_list) > 1 else "primary",
            "calendar_id": str(
                self._dict_or_empty(
                    self._dict_or_empty(dataloader_config.get("bar_time")).get(
                        "session_model"
                    )
                ).get("calendar_id")
                or ""
            ),
            "source_audit_id": audit_meta.get("source_audit_id"),
            "warnings": list(quality.get("warnings", [])),
            "errors": [],
        }

    def _write_data_lineage_manifest(
        self,
        *,
        run_id: str,
        module: str,
        dataloader_config: Dict[str, Any],
        data: pd.DataFrame,
        raw_config: Dict[str, Any],
        primary_artifact: Optional[Path],
        dataloader_health: Optional[Dict[str, Any]] = None,
        wfa_results: Optional[Dict[str, Any]] = None,
        wfa_engine: Any = None,
    ) -> Dict[str, Any]:
        consumed_data_snapshot = self._write_consumed_data_snapshot(run_id, data)
        manifest = self._build_data_lineage_manifest(
            run_id=run_id,
            module=module,
            dataloader_config=dataloader_config,
            data=data,
            raw_config=raw_config,
            primary_artifact=primary_artifact,
            dataloader_health=dataloader_health or {},
            wfa_results=wfa_results,
            wfa_engine=wfa_engine,
            consumed_data_snapshot=consumed_data_snapshot,
        )
        self.registry.write_snapshot_file(
            run_id, "data_lineage_manifest.json", manifest
        )
        return manifest

    def _build_data_lineage_manifest(
        self,
        *,
        run_id: str,
        module: str,
        dataloader_config: Dict[str, Any],
        data: pd.DataFrame,
        raw_config: Dict[str, Any],
        primary_artifact: Optional[Path],
        dataloader_health: Dict[str, Any],
        wfa_results: Optional[Dict[str, Any]] = None,
        wfa_engine: Any = None,
        consumed_data_snapshot: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        data_range = self._lineage_data_range(data)
        input_sources = self._lineage_input_sources(
            dataloader_config=dataloader_config,
            raw_config=raw_config,
            data=data,
        )
        input_sources = self._lineage_sources_with_consumed_snapshot(
            input_sources,
            consumed_data_snapshot,
        )
        windows = (
            self._lineage_wfa_windows(wfa_results=wfa_results, wfa_engine=wfa_engine)
            if module_matches(module, VALIDATION_WORKFLOW_CANONICAL)
            else []
        )
        universe_provenance = self._lineage_universe_provenance(
            dataloader_config=dataloader_config,
            raw_config=raw_config,
            windows=windows,
        )
        windows = self._lineage_windows_with_universe_provenance(
            windows,
            universe_provenance,
        )
        if not input_sources or all(
            source.get("source_type") == "unknown" for source in input_sources
        ):
            lineage_status = "unknown"
        else:
            lineage_status = "partial"
        coverage_level = self._lineage_coverage_level(module, raw_config, windows)

        transformations = self._lineage_transformations(
            module, raw_config, dataloader_config
        )
        factor_feature_audit = self._lineage_factor_feature_audit(raw_config)
        audit = self._lineage_audit(data, dataloader_health)
        warnings = list(audit.get("warnings", []))
        warnings.extend(str(item) for item in universe_provenance.get("warnings", []))
        warnings.extend(str(item) for item in factor_feature_audit.get("warnings", []))
        unknown_claims = self._lineage_unknown_claims(
            input_sources=input_sources,
            module=module,
            windows=windows,
            raw_config=raw_config,
            universe_provenance=universe_provenance,
            factor_feature_audit=factor_feature_audit,
        )
        if lineage_status != "complete":
            warnings.append(
                f"Lineage status is {lineage_status}; unknown claims require manual review."
            )
        validity_flags = {
            "point_in_time_known": bool(
                universe_provenance.get("point_in_time_constituents")
            ),
            "survivorship_known": universe_provenance.get("survivorship_bias_risk")
            == "low",
            "corporate_actions_known": self._lineage_corporate_actions_known(
                raw_config
            ),
            "feature_lag_verified": bool(
                factor_feature_audit.get("feature_lag_verified")
            ),
            "lookahead_guard_verified": bool(
                factor_feature_audit.get("lookahead_guard_verified")
            ),
        }
        audit["warnings"] = warnings
        return {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-data-lineage-manifest-v1",
            "run_id": run_id,
            "module": module,
            "generated_at": self._now_iso(),
            "lineage_status": lineage_status,
            "coverage_level": coverage_level,
            "config": self._lineage_config_refs(
                run_id=run_id,
                raw_config=raw_config,
                dataloader_config=dataloader_config,
            ),
            "input_sources": input_sources,
            "consumed_data_snapshot": consumed_data_snapshot
            or self._empty_consumed_data_snapshot(),
            "universe_provenance": universe_provenance,
            "factor_feature_audit": factor_feature_audit,
            "transformations": transformations,
            "audit": audit,
            "validity_flags": validity_flags,
            "lineage_claims": {
                "proven": self._lineage_proven_claims(
                    input_sources=input_sources,
                    primary_artifact=primary_artifact,
                    windows=windows,
                ),
                "inferred": self._lineage_inferred_claims(input_sources, data_range),
                "unknown": unknown_claims,
            },
            "linked_artifacts": self._lineage_linked_artifacts(
                run_id=run_id,
                primary_artifact=primary_artifact,
            ),
            "windows": windows,
            "derived_from_artifacts": self._lineage_derived_from_artifacts(
                module=module,
                primary_artifact=primary_artifact,
            ),
        }

    def _write_consumed_data_snapshot(
        self, run_id: str, data: pd.DataFrame
    ) -> Dict[str, Any]:
        snapshot = self._empty_consumed_data_snapshot()
        if not isinstance(data, pd.DataFrame) or data.empty:
            return snapshot
        paths = self.registry.build_run_paths(run_id)
        snapshot_dir = paths["snapshot_dir"]
        snapshot_dir.mkdir(parents=True, exist_ok=True)
        parquet_path = snapshot_dir / "consumed_market_data.parquet"
        data.to_parquet(parquet_path, index=False)
        path = parquet_path
        fmt = "parquet"
        return {
            "schema_version": "consumed_data_snapshot.v1",
            "status": "captured",
            "path": self._lineage_display_path(path),
            "format": fmt,
            "content_hash": self._hash_file(path),
            "row_count": int(len(data)),
            "column_list": [str(column) for column in data.columns],
        }

    @staticmethod
    def _empty_consumed_data_snapshot() -> Dict[str, Any]:
        return {
            "schema_version": "consumed_data_snapshot.v1",
            "status": "not_captured",
            "path": None,
            "format": None,
            "content_hash": None,
            "row_count": 0,
            "column_list": [],
        }

    @staticmethod
    def _lineage_sources_with_consumed_snapshot(
        input_sources: List[Dict[str, Any]],
        consumed_data_snapshot: Optional[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        if not isinstance(consumed_data_snapshot, dict):
            return input_sources
        if consumed_data_snapshot.get("status") != "captured":
            return input_sources
        content_hash = consumed_data_snapshot.get("content_hash")
        path = consumed_data_snapshot.get("path")
        updated: List[Dict[str, Any]] = []
        for source in input_sources:
            row = dict(source)
            if row.get("source_type") in {"provider", "generated"}:
                row["content_hash"] = content_hash
                row["cache"] = {
                    "path": path,
                    "content_hash": content_hash,
                    "status": "captured",
                }
                row["notes"] = [
                    note
                    for note in row.get("notes", [])
                    if "not snapshotted" not in str(note).lower()
                    and "did not expose a content snapshot" not in str(note).lower()
                ]
            updated.append(row)
        return updated

    def _finalize_data_lineage_manifest_links(
        self,
        run_id: str,
        manifest: Dict[str, Any],
    ) -> Dict[str, Any]:
        updated = copy.deepcopy(manifest)
        existing = {
            item.get("artifact_type"): item
            for item in updated.get("linked_artifacts", [])
            if isinstance(item, dict)
        }
        package_path = self.registry.build_run_paths(run_id)["result_package"]
        existing["result_package"] = {
            "artifact_type": "result_package",
            "path": self._lineage_display_path(package_path),
            "content_hash": None,
            "status": "commit_authority",
        }
        updated["linked_artifacts"] = list(existing.values())
        self.registry.write_snapshot_file(run_id, "data_lineage_manifest.json", updated)
        return updated

    def _lineage_input_sources(
        self,
        *,
        dataloader_config: Dict[str, Any],
        raw_config: Dict[str, Any],
        data: pd.DataFrame,
    ) -> List[Dict[str, Any]]:
        raw_data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        time_contract = self._lineage_time_contract(
            dataloader_config,
            raw_config,
        )
        provider = (
            str(
                raw_data.get("provider")
                or dataloader_config.get("provider")
                or dataloader_config.get("source")
                or "unknown"
            )
            .strip()
            .lower()
        )
        file_path = (
            raw_data.get("file_path")
            or raw_data.get("path")
            or (
                raw_data.get("file_config", {})
                if isinstance(raw_data.get("file_config"), dict)
                else {}
            ).get("file_path")
            or (
                dataloader_config.get("file_config", {})
                if isinstance(dataloader_config.get("file_config"), dict)
                else {}
            ).get("file_path")
            or dataloader_config.get("file_path")
            or dataloader_config.get("path")
            or dataloader_config.get("csv_path")
        )
        if provider in {"file", "csv", "parquet", "local_file"} or file_path:
            return [
                self._lineage_file_source(
                    file_path, dataloader_config, raw_config, data
                )
            ]
        if str(dataloader_config.get("source", "")) == "strategy_run_market_data":
            return [
                {
                    "source_id": "market_data",
                    "source_type": "generated",
                    "provider": provider,
                    "uri_or_path": "strategy_run internal market loader",
                    "content_hash": None,
                    "path_hash": None,
                    "identity_hash": self._hash_payload(
                        self._lineage_provider_identity(
                            provider=provider,
                            dataloader_config=dataloader_config,
                            raw_config=raw_config,
                        )
                    ),
                    "symbols": self._lineage_symbols(dataloader_config, raw_config),
                    "requested_start": self._lineage_requested_start(
                        dataloader_config, raw_config
                    ),
                    "requested_end": self._lineage_requested_end(
                        dataloader_config, raw_config
                    ),
                    "actual_start": self._lineage_data_range(data).get("start"),
                    "actual_end": self._lineage_data_range(data).get("end"),
                    **copy.deepcopy(time_contract),
                    "adjustment_policy": self._lineage_adjustment_policy(
                        raw_config, dataloader_config
                    ),
                    "cache": None,
                    "notes": [
                        "Internal strategy_run loader did not expose a content snapshot to AppRuntime."
                    ],
                }
            ]
        if provider and provider != "unknown":
            return [
                {
                    "source_id": "market_data",
                    "source_type": "provider",
                    "provider": provider,
                    "uri_or_path": self._lineage_provider_uri(
                        provider, dataloader_config, raw_config
                    ),
                    "content_hash": None,
                    "path_hash": None,
                    "identity_hash": self._hash_payload(
                        self._lineage_provider_identity(
                            provider=provider,
                            dataloader_config=dataloader_config,
                            raw_config=raw_config,
                        )
                    ),
                    "symbols": self._lineage_symbols(dataloader_config, raw_config),
                    "requested_start": self._lineage_requested_start(
                        dataloader_config, raw_config
                    ),
                    "requested_end": self._lineage_requested_end(
                        dataloader_config, raw_config
                    ),
                    "actual_start": self._lineage_data_range(data).get("start"),
                    "actual_end": self._lineage_data_range(data).get("end"),
                    **copy.deepcopy(time_contract),
                    "adjustment_policy": self._lineage_adjustment_policy(
                        raw_config, dataloader_config
                    ),
                    "cache": None,
                    "notes": [
                        "Provider identity is recorded, but provider content was not snapshotted."
                    ],
                }
            ]
        return [
            {
                "source_id": "market_data",
                "source_type": "unknown",
                "provider": "unknown",
                "uri_or_path": "unknown",
                "content_hash": None,
                "path_hash": None,
                "identity_hash": None,
                "symbols": self._lineage_symbols(dataloader_config, raw_config),
                "requested_start": self._lineage_requested_start(
                    dataloader_config, raw_config
                ),
                "requested_end": self._lineage_requested_end(
                    dataloader_config, raw_config
                ),
                "actual_start": self._lineage_data_range(data).get("start"),
                "actual_end": self._lineage_data_range(data).get("end"),
                **copy.deepcopy(time_contract),
                "adjustment_policy": self._lineage_adjustment_policy(
                    raw_config, dataloader_config
                ),
                "cache": None,
                "notes": [
                    "No resolvable market data source was found in the runtime config."
                ],
            }
        ]

    def _lineage_file_source(
        self,
        file_path: Any,
        dataloader_config: Dict[str, Any],
        raw_config: Dict[str, Any],
        data: pd.DataFrame,
    ) -> Dict[str, Any]:
        raw_text = str(file_path or "").strip()
        config_file = dataloader_config.get("__config_file_path")
        resolved_path: Optional[Path] = None
        if raw_text:
            resolved = resolve_input_path(
                raw_text,
                repo_root=self.repo_root,
                config_file_path=str(config_file) if config_file else None,
            )
            resolved_path = resolved.path
        content_hash = (
            self._hash_file(resolved_path)
            if resolved_path is not None and resolved_path.exists()
            else None
        )
        path_hash = self._hash_text(str(resolved_path)) if resolved_path else None
        data_range = self._lineage_data_range(data)
        time_contract = self._lineage_time_contract(
            dataloader_config,
            raw_config,
        )
        return {
            "source_id": "market_data",
            "source_type": "file",
            "provider": "local_file",
            "uri_or_path": self._lineage_display_path(resolved_path)
            if resolved_path
            else raw_text or "unknown",
            "content_hash": content_hash,
            "path_hash": self._hash_text(self._lineage_display_path(resolved_path))
            if resolved_path
            else path_hash,
            "identity_hash": self._hash_payload(
                {
                    "path": self._lineage_display_path(resolved_path)
                    if resolved_path
                    else raw_text
                }
            ),
            "symbols": self._lineage_symbols(dataloader_config, raw_config),
            "requested_start": self._lineage_requested_start(
                dataloader_config, raw_config
            ),
            "requested_end": self._lineage_requested_end(dataloader_config, raw_config),
            "actual_start": data_range.get("start"),
            "actual_end": data_range.get("end"),
            **copy.deepcopy(time_contract),
            "adjustment_policy": self._lineage_adjustment_policy(
                raw_config, dataloader_config
            ),
            "cache": None,
            "notes": []
            if content_hash
            else ["Local file path could not be hashed; lineage is partial."],
        }

    @staticmethod
    def _lineage_data_range(data: pd.DataFrame) -> Dict[str, Optional[str]]:
        if not isinstance(data, pd.DataFrame) or data.empty:
            return {"start": None, "end": None}
        for column in ["Time", "Date", "Datetime", "timestamp", "date", "time"]:
            if column not in data.columns:
                continue
            values = pd.to_datetime(data[column], errors="coerce").dropna()
            if values.empty:
                continue
            return {
                "start": values.min().isoformat(),
                "end": values.max().isoformat(),
            }
        return {"start": None, "end": None}

    @staticmethod
    def _lineage_duplicate_timestamp_count(data: pd.DataFrame) -> int:
        if not isinstance(data, pd.DataFrame) or data.empty:
            return 0
        for column in ["Time", "Date", "Datetime", "timestamp", "date", "time"]:
            if column not in data.columns:
                continue
            values = pd.to_datetime(data[column], errors="coerce").dropna()
            return int(values.duplicated().sum())
        return 0

    @staticmethod
    def _lineage_monotonic_time(data: pd.DataFrame) -> bool:
        if not isinstance(data, pd.DataFrame) or data.empty:
            return True
        for column in ["Time", "Date", "Datetime", "timestamp", "date", "time"]:
            if column not in data.columns:
                continue
            values = pd.to_datetime(data[column], errors="coerce").dropna()
            if values.empty:
                return True
            return bool(values.is_monotonic_increasing)
        return True

    @staticmethod
    def _lineage_missing_ratio(data: pd.DataFrame) -> Optional[float]:
        if not isinstance(data, pd.DataFrame) or data.empty:
            return None
        total_cells = int(data.shape[0] * data.shape[1])
        if total_cells <= 0:
            return None
        return float(data.isna().sum().sum() / total_cells)

    def _lineage_audit(
        self,
        data: pd.DataFrame,
        dataloader_health: Dict[str, Any],
    ) -> Dict[str, Any]:
        return {
            "row_count": int(len(data)) if isinstance(data, pd.DataFrame) else 0,
            "column_list": [str(col) for col in data.columns]
            if isinstance(data, pd.DataFrame)
            else [],
            "missing_ratio": (
                self._lineage_missing_ratio(data)
                if dataloader_health.get("missing_ratio") is None
                else dataloader_health["missing_ratio"]
            ),
            "audit_available": bool(dataloader_health.get("audit_available")),
            "fill_ratio": self._detail_number(dataloader_health.get("fill_ratio")),
            "stale_ratio": self._detail_number(dataloader_health.get("stale_ratio")),
            "duplicate_timestamp_count": self._lineage_duplicate_timestamp_count(data),
            "monotonic_time": self._lineage_monotonic_time(data),
            "source_audit_id": dataloader_health.get("source_audit_id"),
            "warnings": list(dataloader_health.get("warnings", [])),
            "errors": list(dataloader_health.get("errors", [])),
        }

    @staticmethod
    def _lineage_symbols(
        dataloader_config: Dict[str, Any], raw_config: Dict[str, Any]
    ) -> List[str]:
        raw_universe = _RunOrchestrationMixin._dict_or_empty(raw_config.get("universe"))
        raw_data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        symbols = raw_universe.get("symbols") or dataloader_config.get("asset_symbols")
        if isinstance(symbols, list):
            return [str(item) for item in symbols]
        if raw_data.get("symbol"):
            return [str(raw_data["symbol"])]
        for nested_key in ["yfinance_config", "binance_config", "coinbase_config"]:
            nested = dataloader_config.get(nested_key)
            if isinstance(nested, dict) and nested.get("symbol"):
                return [str(nested["symbol"])]
        if dataloader_config.get("symbol"):
            return [str(dataloader_config["symbol"])]
        return []

    @staticmethod
    def _lineage_time_contract(
        dataloader_config: Dict[str, Any],
        raw_config: Dict[str, Any],
    ) -> Dict[str, Any]:
        raw_data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        legacy_fields = sorted(
            {"frequency", "interval", "calendar", "timezone"}
            & (set(raw_data) | set(dataloader_config))
        )
        if legacy_fields:
            raise ValueError(
                "App runtime lineage rejects legacy time fields: "
                + ", ".join(legacy_fields)
            )
        bar_time = raw_data.get("bar_time") or dataloader_config.get("bar_time")
        binding = raw_data.get("stream_binding") or dataloader_config.get(
            "stream_binding"
        )
        if not isinstance(bar_time, dict) or not isinstance(binding, dict):
            raise ValueError(
                "App runtime lineage requires typed bar_time and stream_binding"
            )
        validate_bar_time_contract(bar_time)
        streams = {
            str(stream.get("stream_id") or ""): stream
            for stream in bar_time["streams"]
            if isinstance(stream, dict)
        }
        execution_stream_id = str(binding.get("execution_stream_id") or "")
        decision_stream_id = str(binding.get("decision_stream_id") or "")
        execution_stream = streams.get(execution_stream_id)
        decision_stream = streams.get(decision_stream_id)
        if (
            not isinstance(execution_stream, dict)
            or execution_stream.get("role") != "execution"
        ):
            raise ValueError(
                "App runtime lineage execution_stream_id must bind the execution stream"
            )
        if not isinstance(decision_stream, dict):
            raise ValueError(
                "App runtime lineage decision_stream_id must bind a declared stream"
            )
        session_model = _RunOrchestrationMixin._dict_or_empty(
            bar_time.get("session_model")
        )
        return {
            "external_execution_stream_id": execution_stream_id,
            "external_execution_bar_spec": copy.deepcopy(execution_stream["bar_spec"]),
            "decision_stream_id": decision_stream_id,
            "decision_bar_spec": copy.deepcopy(decision_stream["bar_spec"]),
            "calendar_id": str(session_model.get("calendar_id") or ""),
            "timezone": str(session_model.get("timezone") or ""),
        }

    @staticmethod
    def _registry_time_contract(
        dataloader_config: Dict[str, Any],
        raw_config: Dict[str, Any],
    ) -> Dict[str, Any]:
        time_contract = _DataLineageMixin._lineage_time_contract(
            dataloader_config,
            raw_config,
        )
        return {
            "execution_stream_id": time_contract["external_execution_stream_id"],
            "decision_stream_id": time_contract["decision_stream_id"],
            "execution_bar_spec": copy.deepcopy(
                time_contract["external_execution_bar_spec"]
            ),
        }

    @staticmethod
    def _lineage_requested_start(
        dataloader_config: Dict[str, Any], raw_config: Dict[str, Any]
    ) -> Optional[str]:
        raw_data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        return (
            str(
                raw_data.get("start_date")
                or raw_data.get("start")
                or dataloader_config.get("start_date")
                or ""
            )
            or None
        )

    @staticmethod
    def _lineage_requested_end(
        dataloader_config: Dict[str, Any], raw_config: Dict[str, Any]
    ) -> Optional[str]:
        raw_data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        return (
            str(
                raw_data.get("end_date")
                or raw_data.get("end")
                or dataloader_config.get("end_date")
                or ""
            )
            or None
        )

    @staticmethod
    def _lineage_adjustment_policy(
        raw_config: Dict[str, Any], dataloader_config: Dict[str, Any]
    ) -> Optional[str]:
        raw_data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        if raw_data.get("adjustment_policy"):
            return str(raw_data["adjustment_policy"])
        if raw_data.get("auto_adjust") is not None:
            return f"auto_adjust_{str(raw_data.get('auto_adjust')).lower()}"
        source = str(
            dataloader_config.get("source") or raw_data.get("provider") or ""
        ).lower()
        if source == "yfinance":
            return "auto_adjust_false"
        if source in {"strategy_run_market_data", "multi_asset"}:
            return "delegated_to_market_loader"
        return None

    @staticmethod
    def _lineage_provider_uri(
        provider: str,
        dataloader_config: Dict[str, Any],
        raw_config: Dict[str, Any],
    ) -> str:
        symbols = _DataLineageMixin._lineage_symbols(dataloader_config, raw_config)
        suffix = ",".join(symbols) if symbols else "unknown"
        return f"{provider}:{suffix}"

    @staticmethod
    def _lineage_provider_identity(
        *,
        provider: str,
        dataloader_config: Dict[str, Any],
        raw_config: Dict[str, Any],
    ) -> Dict[str, Any]:
        time_contract = _DataLineageMixin._lineage_time_contract(
            dataloader_config,
            raw_config,
        )
        return {
            "provider": provider,
            "symbols": _DataLineageMixin._lineage_symbols(
                dataloader_config, raw_config
            ),
            "requested_start": _DataLineageMixin._lineage_requested_start(
                dataloader_config, raw_config
            ),
            "requested_end": _DataLineageMixin._lineage_requested_end(
                dataloader_config, raw_config
            ),
            "execution_stream_id": time_contract["external_execution_stream_id"],
            "bar_spec": time_contract["external_execution_bar_spec"],
            "decision_stream_id": time_contract["decision_stream_id"],
            "decision_bar_spec": time_contract["decision_bar_spec"],
            "timezone": time_contract["timezone"],
            "calendar_id": time_contract["calendar_id"],
            "adjustment_policy": _DataLineageMixin._lineage_adjustment_policy(
                raw_config, dataloader_config
            ),
        }

    @staticmethod
    def _hash_text(text: str) -> str:
        return "sha256:" + hashlib.sha256(str(text).encode("utf-8")).hexdigest()

    @staticmethod
    def _hash_payload(payload: Dict[str, Any]) -> str:
        raw = json.dumps(payload, ensure_ascii=True, sort_keys=True, default=str)
        return "sha256:" + hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @staticmethod
    def _lineage_transformations(
        module: str,
        raw_config: Dict[str, Any],
        dataloader_config: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        rows = [
            {
                "name": "load_market_data",
                "status": "inferred",
                "details": {
                    "stage": "dataloader",
                    "inputs": ["input_sources.market_data"],
                    "outputs": ["runtime.dataframe"],
                },
            }
        ]
        if module == "autorunner":
            rows.extend(
                [
                    {
                        "name": "simulate_strategy",
                        "status": "inferred",
                        "details": {
                            "stage": "backtester",
                            "inputs": ["runtime.dataframe"],
                            "outputs": ["backtester_artifacts"],
                        },
                    },
                    {
                        "name": "derive_performance_metrics",
                        "status": "inferred",
                        "details": {
                            "stage": "metricstracker",
                            "inputs": ["backtester_artifacts"],
                            "outputs": ["metric_artifacts"],
                        },
                    },
                ]
            )
        elif module == "statanalyser":
            rows.append(
                {
                    "name": "derive_factor_statistics",
                    "status": "inferred",
                    "details": {
                        "stage": "statanalyser",
                        "inputs": ["runtime.dataframe"],
                        "outputs": ["statanalyser_artifacts"],
                    },
                }
            )
        elif module_matches(module, VALIDATION_WORKFLOW_CANONICAL):
            rows.append(
                {
                    "name": "walk_forward_train_test_windows",
                    "status": "proven",
                    "details": {
                        "stage": VALIDATION_WORKFLOW_CANONICAL,
                        "inputs": ["runtime.dataframe"],
                        "outputs": ["wfa_artifacts"],
                    },
                }
            )
        schema_version = raw_config.get("schema_version")
        is_strategy_run = bool(is_strategy_run_schema_version(schema_version))
        if (
            is_strategy_run
            or str(dataloader_config.get("source", "")) == "strategy_run_market_data"
        ):
            rows.insert(
                0,
                {
                    "name": "strategy_run_to_runtime_sections",
                    "status": "proven",
                    "details": {
                        "stage": "contract_normalization",
                        "inputs": ["run_config"],
                        "outputs": ["dataloader_config", "backtester_config"],
                    },
                },
            )
        return rows

    def _lineage_wfa_windows(
        self,
        *,
        wfa_results: Optional[Dict[str, Any]],
        wfa_engine: Any,
    ) -> List[Dict[str, Any]]:
        rows = self._lineage_wfa_windows_from_selected(wfa_results)
        if rows:
            return rows
        candidates = []
        if isinstance(wfa_results, dict):
            maybe_windows = wfa_results.get("windows")
            if isinstance(maybe_windows, list):
                candidates.extend(maybe_windows)
        engine_windows = getattr(wfa_engine, "windows", None)
        if isinstance(engine_windows, list):
            candidates.extend(engine_windows)
        return self._lineage_wfa_windows_from_dicts(candidates)

    @staticmethod
    def _lineage_wfa_windows_from_selected(
        wfa_results: Optional[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        if not isinstance(wfa_results, dict):
            return []
        selected = wfa_results.get("selected_optimum")
        if not isinstance(selected, pd.DataFrame) or selected.empty:
            return []
        rows: List[Dict[str, Any]] = []
        for record in selected.to_dict(orient="records"):
            row = _DataLineageMixin._lineage_window_row(
                {str(key): value for key, value in record.items()}
            )
            if row:
                rows.append(row)
        return rows

    @staticmethod
    def _lineage_wfa_windows_from_dicts(windows: List[Any]) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        for item in windows:
            if isinstance(item, dict):
                row = _DataLineageMixin._lineage_window_row(item)
                if row:
                    rows.append(row)
        return rows

    @staticmethod
    def _lineage_window_row(record: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        train_start = record.get("train_start_date", record.get("train_start"))
        train_end = record.get("train_end_date", record.get("train_end"))
        test_start = record.get("test_start_date", record.get("test_start"))
        test_end = record.get("test_end_date", record.get("test_end"))
        if (
            train_start is None
            or train_end is None
            or test_start is None
            or test_end is None
        ):
            return None
        try:
            window_id = int(record.get("window_id") or len(str(train_start)))
        except (TypeError, ValueError):
            window_id = 1
        return {
            "window_id": max(1, window_id),
            "train_start": _DataLineageMixin._json_scalar(train_start),
            "train_end": _DataLineageMixin._json_scalar(train_end),
            "test_start": _DataLineageMixin._json_scalar(test_start),
            "test_end": _DataLineageMixin._json_scalar(test_end),
            "symbols": [str(item) for item in record.get("symbols", [])]
            if isinstance(record.get("symbols"), list)
            else [],
            "lineage_status": "partial",
            "source_snapshot": "run_level_input_sources",
        }

    @staticmethod
    def _lineage_windows_with_universe_provenance(
        windows: List[Dict[str, Any]],
        universe_provenance: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        if not windows:
            return []
        run_symbols = (
            universe_provenance.get("configured_symbols")
            or universe_provenance.get("runtime_symbols")
            or []
        )
        return [
            {
                **window,
                "symbols": (
                    list(window.get("symbols", []))
                    if isinstance(window.get("symbols"), list) and window.get("symbols")
                    else [str(item) for item in run_symbols]
                ),
                "universe_provenance": dict(universe_provenance),
            }
            for window in windows
        ]

    @staticmethod
    def _json_scalar(value: Any) -> Any:
        if pd.isna(value):
            return None
        if hasattr(value, "isoformat"):
            return value.isoformat()
        return value

    @staticmethod
    def _lineage_coverage_level(
        module: str,
        raw_config: Dict[str, Any],
        windows: List[Dict[str, Any]],
    ) -> str:
        if module_matches(module, VALIDATION_WORKFLOW_CANONICAL) and windows:
            return "window"
        raw_universe = _RunOrchestrationMixin._dict_or_empty(raw_config.get("universe"))
        symbols = raw_universe.get("symbols")
        if isinstance(symbols, list) and len(symbols) > 1:
            return "asset"
        if raw_config.get("computed_fields"):
            return "indicator"
        return "run"

    def _lineage_universe_provenance(
        self,
        *,
        dataloader_config: Dict[str, Any],
        raw_config: Dict[str, Any],
        windows: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        universe = _RunOrchestrationMixin._dict_or_empty(raw_config.get("universe"))
        symbols = _DataLineageMixin._lineage_symbols(dataloader_config, raw_config)
        return _DataLineageMixin._lineage_universe_provenance_from_universe(
            universe=universe,
            symbols=symbols,
            windows=windows,
            repo_root=self.repo_root,
            config_file_path=(
                str(dataloader_config.get("__config_file_path"))
                if dataloader_config.get("__config_file_path")
                else None
            ),
        )

    @staticmethod
    def _lineage_universe_provenance_from_universe(
        *,
        universe: Dict[str, Any],
        symbols: List[str],
        windows: Optional[List[Dict[str, Any]]] = None,
        repo_root: Optional[Path] = None,
        config_file_path: Optional[str] = None,
    ) -> Dict[str, Any]:
        configured_symbols = (
            [str(item) for item in universe.get("symbols", [])]
            if isinstance(universe.get("symbols"), list)
            else list(symbols)
        )
        policy = (
            str(
                universe.get("universe_policy")
                or universe.get("survivorship_policy")
                or ""
            )
            .strip()
            .lower()
        )
        source_ref = _DataLineageMixin._lineage_universe_source_ref(universe)
        source_type = _DataLineageMixin._lineage_universe_source_type(
            universe=universe,
            configured_symbols=configured_symbols,
            source_ref=source_ref,
        )
        as_of_date = _DataLineageMixin._lineage_universe_as_of_date(universe)
        constituents_validation = _constituents_validator_api()[
            "validate_historical_universe_constituents"
        ](
            universe=universe,
            configured_symbols=configured_symbols,
            as_of_date=as_of_date,
            repo_root=repo_root or Path.cwd(),
            config_file_path=config_file_path,
        )
        delisted_policy = str(universe.get("delisted_policy") or "").strip().lower()
        point_in_time_claimed = (
            _DataLineageMixin._lineage_universe_point_in_time_claimed(
                universe,
                policy,
            )
        )
        current_or_static_source = (
            _DataLineageMixin._lineage_universe_source_is_current_or_static(source_type)
        )
        strong_evidence_present = (
            _DataLineageMixin._lineage_universe_strong_evidence_present(
                universe=universe,
                source_type=source_type,
                source_ref=source_ref,
                as_of_date=as_of_date,
                constituents_validation=constituents_validation,
            )
        )
        point_in_time_constituents = bool(
            point_in_time_claimed
            and strong_evidence_present
            and not current_or_static_source
        )
        delisted_included = any(
            token in delisted_policy for token in ("include", "historical", "delisted")
        )
        windows = windows or []
        window_source_snapshots = sorted(
            {
                str(item.get("source_snapshot"))
                for item in windows
                if isinstance(item, dict) and item.get("source_snapshot")
            }
        )

        warnings: List[str] = []
        if point_in_time_constituents and delisted_included:
            risk = "low"
            provenance_status = "valid"
        elif point_in_time_claimed:
            risk = "medium"
            provenance_status = "review"
            if not as_of_date:
                warnings.append("point_in_time_universe_claim_missing_as_of_date")
            if not strong_evidence_present:
                warnings.append("point_in_time_universe_claim_missing_evidence")
            if current_or_static_source:
                warnings.append("current_or_static_universe_source_not_point_in_time")
            if not delisted_included:
                warnings.append("delisted_symbol_policy_not_proven")
            if constituents_validation.get("status") in {"invalid", "missing"}:
                warnings.append("historical_constituents_content_validation_failed")
        elif configured_symbols:
            risk = "high"
            provenance_status = "review"
            warnings.append("static_or_current_universe_may_have_survivorship_bias")
        else:
            risk = "unknown"
            provenance_status = "review"
            warnings.append("universe_inferred_from_runtime_data")
        if windows and not point_in_time_constituents:
            warnings.append(
                "wfa_windows_use_run_level_universe_without_point_in_time_constituents"
            )
        warnings.extend(
            str(item) for item in constituents_validation.get("warnings", [])
        )

        return {
            "schema_version": "universe_provenance.v1",
            "source_type": source_type,
            "source_ref": source_ref,
            "policy": policy or None,
            "as_of_date": as_of_date,
            "configured_symbols": configured_symbols,
            "runtime_symbols": list(symbols),
            "window_count": len(windows),
            "window_source_snapshots": window_source_snapshots,
            "point_in_time_constituents": point_in_time_constituents,
            "constituents_validation": constituents_validation,
            "delisted_policy": delisted_policy or None,
            "survivorship_bias_risk": risk,
            "provenance_status": provenance_status,
            "warnings": warnings,
        }

    @staticmethod
    def _lineage_universe_source_ref(universe: Dict[str, Any]) -> Optional[str]:
        return _constituents_validator_api()["constituents_source_ref"](universe)

    @staticmethod
    def _lineage_universe_source_type(
        *,
        universe: Dict[str, Any],
        configured_symbols: List[str],
        source_ref: Optional[str],
    ) -> str:
        raw = (
            str(universe.get("source_type") or universe.get("source_kind") or "")
            .strip()
            .lower()
        )
        if raw:
            return raw
        if source_ref:
            if _constituents_validator_api()["constituents_path_declared"](universe):
                return "historical_universe_constituents"
            return "declared_source"
        if configured_symbols:
            return "explicit_config_symbols"
        return "runtime_data"

    @staticmethod
    def _lineage_universe_as_of_date(universe: Dict[str, Any]) -> Optional[str]:
        value = (
            universe.get("as_of_date")
            or universe.get("as_of")
            or universe.get("historical_constituents_as_of")
            or universe.get("universe_constituents_as_of")
        )
        if value in (None, ""):
            return None
        return str(value)

    @staticmethod
    def _lineage_universe_point_in_time_claimed(
        universe: Dict[str, Any],
        policy: str,
    ) -> bool:
        if bool(
            universe.get("point_in_time_constituents") or universe.get("point_in_time")
        ):
            return True
        return policy in {
            "point_in_time",
            "point_in_time_snapshot",
            "historical_constituents",
            "historical_universe_constituents",
            "pit_universe",
        }

    @staticmethod
    def _lineage_universe_strong_evidence_present(
        *,
        universe: Dict[str, Any],
        source_type: str,
        source_ref: Optional[str],
        as_of_date: Optional[str],
        constituents_validation: Optional[Dict[str, Any]] = None,
    ) -> bool:
        validator_api = _constituents_validator_api()
        if not as_of_date:
            return False
        validation_status = str((constituents_validation or {}).get("status") or "")
        if validation_status == "valid":
            return True
        if validator_api["constituents_path_declared"](universe):
            return False
        if (
            validator_api["declared_constituents_hash"](universe)
            and source_type in validator_api["CONSTITUENTS_SOURCE_TYPES"]
        ):
            return True
        return bool(
            source_ref
            and as_of_date
            and source_type in validator_api["CONSTITUENTS_SOURCE_TYPES"]
        )

    @staticmethod
    def _lineage_universe_source_is_current_or_static(source_type: str) -> bool:
        normalized = str(source_type or "").strip().lower()
        return normalized in {
            "all_symbols",
            "configured_symbols",
            "current_list",
            "current_provider_list",
            "current_symbols",
            "declared_current_source",
            "explicit_config_symbols",
            "fixed_list",
            "fixed_symbols",
            "index_current",
            "latest",
            "provider_current",
            "single_asset",
            "static_list",
            "static_symbols",
            "static_universe",
        }

    @staticmethod
    def _lineage_survivorship_known(raw_config: Dict[str, Any]) -> bool:
        universe = _RunOrchestrationMixin._dict_or_empty(raw_config.get("universe"))
        symbols = (
            [str(item) for item in universe.get("symbols", [])]
            if isinstance(universe.get("symbols"), list)
            else []
        )
        provenance = _DataLineageMixin._lineage_universe_provenance_from_universe(
            universe=universe,
            symbols=symbols,
            windows=[],
        )
        return provenance.get("survivorship_bias_risk") == "low"

    @staticmethod
    def _lineage_corporate_actions_known(raw_config: Dict[str, Any]) -> bool:
        raw_data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        return bool(
            raw_data.get("corporate_actions_verified")
            or raw_data.get("corporate_actions_known")
        )

    @staticmethod
    def _lineage_feature_lag_verified(raw_config: Dict[str, Any]) -> bool:
        fill_model = _RunOrchestrationMixin._dict_or_empty(raw_config.get("fill_model"))
        timing = str(fill_model.get("timing") or "").lower()
        return timing in {
            "next_bar_after_signal",
            "next_open",
            "next_bar",
            "next_session_open",
        }

    @staticmethod
    def _lineage_lookahead_guard_verified(raw_config: Dict[str, Any]) -> bool:
        if _DataLineageMixin._lineage_feature_lag_verified(raw_config):
            return True
        fill_model = _RunOrchestrationMixin._dict_or_empty(raw_config.get("fill_model"))
        return bool(fill_model.get("lookahead_guard_verified"))

    @staticmethod
    def _lineage_factor_feature_audit(raw_config: Dict[str, Any]) -> Dict[str, Any]:
        pipeline = raw_config.get("factor_pipeline")
        feature_lag_verified = _DataLineageMixin._lineage_feature_lag_verified(
            raw_config
        )
        lookahead_guard_verified = _DataLineageMixin._lineage_lookahead_guard_verified(
            raw_config
        )
        if not isinstance(pipeline, dict) or not pipeline:
            return {
                "schema_version": "factor_feature_audit.v1",
                "status": "not_applicable",
                "point_in_time_required": False,
                "feature_lag_verified": feature_lag_verified,
                "lookahead_guard_verified": lookahead_guard_verified,
                "known_at_fields": [],
                "effective_at_fields": [],
                "lag_policy": None,
                "warnings": [],
                "errors": [],
            }

        requirements = (
            pipeline.get("data_requirements", {})
            if isinstance(pipeline.get("data_requirements"), dict)
            else {}
        )
        point_in_time = (
            pipeline.get("point_in_time", {})
            if isinstance(pipeline.get("point_in_time"), dict)
            else {}
        )
        construction = (
            pipeline.get("construction", [])
            if isinstance(pipeline.get("construction"), list)
            else []
        )
        point_in_time_required = bool(requirements.get("point_in_time_required"))
        known_at_fields = []
        effective_at_fields = []
        if point_in_time.get("known_at_field"):
            known_at_fields.append(str(point_in_time.get("known_at_field")))
        if point_in_time.get("effective_at_field"):
            effective_at_fields.append(str(point_in_time.get("effective_at_field")))
        lag_policy = point_in_time.get("lag_policy") or point_in_time.get("lag_bars")
        uses_external_factor = False
        for spec in construction:
            if not isinstance(spec, dict):
                continue
            if spec.get("known_at"):
                known_at_fields.append(str(spec.get("known_at")))
            if spec.get("effective_at"):
                effective_at_fields.append(str(spec.get("effective_at")))
            op = str(spec.get("op") or "").lower()
            if any(
                token in op
                for token in (
                    "book_to_market",
                    "return_on_equity",
                    "fundamental",
                    "alternative",
                )
            ):
                uses_external_factor = True

        warnings: List[str] = []
        errors: List[str] = []
        if (point_in_time_required or uses_external_factor) and not (
            known_at_fields or effective_at_fields or lag_policy
        ):
            errors.append("factor_point_in_time_metadata_missing")
        if not feature_lag_verified:
            warnings.append("factor_feature_lag_policy_not_verified")
        if not lookahead_guard_verified:
            warnings.append("factor_lookahead_guard_not_verified")
        status = "valid" if not errors else "invalid"
        return {
            "schema_version": "factor_feature_audit.v1",
            "status": status,
            "point_in_time_required": point_in_time_required,
            "feature_lag_verified": feature_lag_verified and not errors,
            "lookahead_guard_verified": lookahead_guard_verified and not errors,
            "known_at_fields": sorted(set(known_at_fields)),
            "effective_at_fields": sorted(set(effective_at_fields)),
            "lag_policy": lag_policy,
            "warnings": warnings,
            "errors": errors,
        }

    def _lineage_config_refs(
        self,
        *,
        run_id: str,
        raw_config: Dict[str, Any],
        dataloader_config: Dict[str, Any],
    ) -> Dict[str, Dict[str, Optional[str]]]:
        paths = self.registry.resolve_run_paths(run_id)
        run_config_path = paths["run_config_snapshot"]
        strategy_run_config_path = paths["snapshot_dir"] / "strategy_run.json"
        wfa_config_path = paths["snapshot_dir"] / "wfa_run.json"
        raw_config_file = str(dataloader_config.get("__config_file_path") or "").strip()
        config_file = Path(raw_config_file) if raw_config_file else None
        if config_file is not None and config_file.is_file():
            run_config_path = config_file.resolve()
        return {
            "run_config": self._lineage_file_ref(run_config_path),
            "strategy_run_config": self._lineage_file_ref(strategy_run_config_path),
            "wfa_config": self._lineage_file_ref(
                wfa_config_path
                if bool(is_wfa_run_schema_version(raw_config.get("schema_version")))
                else None
            ),
        }

    def _lineage_file_ref(self, path: Optional[Path]) -> Dict[str, Optional[str]]:
        if path is None:
            return {"path": None, "content_hash": None}
        path = Path(path)
        return {
            "path": self._lineage_display_path(path),
            "content_hash": self._hash_file(path) if path.is_file() else None,
        }

    def _lineage_artifact_ref(
        self, artifact_type: str, path: Optional[Path]
    ) -> Dict[str, Any]:
        path_obj = Path(path) if path is not None else None
        return {
            "artifact_type": artifact_type,
            "path": self._lineage_display_path(path_obj)
            if path_obj is not None
            else "",
            "content_hash": self._hash_file(path_obj)
            if path_obj is not None and path_obj.exists()
            else None,
            "status": "ready"
            if path_obj is not None and path_obj.exists()
            else "missing",
        }

    def _lineage_display_path(self, path: Optional[Path]) -> str:
        if path is None:
            return ""
        path = Path(path)
        try:
            resolved = path.resolve()
            return str(resolved.relative_to(self.repo_root))
        except Exception:
            return path.name if path.is_absolute() else str(path)

    def _lineage_linked_artifacts(
        self,
        *,
        run_id: str,
        primary_artifact: Optional[Path],
    ) -> List[Dict[str, Any]]:
        paths = self.registry.resolve_run_paths(run_id)
        rows = [
            self._lineage_artifact_ref(
                "run_snapshot", paths["snapshot_dir"] / "run_snapshot.json"
            ),
            self._lineage_artifact_ref("dataloader_health", paths["dataloader_health"]),
        ]
        if primary_artifact is not None:
            artifact_type, _, _ = self._classify_artifact(primary_artifact)
            rows.append(
                self._lineage_artifact_ref(
                    artifact_type or "primary_artifact",
                    primary_artifact,
                )
            )
        return rows

    def _lineage_derived_from_artifacts(
        self,
        *,
        module: str,
        primary_artifact: Optional[Path],
    ) -> List[Dict[str, Any]]:
        if (
            not (
                module == "statanalyser"
                or module_matches(module, VALIDATION_WORKFLOW_CANONICAL)
            )
            or primary_artifact is None
        ):
            return []
        artifact_type, _, _ = self._classify_artifact(primary_artifact)
        return [
            self._lineage_artifact_ref(
                artifact_type or "primary_artifact", primary_artifact
            )
        ]

    @staticmethod
    def _lineage_proven_claims(
        *,
        input_sources: List[Dict[str, Any]],
        primary_artifact: Optional[Path],
        windows: List[Dict[str, Any]],
    ) -> List[str]:
        claims: List[str] = []
        if any(source.get("content_hash") for source in input_sources):
            claims.append("At least one local input source has a SHA-256 content hash.")
        if primary_artifact is not None and primary_artifact.exists():
            claims.append("Primary output artifact exists and is hashable.")
        if windows:
            claims.append("WFA train/test window boundaries are captured.")
        if not claims:
            claims.append("Run-local lineage manifest was generated.")
        return claims

    @staticmethod
    def _lineage_inferred_claims(
        input_sources: List[Dict[str, Any]],
        data_range: Dict[str, Optional[str]],
    ) -> List[str]:
        claims = []
        if input_sources:
            claims.append(
                "Provider identity, symbols, and requested range are inferred from runtime config."
            )
        if data_range.get("start") or data_range.get("end"):
            claims.append(
                "Actual date range is inferred from the loaded runtime dataframe."
            )
        return claims

    @staticmethod
    def _lineage_unknown_claims(
        *,
        input_sources: List[Dict[str, Any]],
        module: str,
        windows: List[Dict[str, Any]],
        raw_config: Dict[str, Any],
        universe_provenance: Optional[Dict[str, Any]] = None,
        factor_feature_audit: Optional[Dict[str, Any]] = None,
    ) -> List[str]:
        claims: List[str] = []
        if any(
            source.get("source_type") == "provider" and not source.get("content_hash")
            for source in input_sources
        ):
            claims.append("Provider content hash is not available.")
        if any(
            source.get("source_type") == "generated" and not source.get("content_hash")
            for source in input_sources
        ):
            claims.append(
                "Internal market loader did not expose a consumed data content snapshot."
            )
        if any(
            source.get("source_type") == "file" and not source.get("content_hash")
            for source in input_sources
        ):
            claims.append("At least one local file source is missing a content hash.")
        if module_matches(module, VALIDATION_WORKFLOW_CANONICAL) and not windows:
            claims.append("WFA window-level lineage is missing.")
        if module == "statanalyser":
            claims.append(
                "StatAnalyser outputs are derived artifacts; upstream result lineage is partial unless linked artifacts are present."
            )
        if universe_provenance is None:
            universe = _RunOrchestrationMixin._dict_or_empty(raw_config.get("universe"))
            symbols = (
                [str(item) for item in universe.get("symbols", [])]
                if isinstance(universe.get("symbols"), list)
                else []
            )
            universe_provenance = (
                _DataLineageMixin._lineage_universe_provenance_from_universe(
                    universe=universe,
                    symbols=symbols,
                    windows=windows,
                )
            )
        if universe_provenance.get("survivorship_bias_risk") != "low":
            claims.append(
                "Point-in-time or survivorship universe evidence is not proven."
            )
        if universe_provenance.get("survivorship_bias_risk") == "high":
            claims.append(
                "Configured universe symbols may be a current/static list with survivorship bias."
            )
        if not _DataLineageMixin._lineage_feature_lag_verified(raw_config):
            claims.append("Feature lag policy is not proven from execution timing.")
        if factor_feature_audit is None:
            factor_feature_audit = _DataLineageMixin._lineage_factor_feature_audit(
                raw_config
            )
        if factor_feature_audit.get("status") == "invalid":
            claims.append(
                "Factor point-in-time metadata or feature lag audit is not valid."
            )
        claims.append(
            "Runtime code version and dependency environment are not captured in this data lineage manifest."
        )
        if not claims:
            claims.append("No unresolved lineage claims were detected by AppRuntime.")
        return claims

    @staticmethod
    def _source_list_from_config(
        dataloader_config: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        source = str(dataloader_config.get("source", "unknown"))
        return [{"source_id": "market_data", "uri": source, "join_mode": "primary"}]

    def _write_unknown_data_lineage_manifest(
        self,
        *,
        run_id: str,
        module: str,
        message: str,
    ) -> None:
        payload = {
            "schema_version": "1.0",
            "contract_id": "lo2cin4bt-app-data-lineage-manifest-v1",
            "run_id": run_id,
            "module": module,
            "generated_at": self._now_iso(),
            "lineage_status": "unknown",
            "coverage_level": "run",
            "universe_provenance": {
                "schema_version": "universe_provenance.v1",
                "source_type": "unknown",
                "source_ref": None,
                "policy": None,
                "as_of_date": None,
                "configured_symbols": [],
                "runtime_symbols": [],
                "window_count": 0,
                "window_source_snapshots": [],
                "point_in_time_constituents": False,
                "constituents_validation": {
                    "schema_version": "historical_universe_constituents_validation.v1",
                    "status": "not_applicable",
                    "path": None,
                    "warnings": [],
                    "errors": [],
                },
                "delisted_policy": None,
                "survivorship_bias_risk": "unknown",
                "provenance_status": "review",
                "warnings": [
                    "Run failed before universe provenance could be resolved."
                ],
            },
            "input_sources": [
                {
                    "source_id": "market_data",
                    "source_type": "unknown",
                    "provider": "unknown",
                    "uri_or_path": "unknown",
                    "symbols": [],
                    "requested_start": None,
                    "requested_end": None,
                    "actual_start": None,
                    "actual_end": None,
                    "external_execution_stream_id": None,
                    "external_execution_bar_spec": None,
                    "decision_stream_id": None,
                    "decision_bar_spec": None,
                    "timezone": None,
                    "adjustment_policy": None,
                    "calendar_id": None,
                    "content_hash": None,
                    "path_hash": None,
                    "identity_hash": None,
                    "cache": None,
                    "notes": ["Run failed before data lineage could be resolved."],
                }
            ],
            "transformations": [],
            "audit": {
                "row_count": 0,
                "column_list": [],
                "missing_ratio": None,
                "audit_available": False,
                "fill_ratio": None,
                "stale_ratio": None,
                "duplicate_timestamp_count": 0,
                "monotonic_time": False,
                "source_audit_id": None,
                "warnings": ["Run failed before complete lineage capture."],
                "errors": [message],
            },
            "validity_flags": {
                "point_in_time_known": False,
                "survivorship_known": False,
                "corporate_actions_known": False,
                "feature_lag_verified": False,
                "lookahead_guard_verified": False,
            },
            "lineage_claims": {
                "proven": [],
                "inferred": [],
                "unknown": [message],
            },
            "linked_artifacts": [],
            "windows": [],
            "derived_from_artifacts": [],
        }
        self.registry.write_snapshot_file(run_id, "data_lineage_manifest.json", payload)
