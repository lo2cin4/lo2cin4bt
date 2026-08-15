from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import pandas as pd
from dataloader.market_data_bundle import MarketDataBundleV3
from backtester.EngineRequest_backtester import validate_canonical_candidate_id

from backtester.StrategyRunConfig_backtester import (
    is_strategy_run_schema_version,
    resolve_wfa_strategy_run_path,
)
from utils.path_resolver import (
    resolve_input_path,
)
from app.api.labels import (
    canonical_config_filename,
    canonical_stem,
    display_identity_label,
)

from .module_identity import VALIDATION_WORKFLOW_CANONICAL
from .runtime_support import (
    INCLUDED_STRATEGY_EXAMPLE_FILENAMES,
    _autorunner_backtest_runner_cls,
    _autorunner_config_loader_cls,
    _autorunner_config_validator_cls,
    _autorunner_data_loader_cls,
    _autorunner_metrics_runner_cls,
    _autorunner_statanalyser_runner_cls,
)

# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


class _RunOrchestrationMixin:
    @staticmethod
    def _dict_or_empty(value: Any) -> Dict[str, Any]:
        return value if isinstance(value, dict) else {}

    def _ensure_included_example_configs(self) -> None:
        examples_dir = (
            self.repo_root / "backtester" / "contracts" / "strategy" / "examples"
        )
        if not examples_dir.exists():
            return

        copy_plan = [
            (
                [
                    examples_dir / name
                    for name in sorted(INCLUDED_STRATEGY_EXAMPLE_FILENAMES)
                ],
                self.workspace["runs"],
            ),
            (sorted(examples_dir.glob("wfa-run-*.json")), self.workspace["wfa"]),
        ]
        for source_paths, target_dir in copy_plan:
            target_dir.mkdir(parents=True, exist_ok=True)
            for source_path in source_paths:
                if not source_path.is_file():
                    raise FileNotFoundError(
                        f"included example config is missing: {source_path}"
                    )
                target_path = target_dir / source_path.name
                if target_path.exists():
                    continue
                shutil.copy2(source_path, target_path)

    @staticmethod
    def _wfa_dependencies():
        from validation_workflow.ConfigLoader_validation_workflow import (
            ConfigLoader as WFAConfigLoader,
        )
        from validation_workflow.ConfigValidator_validation_workflow import (
            ConfigValidator as WFAConfigValidator,
        )
        from validation_workflow.ResultsExporter_validation_workflow import (
            ResultsExporter,
        )
        from validation_workflow.WalkForwardEngine_validation_workflow import (
            WalkForwardEngine,
        )

        return WFAConfigLoader, WFAConfigValidator, ResultsExporter, WalkForwardEngine

    def run_autorunner_config(
        self,
        config_path: str,
        emit: Callable[[str, str], None],
    ) -> Dict[str, Any]:
        run_id = self._new_run_id()
        run_paths = self.registry.build_run_paths(run_id)
        config_file = Path(config_path).resolve()
        config_meta = self._load_app_config_metadata(config_file)
        stage_status = self._new_stage_status(run_id, "autorunner")
        registry_payload = self._base_registry(
            run_id=run_id,
            module="autorunner",
            entrypoint="app-run-center",
            status="running",
        )
        registry_payload["config_snapshot_dir"] = str(run_paths["snapshot_dir"])
        registry_payload["artifact_manifest_path"] = str(run_paths["artifact_manifest"])
        registry_payload["dataloader_health_path"] = str(run_paths["dataloader_health"])
        registry_payload["data_lineage_manifest_path"] = str(
            run_paths["data_lineage_manifest"]
        )
        registry_payload["config_filename"] = config_file.name
        registry_payload["display_label"] = (
            config_meta.get("display_label") or config_file.name
        )
        registry_payload["run_type"] = config_meta.get("run_type")
        registry_payload["is_default"] = config_meta.get("is_default") is True
        registry_payload["current_stage"] = stage_status["current_stage"]
        registry_payload["current_stage_message"] = None
        self.registry.write_registry_entry(registry_payload)
        self.registry.write_stage_status(run_id, stage_status)

        def sync_live_state(stage_message: Optional[str] = None) -> None:
            registry_payload["status"] = stage_status.get(
                "status", registry_payload.get("status")
            )
            registry_payload["current_stage"] = stage_status.get("current_stage")
            if stage_message is not None:
                registry_payload["current_stage_message"] = stage_message
            current_stage = str(stage_status.get("current_stage") or "")
            current_record = next(
                (
                    item
                    for item in stage_status.get("stages", [])
                    if str(item.get("stage") or "") == current_stage
                ),
                None,
            )
            if isinstance(current_record, dict):
                registry_payload["current_stage_message"] = (
                    stage_message
                    if stage_message is not None
                    else current_record.get("message")
                )
            self.registry.write_stage_status(run_id, stage_status)
            self.registry.write_registry_entry(registry_payload)

        emit(
            "config_validation",
            f"Validating {config_file.name} | {self._config_run_profile(self._load_json_config(config_file))}",
        )
        sync_live_state("Validating config")
        validator = _autorunner_config_validator_cls()()
        if not validator.validate_config(str(config_file)):
            validation_errors = validator.get_validation_errors(str(config_file))
            message = (
                f"Validation failed for {config_file.name}: "
                + "; ".join(validation_errors)
                if validation_errors
                else f"Validation failed for {config_file.name}"
            )
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="config_validation",
                message=message,
            )

        loader = _autorunner_config_loader_cls()()
        config_data = loader.load_config(str(config_file))
        if config_data is None:
            raise RuntimeError(f"Unable to load autorunner config: {config_file}")
        raw_config = self._load_json_config(config_file)
        is_strategy_run = self._is_strategy_run_config(raw_config)
        if not is_strategy_run:
            raise RuntimeError("Autorunner only accepts canonical strategy_run configs")
        engine_request = getattr(config_data, "engine_request", None)
        if not isinstance(engine_request, dict):
            raise RuntimeError("Canonical config did not compile an EngineRequest")
        self._prepare_managed_autorunner_outputs(run_id, config_data)
        self._mark_stage(stage_status, "config_validation", "completed", "Config valid")
        registry_payload["symbol"] = self._extract_symbol(config_data.dataloader_config)
        registry_payload.update(
            self._registry_time_contract(
                config_data.dataloader_config,
                raw_config,
            )
        )
        request_strategy = self._dict_or_empty(engine_request.get("strategy"))
        registry_payload["strategy_mode"] = str(
            request_strategy.get("strategy_mode_id") or "unknown"
        )
        self._write_run_snapshot(
            run_id,
            config_data=config_data,
            module="autorunner",
            execution_plan_path=None,
        )
        sync_live_state("Config valid")

        emit("dataloader", f"Preparing data | {self._data_request_profile(raw_config)}")
        sync_live_state("Preparing data")
        data_loader = _autorunner_data_loader_cls()(logger=self.logger)

        def publish_market_data_preflight(preflight: Dict[str, Any]) -> None:
            registry_payload["market_data_preflight"] = dict(preflight)
            stage_status["market_data_preflight"] = dict(preflight)
            dataloader_stage = next(
                item for item in stage_status["stages"] if item["stage"] == "dataloader"
            )
            dataloader_stage["market_data_preflight"] = dict(preflight)
            rows = preflight.get("estimated_rows")
            pages = preflight.get("estimated_pages")
            requests = preflight.get("estimated_requests")
            count_label = (
                f"pages={pages}" if pages is not None else f"requests={requests}"
            )
            message = (
                f"Request preflight | connector={preflight['connector_id']} | "
                f"rows={rows} | {count_label}"
            )
            self._mark_stage(stage_status, "dataloader", "running", message)
            emit("dataloader", message)
            sync_live_state(message)

        try:
            market_data_bundle = data_loader.load_market_data_bundle(
                engine_request,
                output_root=run_paths["snapshot_dir"] / "market_data_bundle",
                config_file_path=config_data.file_path,
                preflight_callback=publish_market_data_preflight,
            )
            market_data_manifest = market_data_bundle.read_manifest()
            data = market_data_bundle.primary_frame()
        except Exception as exc:
            self.logger.exception("Autorunner dataloader failed for %s", run_id)
            failure_builder = getattr(exc, "to_payload", None)
            failure = (
                failure_builder()
                if callable(failure_builder)
                else {
                    "schema_version": "run_failure.v1",
                    "error_code": "dataloader_failure",
                    "stage": "dataloader",
                    "provider": str(
                        self._dict_or_empty(
                            self._dict_or_empty(
                                engine_request.get("data_requirements")
                            ).get("provider_config")
                        ).get("provider")
                        or "unknown"
                    ),
                    "message": str(exc),
                    "details": {},
                    "action": "fix_data_or_config",
                }
            )
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="dataloader",
                message=f"dataloader failed: {exc}",
                failure=failure,
            )
        self.registry.write_snapshot_file(
            run_id,
            "market_data_bundle_ref.json",
            {
                "schema_version": market_data_manifest["schema_version"],
                "bundle_id": market_data_manifest["bundle_id"],
                "content_hash": market_data_bundle.content_hash,
                "manifest_path": str(market_data_bundle.manifest_path),
            },
        )
        registry_payload["market_data_bundle_id"] = market_data_manifest["bundle_id"]
        registry_payload["market_data_bundle_hash"] = market_data_bundle.content_hash
        registry_payload["market_data_bundle_manifest"] = str(
            market_data_bundle.manifest_path
        )
        self._mark_stage(
            stage_status,
            "dataloader",
            "completed",
            f"Sealed {len(data)} rows in {market_data_manifest['bundle_id']}",
        )
        emit(
            "dataloader",
            f"Sealed {len(data)} rows | tables={len(market_data_manifest['tables'])}",
        )
        sync_live_state(f"Sealed market data bundle with {len(data)} rows")

        emit("backtester", self._running_stage_message("Running backtest", raw_config))
        self._mark_stage(
            stage_status,
            "backtester",
            "running",
            self._running_stage_message("Running backtest", raw_config),
        )
        sync_live_state(self._running_stage_message("Running backtest", raw_config))
        backtest_runner = _autorunner_backtest_runner_cls()(logger=self.logger)
        try:
            backtest_results = backtest_runner.run_backtest(
                market_data_bundle,
                engine_request,
                config_file_path=config_data.file_path,
                export_config=config_data.backtester_config.get("export_config", {}),
            )
        except Exception as exc:
            self.logger.exception("Autorunner backtester failed for %s", run_id)
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="backtester",
                message=f"backtester failed: {exc}",
            )
        if not backtest_results:
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="backtester",
                message="backtester failed",
            )
        self._mark_stage(
            stage_status,
            "backtester",
            "completed",
            self._backtest_result_message(backtest_results),
        )
        emit("backtester", self._backtest_result_message(backtest_results))
        sync_live_state(self._backtest_result_message(backtest_results))

        execution_plan_path = backtest_results.get("execution_plan_path")
        self._write_run_snapshot(
            run_id,
            config_data=config_data,
            module="autorunner",
            execution_plan_path=execution_plan_path,
        )
        self._write_backtest_result_index(run_id, backtest_results)
        portfolio_matrix_summary_path = self._write_portfolio_matrix_summary(
            run_id, backtest_results
        )

        try:
            self._run_result_validation_stage(
                run_id=run_id,
                stage_status=stage_status,
                backtest_results=backtest_results,
                emit=emit,
            )
        except Exception as exc:
            self.logger.exception("Autorunner result validation failed for %s", run_id)
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="valid",
                message=f"result validation failed: {exc}",
            )

        try:
            metrics_summary = self._run_metrics_stage(
                stage_status,
                backtest_results,
                config_data.metricstracker_config,
                emit,
                metrics_context={
                    "market_data_bundle_manifest": str(
                        market_data_bundle.manifest_path
                    ),
                    "benchmark_symbol": self._benchmark_symbol(raw_config),
                },
            )
        except Exception as exc:
            self.logger.exception("Autorunner metricstracker failed for %s", run_id)
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="metricstracker",
                message=f"metricstracker failed: {exc}",
            )
        stat_summary = self._run_statanalyser_stage(
            stage_status,
            data,
            config_data,
            emit,
        )

        artifacts = self._collect_autorunner_artifacts(
            backtest_results=backtest_results,
            metrics_summary=metrics_summary,
            stat_summary=stat_summary,
        )
        if portfolio_matrix_summary_path is not None:
            artifacts.append(portfolio_matrix_summary_path)
        artifacts = self._normalize_managed_artifact_names(
            run_id=run_id,
            module="autorunner",
            config_file=config_file,
            config_data=config_data,
            artifacts=artifacts,
        )
        primary_backtester = self._select_primary_artifact(
            artifacts, "backtester_parquet"
        )
        dataloader_health = self._build_dataloader_health(
            run_id=run_id,
            dataloader_config=config_data.dataloader_config,
            data=data,
            primary_artifact=primary_backtester,
        )
        self.registry.write_snapshot_file(
            run_id, "dataloader_health.json", dataloader_health
        )
        data_lineage_manifest = self._write_data_lineage_manifest(
            run_id=run_id,
            module="autorunner",
            dataloader_config=config_data.dataloader_config,
            data=data,
            raw_config=raw_config,
            primary_artifact=primary_backtester,
            dataloader_health=dataloader_health,
        )
        lineage_path = self.registry.build_run_paths(run_id)["data_lineage_manifest"]
        artifacts.append(lineage_path)
        artifacts.extend(
            [
                run_paths["snapshot_dir"] / "market_data_bundle_ref.json",
                market_data_bundle.manifest_path,
                *market_data_bundle.artifact_paths(),
            ]
        )
        if stat_summary is not None:
            self.registry.write_snapshot_file(
                run_id, "statanalyser_summary.json", stat_summary
            )
        artifact_manifest = self._build_artifact_manifest(run_id, artifacts)
        chart_artifacts = self._write_backtest_chart_payloads(run_id, artifacts)
        if chart_artifacts:
            artifact_manifest["artifacts"].extend(chart_artifacts)
        self.registry.write_artifact_manifest(run_id, artifact_manifest)
        data_lineage_manifest = self._finalize_data_lineage_manifest_links(
            run_id,
            data_lineage_manifest,
        )

        emit("app_export", "Finalizing app registry")
        self._mark_stage(
            stage_status,
            "app_export",
            "completed",
            "Registry and manifests written",
        )
        sync_live_state("Registry and manifests written")
        final_status = "completed"
        if any(
            item["status"] == "failed" and item["optional"]
            for item in stage_status["stages"]
        ):
            final_status = "partial"
        identity = self._identity_for_config_data(
            run_id, "autorunner", config_file, config_data
        )
        registry_payload.update(
            {
                "status": final_status,
                "completed_at": self._now_iso(),
                "config_filename": config_file.name,
                "canonical_config_filename": canonical_config_filename(identity),
                "symbol": self._extract_symbol(config_data.dataloader_config),
                **self._registry_time_contract(
                    config_data.dataloader_config,
                    raw_config,
                ),
                "strategy_mode": str(
                    config_data.backtester_config.get("strategy_mode", "auto")
                ),
                "semantic_label": canonical_stem(identity),
                "display_label": config_meta.get("display_label")
                or display_identity_label(identity, id_prefix="run"),
                "run_type": config_meta.get("run_type"),
                "is_default": config_meta.get("is_default") is True,
                "warning_count": len(dataloader_health.get("warnings", [])),
                "error_count": 0,
                "stage_status_path": str(run_paths["stage_status"]),
                "lineage_status": data_lineage_manifest.get("lineage_status"),
                "audit_summary": {
                    "source_audit_id": dataloader_health.get("source_audit_id"),
                    "warning_count": len(dataloader_health.get("warnings", [])),
                },
                "artifacts_ready": sum(
                    1
                    for item in artifact_manifest["artifacts"]
                    if item["status"] == "ready"
                ),
                "artifacts_total": len(artifact_manifest["artifacts"]),
                "warnings": dataloader_health.get("warnings", []),
                "errors": [],
            }
        )
        self.registry.write_stage_status(run_id, stage_status)
        self.registry.write_registry_entry(registry_payload)
        return {"run_id": run_id, "status": final_status}

    @staticmethod
    def _load_json_config(config_file: Path) -> Dict[str, Any]:
        try:
            payload = json.loads(Path(config_file).read_text(encoding="utf-8-sig"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Unable to read config {config_file}: {exc}") from exc
        if not isinstance(payload, dict):
            raise ValueError(f"Config {config_file} must contain a JSON object")
        return payload

    def _workflow_strategy_run_path(
        self,
        raw_config: Dict[str, Any],
        *,
        config_file: Path,
    ) -> str:
        return resolve_wfa_strategy_run_path(
            raw_config,
            source_path=config_file,
            repo_root=self.repo_root,
        )

    @staticmethod
    def _is_strategy_run_config(config: Dict[str, Any]) -> bool:
        schema_version = dict(config or {}).get("schema_version")
        return bool(is_strategy_run_schema_version(schema_version))

    @staticmethod
    def _strategy_run_mode(config: Dict[str, Any]) -> str:
        platform = _RunOrchestrationMixin._dict_or_empty(config.get("platform"))
        return str(platform.get("strategy_mode_id") or "").strip().lower()

    @classmethod
    def _running_stage_message(cls, base: str, config: Dict[str, Any]) -> str:
        candidate_count = cls._display_parameter_candidate_count(config)
        details: List[str] = []
        if candidate_count > 1:
            details.append(
                f"parameter matrix with {candidate_count} parameter candidates"
            )
            details.append("Rust full-matrix candidate evaluation")
            details.append("building full result artifacts")
        if not details:
            return base
        return f"{base}: " + "; ".join(details)

    @classmethod
    def _display_parameter_candidate_count(cls, config: Dict[str, Any]) -> int:
        strategy_run_config = cls._embedded_strategy_run_config(config)
        profile_config = strategy_run_config or config
        raw_count = cls._parameter_candidate_count(profile_config)
        if raw_count <= 1:
            return raw_count

        optimizer = cls._dict_or_empty(config.get("optimizer"))
        raw_budget = cls._first_present(
            optimizer.get("max_candidates"),
            optimizer.get("candidate_limit"),
            optimizer.get("n_trials"),
            config.get("max_candidates"),
            config.get("candidate_limit"),
        )
        budget = cls._positive_int(raw_budget, default=0)
        if budget <= 0:
            return raw_count
        return min(raw_count, budget)

    @staticmethod
    def _first_present(*values: Any) -> Any:
        for value in values:
            if value is not None:
                return value
        return None

    @staticmethod
    def _positive_int(value: Any, *, default: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return default
        return parsed if parsed > 0 else default

    @classmethod
    def _config_run_profile(cls, config: Dict[str, Any]) -> str:
        if not isinstance(config, dict):
            return "unknown config"
        strategy_run_config = cls._embedded_strategy_run_config(config)
        profile_config = strategy_run_config or config
        mode = cls._strategy_run_mode(profile_config) or str(
            config.get("engine") or config.get("module") or "config"
        )
        platform = cls._dict_or_empty(profile_config.get("platform"))
        strategy_profile = str(platform.get("strategy_profile_id") or "").strip()
        symbols = cls._symbols_for_message(profile_config)
        provider = cls._provider_for_message(profile_config)
        candidates = cls._parameter_candidate_count(profile_config)
        parts = [f"mode={mode}"]
        if strategy_profile:
            parts.append(f"profile={strategy_profile}")
        if symbols:
            parts.append(f"symbols={','.join(symbols[:6])}")
            if len(symbols) > 6:
                parts.append(f"+{len(symbols) - 6} more")
        if provider:
            parts.append(f"provider={provider}")
        if candidates > 1:
            parts.append(f"candidates={candidates}")
        return "; ".join(parts)

    @classmethod
    def _data_request_profile(cls, config: Dict[str, Any]) -> str:
        strategy_run_config = cls._embedded_strategy_run_config(config) or config
        symbols = cls._symbols_for_message(strategy_run_config)
        provider = cls._provider_for_message(strategy_run_config)
        parts = ["source=MarketDataBundle dataloader"]
        if provider:
            parts.append(f"provider={provider}")
        if symbols:
            parts.append(f"symbols={','.join(symbols[:6])}")
            if len(symbols) > 6:
                parts.append(f"+{len(symbols) - 6} more")
        return "; ".join(parts)

    @classmethod
    def _embedded_strategy_run_config(cls, config: Dict[str, Any]) -> Dict[str, Any]:
        if not isinstance(config, dict):
            return {}
        if cls._is_strategy_run_config(config):
            return config
        value = config.get("strategy_run_config")
        if isinstance(value, dict):
            return value
        backtester = cls._dict_or_empty(config.get("backtester"))
        value = backtester.get("strategy_run_config")
        if isinstance(value, dict):
            return value
        return {}

    @classmethod
    def _symbols_for_message(cls, config: Dict[str, Any]) -> List[str]:
        universe = cls._dict_or_empty(config.get("universe"))
        symbols = universe.get("symbols")
        if isinstance(symbols, list):
            return [str(item) for item in symbols if str(item).strip()]
        data = cls._dict_or_empty(config.get("data"))
        symbol = data.get("symbol")
        return [str(symbol)] if symbol else []

    @classmethod
    def _provider_for_message(cls, config: Dict[str, Any]) -> str:
        data = cls._dict_or_empty(config.get("data"))
        provider = data.get("provider") or data.get("source")
        if provider:
            return str(provider)
        dataloader = cls._dict_or_empty(config.get("dataloader"))
        provider = dataloader.get("provider") or dataloader.get("source")
        return str(provider) if provider else ""

    @staticmethod
    def _backtest_result_message(backtest_results: Dict[str, Any]) -> str:
        engine = str(backtest_results.get("resolved_engine_mode") or "unknown")
        raw_matrix = backtest_results.get("portfolio_matrix_summary")
        matrix: Dict[str, Any] = (
            dict(raw_matrix) if isinstance(raw_matrix, dict) else {}
        )
        portfolio_results = list(backtest_results.get("portfolio_results", []) or [])
        variant_count = int(matrix.get("variant_count") or len(portfolio_results))
        row_count = int(matrix.get("row_count") or 0)
        retained = int(matrix.get("retained_result_count") or len(portfolio_results))
        compact = int(matrix.get("compact_result_count") or 0)
        fast_paths = []
        for result in portfolio_results[:3]:
            validation = getattr(result, "validation_report", {})
            if isinstance(validation, dict):
                fast_path = str(validation.get("accounting_fast_path") or "").strip()
                if fast_path and fast_path not in fast_paths:
                    fast_paths.append(fast_path)
        artifacts = len(backtest_results.get("exported_files", []) or [])
        parts = [f"Backtest completed: engine={engine}"]
        if variant_count:
            parts.append(f"candidates={variant_count}")
        if row_count:
            parts.append(f"matrix_rows={row_count}")
        if retained:
            parts.append(f"full_results={retained}")
        if compact:
            parts.append(f"compact={compact}")
        if fast_paths:
            parts.append("backend=" + ",".join(fast_paths))
        if artifacts:
            parts.append(f"artifacts={artifacts}")
        return "; ".join(parts)

    @staticmethod
    def _wfa_result_message(results: Dict[str, Any]) -> str:
        metadata = (
            results.get("metadata") if isinstance(results.get("metadata"), dict) else {}
        )
        selected = results.get("selected_optimum")
        diagnostics = results.get("candidate_diagnostics")
        selected_rows = _RunOrchestrationMixin._len_or_zero(selected)
        diagnostic_rows = _RunOrchestrationMixin._len_or_zero(diagnostics)
        backend_counts = (
            metadata.get("train_backend_counts") if isinstance(metadata, dict) else {}
        )
        backend = ""
        if isinstance(backend_counts, dict) and backend_counts:
            backend = ",".join(
                f"{key}x{value}" for key, value in backend_counts.items()
            )
        window_count = (
            int(metadata.get("window_count") or 0) if isinstance(metadata, dict) else 0
        )
        candidate_count = (
            int(metadata.get("candidate_count") or 0)
            if isinstance(metadata, dict)
            else 0
        )
        parts = ["WFA completed"]
        if window_count:
            parts.append(f"windows={window_count}")
        if candidate_count:
            parts.append(f"train_candidates={candidate_count}/window")
        if selected_rows:
            parts.append(f"selected_rows={selected_rows}")
        if diagnostic_rows:
            parts.append(f"diagnostic_rows={diagnostic_rows}")
        if backend:
            parts.append(f"train_backend={backend}")
        return "; ".join(parts)

    @staticmethod
    def _len_or_zero(value: Any) -> int:
        try:
            return len(value) if value is not None else 0
        except TypeError:
            return 0

    @classmethod
    def _parameter_candidate_count(cls, config: Dict[str, Any]) -> int:
        domains = config.get("parameter_domains") if isinstance(config, dict) else {}
        if not isinstance(domains, dict) or not domains:
            return 0
        count = 1
        for spec in domains.values():
            values = cls._parameter_domain_values(spec)
            if not values:
                continue
            count *= len(values)
        return count

    @staticmethod
    def _parameter_domain_values(spec: Any) -> List[Any]:
        if isinstance(spec, list):
            return list(spec)
        if not isinstance(spec, dict):
            return []
        if isinstance(spec.get("values"), list):
            return list(spec["values"])
        if str(spec.get("type", "")).lower() == "range" or {"start", "end"}.issubset(
            spec.keys()
        ):
            try:
                start_raw = spec.get("start")
                end_raw = spec.get("end")
                if start_raw is None or end_raw is None:
                    return []
                start = int(start_raw)
                end = int(end_raw)
                step = int(spec.get("step") or 1)
            except (TypeError, ValueError):
                return []
            if step == 0:
                return []
            if start <= end and step > 0:
                return list(range(start, end + 1, step))
            if start >= end and step < 0:
                return list(range(start, end - 1, step))
        return []

    @staticmethod
    def _stage_is_completed(stage_status: Dict[str, Any], stage_name: str) -> bool:
        for item in stage_status.get("stages", []):
            if item.get("stage") == stage_name:
                return item.get("status") == "completed"
        return False

    def run_statanalyser_config(
        self,
        config_path: str,
        emit: Callable[[str, str], None],
    ) -> Dict[str, Any]:
        run_id = self._new_run_id()
        run_paths = self.registry.build_run_paths(run_id)
        config_file = Path(config_path).resolve()
        config_meta = self._load_app_config_metadata(config_file)
        stage_status = self._new_stage_status(run_id, "statanalyser")
        registry_payload = self._base_registry(
            run_id=run_id,
            module="statanalyser",
            entrypoint="app-run-center",
            status="running",
        )
        registry_payload["config_snapshot_dir"] = str(run_paths["snapshot_dir"])
        registry_payload["artifact_manifest_path"] = str(run_paths["artifact_manifest"])
        registry_payload["dataloader_health_path"] = str(run_paths["dataloader_health"])
        registry_payload["data_lineage_manifest_path"] = str(
            run_paths["data_lineage_manifest"]
        )
        self.registry.write_registry_entry(registry_payload)
        self.registry.write_stage_status(run_id, stage_status)

        emit(
            "config_validation",
            f"Validating {config_file.name} | {self._config_run_profile(self._load_json_config(config_file))}",
        )
        validator = _autorunner_config_validator_cls()()
        if not validator.validate_config(str(config_file)):
            validation_errors = validator.get_validation_errors(str(config_file))
            message = (
                f"Validation failed for {config_file.name}: "
                + "; ".join(validation_errors)
                if validation_errors
                else f"Validation failed for {config_file.name}"
            )
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="config_validation",
                message=message,
            )

        loader = _autorunner_config_loader_cls()()
        config_data = loader.load_config(str(config_file))
        if config_data is None:
            raise RuntimeError(f"Unable to load statanalyser config: {config_file}")
        self._prepare_managed_statanalyser_outputs(run_id, config_data)
        self._mark_stage(stage_status, "config_validation", "completed", "Config valid")
        self._write_run_snapshot(
            run_id,
            config_data=config_data,
            module="statanalyser",
            execution_plan_path=None,
        )

        emit("dataloader", "Loading data")
        data_loader = _autorunner_data_loader_cls()(logger=self.logger)
        full_dataloader_config = {
            **config_data.dataloader_config,
            "__config_file_path": config_data.file_path,
        }
        data = data_loader.load_data(full_dataloader_config)
        if data is None:
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="dataloader",
                message="dataloader failed",
            )
        self._mark_stage(
            stage_status,
            "dataloader",
            "completed",
            f"Loaded {len(data)} rows",
        )
        self._mark_stage(
            stage_status,
            "backtester",
            "skipped",
            "Backtester skipped for statanalyser-only run",
        )
        self._mark_stage(
            stage_status,
            "metricstracker",
            "skipped",
            "Metricstracker skipped for statanalyser-only run",
        )
        self._mark_stage(
            stage_status,
            VALIDATION_WORKFLOW_CANONICAL,
            "skipped",
            "WFA skipped for statanalyser-only run",
        )

        stat_summary = self._run_statanalyser_stage(
            stage_status,
            data,
            config_data,
            emit,
        )
        self.registry.write_snapshot_file(
            run_id,
            "statanalyser_summary.json",
            stat_summary or {},
        )

        artifacts = self._collect_statanalyser_artifacts(stat_summary)
        artifacts = self._normalize_managed_artifact_names(
            run_id=run_id,
            module="statanalyser",
            config_file=config_file,
            config_data=config_data,
            artifacts=artifacts,
        )
        dataloader_health = self._build_dataloader_health(
            run_id=run_id,
            dataloader_config=config_data.dataloader_config,
            data=data,
            primary_artifact=None,
        )
        self.registry.write_snapshot_file(
            run_id,
            "dataloader_health.json",
            dataloader_health,
        )
        raw_config = self._load_json_config(config_file)
        data_lineage_manifest = self._write_data_lineage_manifest(
            run_id=run_id,
            module="statanalyser",
            dataloader_config=config_data.dataloader_config,
            data=data,
            raw_config=raw_config,
            primary_artifact=None,
            dataloader_health=dataloader_health,
        )
        lineage_path = self.registry.build_run_paths(run_id)["data_lineage_manifest"]
        artifacts.append(lineage_path)
        artifact_manifest = self._build_artifact_manifest(run_id, artifacts)
        self.registry.write_artifact_manifest(run_id, artifact_manifest)
        data_lineage_manifest = self._finalize_data_lineage_manifest_links(
            run_id,
            data_lineage_manifest,
        )

        emit("app_export", "Finalizing app registry")
        self._mark_stage(
            stage_status,
            "app_export",
            "completed",
            "Registry and manifests written",
        )
        final_status = "completed"
        if any(
            item["status"] == "failed" and item["optional"]
            for item in stage_status["stages"]
        ):
            final_status = "partial"
        identity = self._identity_for_config_data(
            run_id, "statanalyser", config_file, config_data
        )
        registry_payload.update(
            {
                "status": final_status,
                "completed_at": self._now_iso(),
                "config_filename": config_file.name,
                "canonical_config_filename": canonical_config_filename(identity),
                "symbol": self._extract_symbol(config_data.dataloader_config),
                **self._registry_time_contract(
                    config_data.dataloader_config,
                    raw_config,
                ),
                "strategy_mode": str(
                    config_data.backtester_config.get("strategy_mode", "auto")
                ),
                "semantic_label": canonical_stem(identity),
                "display_label": config_meta.get("display_label")
                or display_identity_label(identity, id_prefix="run"),
                "run_type": config_meta.get("run_type"),
                "warning_count": len(dataloader_health.get("warnings", [])),
                "error_count": 0 if stat_summary is not None else 1,
                "stage_status_path": str(run_paths["stage_status"]),
                "lineage_status": data_lineage_manifest.get("lineage_status"),
                "audit_summary": {
                    "source_audit_id": dataloader_health.get("source_audit_id"),
                    "warning_count": len(dataloader_health.get("warnings", [])),
                },
                "artifacts_ready": sum(
                    1
                    for item in artifact_manifest["artifacts"]
                    if item["status"] == "ready"
                ),
                "artifacts_total": len(artifact_manifest["artifacts"]),
                "warnings": dataloader_health.get("warnings", []),
                "errors": [] if stat_summary is not None else ["statanalyser failed"],
            }
        )
        self.registry.write_stage_status(run_id, stage_status)
        self.registry.write_registry_entry(registry_payload)
        return {"run_id": run_id, "status": final_status}

    def run_wfa_config(
        self,
        config_path: str,
        emit: Callable[[str, str], None],
    ) -> Dict[str, Any]:
        (
            WFAConfigLoader,
            WFAConfigValidator,
            ResultsExporter,
            WalkForwardEngine,
        ) = self._wfa_dependencies()
        run_id = self._new_run_id()
        run_paths = self.registry.build_run_paths(run_id)
        config_file = Path(config_path).resolve()
        config_meta = self._load_app_config_metadata(config_file)
        stage_status = self._new_stage_status(run_id, VALIDATION_WORKFLOW_CANONICAL)
        registry_payload = self._base_registry(
            run_id=run_id,
            module=VALIDATION_WORKFLOW_CANONICAL,
            entrypoint="app-run-center",
            status="running",
        )
        registry_payload["config_snapshot_dir"] = str(run_paths["snapshot_dir"])
        registry_payload["artifact_manifest_path"] = str(run_paths["artifact_manifest"])
        registry_payload["dataloader_health_path"] = str(run_paths["dataloader_health"])
        registry_payload["data_lineage_manifest_path"] = str(
            run_paths["data_lineage_manifest"]
        )
        self.registry.write_registry_entry(registry_payload)
        self.registry.write_stage_status(run_id, stage_status)

        emit("config_validation", f"Validating {config_file.name}")
        validator = WFAConfigValidator()
        if not validator.validate_config(str(config_file)):
            validation_errors = validator.get_validation_errors(str(config_file))
            message = (
                f"Validation failed for {config_file.name}: "
                + "; ".join(validation_errors)
                if validation_errors
                else f"Validation failed for {config_file.name}"
            )
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="config_validation",
                message=message,
            )

        loader = WFAConfigLoader()
        config_data = loader.load_config(str(config_file))
        if config_data is None:
            raise RuntimeError(f"Unable to load WFA config: {config_file}")
        managed_root = (
            self.registry.build_run_paths(run_id)["snapshot_dir"]
            / "managed_artifacts"
            / VALIDATION_WORKFLOW_CANONICAL
        )
        managed_root.mkdir(parents=True, exist_ok=True)
        self._mark_stage(stage_status, "config_validation", "completed", "Config valid")
        self.registry.write_stage_status(run_id, stage_status)
        self._write_run_snapshot(
            run_id,
            config_data=config_data,
            module=VALIDATION_WORKFLOW_CANONICAL,
            execution_plan_path=None,
        )

        embedded_strategy_run_config = (
            config_data.backtester_config.get("strategy_run_config") or {}
        )
        wfa_runtime_message_config = {
            **self._dict_or_empty(embedded_strategy_run_config),
            "optimizer": self._dict_or_empty(config_data.wfa_config.get("optimizer")),
            "max_candidates": config_data.wfa_config.get("max_candidates"),
            "candidate_limit": config_data.wfa_config.get("candidate_limit"),
        }
        emit(
            VALIDATION_WORKFLOW_CANONICAL,
            self._running_stage_message("Running WFA", wfa_runtime_message_config),
        )
        self._mark_stage(
            stage_status,
            VALIDATION_WORKFLOW_CANONICAL,
            "running",
            self._running_stage_message("Running WFA", wfa_runtime_message_config),
        )
        self.registry.write_stage_status(run_id, stage_status)
        engine = WalkForwardEngine(
            config_data,
            logger=self.logger,
            market_data_bundle_root=run_paths["snapshot_dir"] / "market_data_bundle",
        )
        results = engine.run()
        if not results:
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name=VALIDATION_WORKFLOW_CANONICAL,
                message="validation_workflow failed",
            )
        if not self._wfa_results_have_successful_windows(results):
            failure_message = self._summarize_wfa_failure(results)
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name=VALIDATION_WORKFLOW_CANONICAL,
                message=failure_message,
            )
        bundle_ref = self._dict_or_empty(results.get("market_data_bundle"))
        market_data_bundle = MarketDataBundleV3.open(
            str(bundle_ref.get("manifest_path") or "")
        )
        market_data_manifest = market_data_bundle.read_manifest()
        wfa_data = market_data_bundle.primary_frame()
        registry_payload["market_data_bundle_id"] = market_data_manifest["bundle_id"]
        registry_payload["market_data_bundle_hash"] = market_data_bundle.content_hash
        registry_payload["market_data_bundle_manifest"] = str(
            market_data_bundle.manifest_path
        )
        self.registry.write_snapshot_file(
            run_id,
            "market_data_bundle_ref.json",
            {
                "schema_version": market_data_manifest["schema_version"],
                "bundle_id": market_data_manifest["bundle_id"],
                "content_hash": market_data_bundle.content_hash,
                "manifest_path": str(market_data_bundle.manifest_path),
            },
        )
        if self._is_unified_wfa_payload(results):
            self._export_unified_wfa_payload(results, managed_root, run_id=run_id)
        else:
            exporter = ResultsExporter(
                results,
                output_dir=managed_root,
                config_data=config_data,
                logger=self.logger,
                data=results.get("data") if isinstance(results, dict) else None,
            )
            exporter.export()
        self._mark_stage(
            stage_status,
            VALIDATION_WORKFLOW_CANONICAL,
            "completed",
            self._wfa_result_message(results),
        )
        emit(VALIDATION_WORKFLOW_CANONICAL, self._wfa_result_message(results))

        artifacts = self._collect_directory_artifacts(managed_root)
        artifacts = self._normalize_managed_artifact_names(
            run_id=run_id,
            module=VALIDATION_WORKFLOW_CANONICAL,
            config_file=config_file,
            config_data=config_data,
            artifacts=artifacts,
        )
        primary_wfa = self._select_primary_artifact(artifacts, "wfa_parquet")
        dataloader_health = self._build_dataloader_health(
            run_id=run_id,
            dataloader_config=config_data.dataloader_config,
            data=wfa_data,
            primary_artifact=primary_wfa,
        )
        self.registry.write_snapshot_file(
            run_id, "dataloader_health.json", dataloader_health
        )
        raw_config = self._load_json_config(config_file)
        lineage_raw_config = self._lineage_raw_config_with_embedded_strategy_run(
            raw_config,
            config_file,
        )
        data_lineage_manifest = self._write_data_lineage_manifest(
            run_id=run_id,
            module=VALIDATION_WORKFLOW_CANONICAL,
            dataloader_config=config_data.dataloader_config,
            data=wfa_data,
            raw_config=lineage_raw_config,
            primary_artifact=primary_wfa,
            wfa_results=results,
            wfa_engine=engine,
            dataloader_health=dataloader_health,
        )
        lineage_path = self.registry.build_run_paths(run_id)["data_lineage_manifest"]
        artifacts.append(lineage_path)
        artifacts.extend(
            [
                run_paths["snapshot_dir"] / "market_data_bundle_ref.json",
                market_data_bundle.manifest_path,
                *market_data_bundle.artifact_paths(),
            ]
        )
        artifact_manifest = self._build_artifact_manifest(run_id, artifacts)
        chart_artifacts = self._write_wfa_chart_payloads(run_id, artifacts)
        if chart_artifacts:
            artifact_manifest["artifacts"].extend(chart_artifacts)
        self.registry.write_artifact_manifest(run_id, artifact_manifest)
        data_lineage_manifest = self._finalize_data_lineage_manifest_links(
            run_id,
            data_lineage_manifest,
        )

        emit("app_export", "Finalizing app registry")
        self._mark_stage(
            stage_status,
            "app_export",
            "completed",
            "Registry and manifests written",
        )
        identity = self._identity_for_config_data(
            run_id, VALIDATION_WORKFLOW_CANONICAL, config_file, config_data
        )
        registry_payload.update(
            {
                "status": "completed",
                "completed_at": self._now_iso(),
                "config_filename": config_file.name,
                "canonical_config_filename": canonical_config_filename(identity),
                "symbol": self._extract_symbol(config_data.dataloader_config),
                **self._registry_time_contract(
                    config_data.dataloader_config,
                    raw_config,
                ),
                "strategy_mode": str(
                    config_data.backtester_config.get("strategy_mode", "auto")
                ),
                "semantic_label": canonical_stem(identity),
                "display_label": config_meta.get("display_label")
                or display_identity_label(identity, id_prefix="run"),
                "run_type": config_meta.get("run_type"),
                "warning_count": len(dataloader_health.get("warnings", [])),
                "error_count": 0,
                "stage_status_path": str(run_paths["stage_status"]),
                "lineage_status": data_lineage_manifest.get("lineage_status"),
                "audit_summary": {
                    "source_audit_id": dataloader_health.get("source_audit_id"),
                    "warning_count": len(dataloader_health.get("warnings", [])),
                },
                "artifacts_ready": sum(
                    1
                    for item in artifact_manifest["artifacts"]
                    if item["status"] == "ready"
                ),
                "artifacts_total": len(artifact_manifest["artifacts"]),
                "warnings": dataloader_health.get("warnings", []),
                "errors": [],
            }
        )
        self.registry.write_stage_status(run_id, stage_status)
        self.registry.write_registry_entry(registry_payload)
        return {"run_id": run_id, "status": "completed"}

    @staticmethod
    def _wfa_results_have_successful_windows(results: Any) -> bool:
        if not isinstance(results, dict):
            return False
        selected = results.get("selected_optimum")
        if isinstance(selected, pd.DataFrame):
            return not selected.empty
        if isinstance(selected, list):
            return bool(selected)
        by_objective = results.get("results_by_objective", {})
        if not isinstance(by_objective, dict):
            return False
        for objective_rows in by_objective.values():
            if isinstance(objective_rows, list) and objective_rows:
                return True
        return False

    @staticmethod
    def _is_unified_wfa_payload(results: Any) -> bool:
        if not isinstance(results, dict):
            return False
        return "selected_optimum" in results or "candidate_diagnostics" in results

    @staticmethod
    def _export_unified_wfa_payload(
        results: Dict[str, Any],
        output_dir: Path,
        *,
        run_id: str = "",
    ) -> None:
        from backtester.MultiAssetPortfolioExporter_backtester import (
            MultiAssetPortfolioExporterBacktester,
        )

        output_dir.mkdir(parents=True, exist_ok=True)
        selected = results.get("selected_optimum")
        selected_frame = selected.copy() if isinstance(selected, pd.DataFrame) else None
        window_backtest_refs: Dict[tuple[int, str], Dict[str, str]] = {}
        wfa_config = (
            results.get("wfa_config", {})
            if isinstance(results.get("wfa_config"), dict)
            else {}
        )
        outputs_cfg = (
            wfa_config.get("outputs", {})
            if isinstance(wfa_config.get("outputs"), dict)
            else {}
        )
        if bool(outputs_cfg.get("window_backtests", False)):
            window_output_dir = output_dir / "window_backtests"
            for item in results.get("window_backtests", []) or []:
                if not isinstance(item, dict):
                    continue
                result = item.get("oos_result")
                if result is None:
                    continue
                window_id = int(item.get("window_id") or 0)
                objective = str(item.get("objective") or "")
                backtest_id = str(item.get("backtest_id") or "").strip()
                if not backtest_id:
                    raise ValueError("WFA window backtest_id is required")
                candidate_id = validate_canonical_candidate_id(
                    getattr(result, "strategy_id", "")
                )
                result_config = getattr(result, "config", None)
                if (
                    not isinstance(result_config, dict)
                    or str(result_config.get("strategy_id") or "") != candidate_id
                ):
                    raise ValueError(
                        "WFA window Python strategy_id does not match Rust candidate_id"
                    )
                exported_paths = MultiAssetPortfolioExporterBacktester(
                    result=result,
                    output_dir=window_output_dir,
                    run_id=backtest_id,
                    export_csv=False,
                ).export()
                if exported_paths and backtest_id:
                    window_backtest_refs[(window_id, objective)] = {
                        "run_id": str(run_id),
                        "backtest_id": backtest_id,
                    }

        if (
            selected_frame is not None
            and not selected_frame.empty
            and window_backtest_refs
        ):
            linked_run_ids: List[str] = []
            linked_backtest_ids: List[str] = []
            for row in selected_frame.itertuples(index=False):
                window_id = int(getattr(row, "window_id", 0) or 0)
                objective = str(getattr(row, "objective", "") or "")
                ref = window_backtest_refs.get((window_id, objective), {})
                linked_run_ids.append(str(ref.get("run_id", "")))
                linked_backtest_ids.append(str(ref.get("backtest_id", "")))
            selected_frame["linked_backtest_run_id"] = linked_run_ids
            selected_frame["linked_backtest_id"] = linked_backtest_ids

        if isinstance(selected_frame, pd.DataFrame) and not selected_frame.empty:
            objectives = selected_frame.get("objective")
            objective_values = (
                sorted({str(item) for item in objectives.dropna().tolist()})
                if objectives is not None
                else ["all"]
            )
            for objective in objective_values or ["all"]:
                if objective == "all" or "objective" not in selected_frame.columns:
                    subset = selected_frame.copy()
                else:
                    subset = selected_frame[
                        selected_frame["objective"].astype(str) == objective
                    ].copy()
                if subset.empty:
                    continue
                subset.to_parquet(
                    output_dir / f"wfa_unified_selected_optimum_{objective}.parquet",
                    index=False,
                )
        diagnostics = results.get("candidate_diagnostics")
        if isinstance(diagnostics, pd.DataFrame) and not diagnostics.empty:
            diagnostics.to_parquet(
                output_dir / "wfa_unified_candidate_diagnostics.parquet",
                index=False,
            )
        metadata = dict(results.get("metadata") or {})
        metadata.update(
            {
                "schema_version": metadata.get(
                    "schema_version", "unified_portfolio_wfa_result.v1"
                ),
                "row_contract": metadata.get(
                    "row_contract", "selected_optimum_per_window"
                ),
            }
        )
        (output_dir / "wfa_unified_metadata.json").write_text(
            json.dumps(metadata, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

    @staticmethod
    def _summarize_wfa_failure(results: Any) -> str:
        if not isinstance(results, dict):
            return "validation_workflow failed with no usable results"
        failure_summary = results.get("failure_summary")
        if isinstance(failure_summary, dict) and failure_summary:
            parts = [f"{reason}: {count}" for reason, count in failure_summary.items()]
            return "validation_workflow produced no successful windows; " + "; ".join(
                parts
            )
        return "validation_workflow produced no successful windows"

    def _run_metrics_stage(
        self,
        stage_status: Dict[str, Any],
        backtest_results: Dict[str, Any],
        metricstracker_config: Dict[str, Any],
        emit: Callable[[str, str], None],
        *,
        metrics_context: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        emit("metricstracker", "Running metrics | Rust metrics parquet exporter")
        try:
            summary = _autorunner_metrics_runner_cls()(logger=self.logger).run(
                backtest_results,
                metricstracker_config,
                metrics_context=metrics_context,
            )
            if not isinstance(summary, dict) or not summary.get("executed"):
                raise RuntimeError(
                    "metricstracker did not execute the canonical metrics export"
                )
            processed_count = int(summary.get("success", 0) or 0)
            failed_count = int(summary.get("failed", 0) or 0)
            if processed_count != 1 or failed_count != 0:
                raise RuntimeError(
                    "metricstracker requires exactly one successful canonical "
                    f"metrics export; success={processed_count}, failed={failed_count}"
                )
            message = "Metrics export completed: 1 canonical parquet processed"
            self._mark_stage(
                stage_status,
                "metricstracker",
                "completed",
                message,
            )
            emit("metricstracker", message)
            return summary
        except Exception as exc:
            self._mark_stage(stage_status, "metricstracker", "failed", str(exc))
            emit("metricstracker", f"Metrics export failed: {exc}")
            raise

    @staticmethod
    def _benchmark_symbol(raw_config: Dict[str, Any]) -> str:
        data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        benchmark = data.get("benchmark") or raw_config.get("benchmark") or {}
        if isinstance(benchmark, dict):
            return str(benchmark.get("symbol") or "").strip()
        return str(benchmark or "").strip()

    def _run_result_validation_stage(
        self,
        *,
        run_id: str,
        stage_status: Dict[str, Any],
        backtest_results: Dict[str, Any],
        emit: Callable[[str, str], None],
    ) -> Dict[str, Any]:
        emit("valid", "Validating canonical Rust result contracts")
        self._mark_stage(
            stage_status,
            "valid",
            "running",
            "Checking every backtest result",
        )
        matrix_summary = self._dict_or_empty(
            backtest_results.get("portfolio_matrix_summary")
        )
        matrix_rows = [
            row for row in matrix_summary.get("rows", []) if isinstance(row, dict)
        ]
        reports: List[Dict[str, Any]] = []
        if matrix_rows:
            reports = [
                self._required_result_validation(row.get("result_validation"))
                for row in matrix_rows
            ]
            expected_count = int(
                matrix_summary.get("variant_count") or len(matrix_rows)
            )
            if len(reports) != expected_count:
                raise ValueError(
                    f"validator coverage mismatch: expected {expected_count}, received {len(reports)}"
                )
        else:
            portfolio_results = [
                result
                for result in backtest_results.get("portfolio_results", [])
                if result is not None
            ]
            reports = [
                self._required_result_validation(
                    self._dict_or_empty(getattr(result, "validation_report", {})).get(
                        "result_validation"
                    )
                )
                for result in portfolio_results
            ]
        if not reports:
            raise ValueError("backtester produced no ResultValidationReport.v1")

        payload = {
            "schema_version": "result_validation_batch.v1",
            "status": "valid",
            "validated_results": len(reports),
            "result_hashes": [str(report["result_hash"]) for report in reports],
            "reports": reports,
        }
        self.registry.write_snapshot_file(
            run_id, "result_validation_report.json", payload
        )
        message = f"Validated {len(reports)} backtest result(s)"
        self._mark_stage(stage_status, "valid", "completed", message)
        emit("valid", message)
        return payload

    @staticmethod
    def _required_result_validation(payload: Any) -> Dict[str, Any]:
        report = payload if isinstance(payload, dict) else {}
        result_hash = str(report.get("result_hash") or "")
        if (
            report.get("schema_version") != "result_validation_report.v1"
            or report.get("status") != "valid"
            or len(result_hash) != 64
            or any(character not in "0123456789abcdef" for character in result_hash)
        ):
            raise ValueError("missing or invalid ResultValidationReport.v1")
        return report

    def _run_statanalyser_stage(
        self,
        stage_status: Dict[str, Any],
        data: pd.DataFrame,
        config_data: Any,
        emit: Callable[[str, str], None],
    ) -> Optional[Dict[str, Any]]:
        emit(
            "statanalyser",
            "Running statanalyser | summary statistics and platform tables",
        )
        try:
            summary = _autorunner_statanalyser_runner_cls()(logger=self.logger).run(
                data,
                {
                    "dataloader": config_data.dataloader_config,
                    "backtester": config_data.backtester_config,
                    "metricstracker": config_data.metricstracker_config,
                    "statanalyser": config_data.statanalyser_config,
                },
            )
            stage_state = "completed" if summary else "skipped"
            self._mark_stage(
                stage_status,
                "statanalyser",
                stage_state,
                "StatAnalyser stage finished",
            )
            emit("statanalyser", "StatAnalyser stage finished")
            return summary
        except Exception as exc:  # pragma: no cover - defensive
            self._mark_stage(stage_status, "statanalyser", "failed", str(exc))
            return None

    @staticmethod
    def _build_strategy_display_label(
        *,
        semantic_combo: Dict[str, Any],
        semantic_run_label: Any,
        strategy_id: Any,
        backtest_id: Any,
    ) -> str:
        if isinstance(semantic_combo, dict) and semantic_combo:
            return " | ".join(
                f"{key}={semantic_combo[key]}" for key in sorted(semantic_combo.keys())
            )
        if isinstance(semantic_run_label, str) and semantic_run_label.strip():
            return semantic_run_label.strip()
        if isinstance(strategy_id, str) and strategy_id.strip():
            return strategy_id.strip()
        return f"Strategy {str(backtest_id or '')[:8]}"

    def _resolve_contract_ref(
        self,
        raw_path: Any,
        config_file_path: str,
    ) -> Dict[str, Optional[str]]:
        if not isinstance(raw_path, str) or not raw_path.strip():
            return {"path": None, "hash": None}
        resolved = resolve_input_path(
            raw_path,
            repo_root=self.repo_root,
            config_file_path=config_file_path,
        )
        if not resolved.path.exists():
            return {"path": str(resolved.path), "hash": None}
        return {"path": str(resolved.path), "hash": self._hash_file(resolved.path)}
