from __future__ import annotations

import json
import hashlib
import os
import re
import shutil
import tempfile
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import pandas as pd
import pyarrow.parquet as pq
from backtester.BacktestResult_backtester import (
    CashLedgerOnlyResult,
    CashValuationResult,
)
from dataloader.market_data_bundle import (
    MarketDataBundleV3,
    validate_market_data_bundle_v3_replay,
)
from backtester.EngineRequest_backtester import (
    build_engine_request,
    strategy_run_from_engine_request,
    validate_canonical_candidate_id,
)
from backtester.ExecutionCapabilityPreflight_backtester import (
    ExecutionCapabilityPreflightError,
    preflight_execution_capability,
)
from backtester.RuntimeContracts_backtester import build_canonical_result_bundle
from autorunner.StrategyPreparation_autorunner import preflight_loaded_strategy, validate_strategy_run_file

from backtester.StrategyRunConfig_backtester import (
    is_strategy_run_schema_version,
    parameter_domain_values,
)
from utils.path_resolver import (
    resolve_input_path,
)
from app.api.labels import (
    canonical_config_filename,
    canonical_stem,
    display_identity_label,
)

from .artifact_coordination import serialized_projection
from .module_identity import VALIDATION_WORKFLOW_CANONICAL, module_matches
from .result_package import PreparedResultPackage
from runtime_contracts.candidate_detail_locator import (
    ALL_ASSET_LEDGER_TABLES,
    CandidateDetailLocatorError,
    load_candidate_detail_index,
)
from runtime_contracts.windows_path_io import (
    io_path,
    is_file as io_is_file,
    read_bytes as io_read_bytes,
    read_text as io_read_text,
)
from .run_progress import ProgressTracker, build_progress_event, publish_progress
from .runtime_support import (
    _autorunner_backtest_runner_cls,
    _autorunner_config_loader_cls,
    _autorunner_config_validator_cls,
    _autorunner_data_loader_cls,
    _autorunner_metrics_runner_cls,
    _autorunner_statanalyser_runner_cls,
)

# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


def _wfa_progress_publisher(emit):
    """Publish native phase milestones and candidate counts on the bounded channel."""
    last_key = None
    def publish(event):
        nonlocal last_key
        phase_status = event.get("phase_status")
        context = event.get("wfa_context") or {}
        count = context.get("window_candidate_completed")
        total = context.get("window_candidate_total")
        if phase_status not in {"started", "completed", "failed"} and type(count) is not int:
            return
        key = (context.get("window_id"), context.get("chunk_index"), event.get("request_id"),
               event.get("operation_phase"), phase_status, count)
        if phase_status not in {"started", "completed", "failed"} and key == last_key:
            return
        last_key = key
        message = (f"WFA window={context.get('window_id')} chunk={context.get('chunk_index')} "
                   f"request={event.get('request_id')} phase={event.get('operation_phase')} "
                   f"state={phase_status} elapsed_ms={event.get('phase_elapsed_ms')} "
                   f"evaluated_unsealed={count}/{total}")
        paired = type(count) is int and type(total) is int and 0 <= count <= total
        progress = build_progress_event(
            major_stage=VALIDATION_WORKFLOW_CANONICAL, substep="native_wfa", substep_current=1,
            substep_total=1, status="running", message=message,
            unit="candidates_evaluated" if paired else None, current=count if paired else None,
            total=total if paired else None,
        )
        progress["native_event"] = dict(event)
        publish_progress(emit, progress)
    return publish


def _same_resolved_registry_path(registry_value: Any, expected_path: Path) -> bool:
    """Compare registry paths after normalizing Windows extended-length prefixes."""
    registered_path = str(registry_value or "")
    if registered_path.startswith("\\\\?\\UNC\\"):
        registered_path = "\\\\" + registered_path[len("\\\\?\\UNC\\") :]
    elif registered_path.startswith("\\\\?\\"):
        registered_path = registered_path[4:]
    try:
        return Path(io_path(registered_path)).resolve(strict=True) == Path(
            io_path(expected_path)
        ).resolve(strict=True)
    except (OSError, RuntimeError, ValueError):
        return False


@dataclass(frozen=True)
class _StagedWfaChild:
    package: PreparedResultPackage
    registry_entry: Dict[str, Any]


class WfaFrozenConfigMismatch(ValueError):
    """The WFA publication no longer matches its admitted settings."""

    error_code = "wfa_frozen_config_mismatch"


class _RunOrchestrationMixin:
    @staticmethod
    def _dict_or_empty(value: Any) -> Dict[str, Any]:
        return value if isinstance(value, dict) else {}

    def _committed_stock_source_policy(self, run_id: str, bundle_id: str, content_hash: str) -> dict:
        """Recover a single unambiguous policy from committed, verified producer artifacts."""
        from app.runtime.result_package import ResultPackageStore
        from backtester.EngineRequest_backtester import validate_engine_request

        store = ResultPackageStore(self.registry.app_paths["root"])
        package = store.load_committed(run_id)
        def read_one(kind):
            rows = [item for item in package["artifacts"] if item.get("artifact_type") == kind]
            if len(rows) != 1:
                raise ValueError("stock producer committed artifact identity ambiguous")
            _, raw = store.read_verified_json_bytes(run_id, store.app_root / rows[0]["relative_path"])
            return json.loads(raw)
        requests = read_one("engine_request_collection.v2")
        canonical = read_one("canonical_result_bundle_json")
        if not isinstance(requests, list) or not requests or not isinstance(canonical, dict) or self._dict_or_empty(canonical.get("validation")).get("status") != "valid":
            raise ValueError("stock producer committed evidence invalid")
        candidates = canonical.get("candidates")
        if not isinstance(candidates, list) or len(candidates) != len(requests):
            raise ValueError("stock producer candidate count differs")
        by_id = {}
        policies = []
        for request in requests:
            validate_engine_request(request)
            candidate_id = request["strategy"]["strategy_id"]
            if candidate_id in by_id:
                raise ValueError("stock producer candidate identity ambiguous")
            by_id[candidate_id] = request
            policies.append(request["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"])
        seen = set()
        for candidate in candidates:
            cid = candidate.get("strategy_id")
            original = by_id.get(cid)
            validation = self._dict_or_empty(self._dict_or_empty(candidate.get("run_validation")).get("result_validation"))
            if cid in seen or original is None or candidate.get("request_id") != original.get("request_id") or candidate.get("request_hash") != original.get("request_hash") or candidate.get("source_bundle_id") != bundle_id or candidate.get("source_content_hash") != content_hash or validation.get("status") != "valid":
                raise ValueError("stock producer candidate identity differs")
            seen.add(cid)
        if len(seen) != len(by_id) or any(policy != policies[0] for policy in policies[1:]):
            raise ValueError("stock producer source policy ambiguous")
        return dict(policies[0])

    def _reuse_sealed_market_data_bundle(
        self,
        *,
        reference: Dict[str, Any],
        engine_request: Dict[str, Any],
        destination_root: Path,
    ) -> tuple[MarketDataBundleV3, Dict[str, Any], Dict[str, Any]]:
        """Copy and verify one committed sealed bundle into the new run snapshot."""
        if set(reference) != {"source_run_id", "bundle_id", "content_hash"}:
            raise ValueError("sealed_bundle_reuse fields are invalid")
        source_run_id = str(reference.get("source_run_id") or "")
        bundle_id = str(reference.get("bundle_id") or "")
        content_hash = str(reference.get("content_hash") or "")
        if (
            not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", source_run_id)
            or not re.fullmatch(r"mdbv3-sha256-[0-9a-f]{64}", bundle_id)
            or not re.fullmatch(r"[0-9a-f]{64}", content_hash)
        ):
            raise ValueError("sealed_bundle_reuse identity is invalid")

        source_entry = self.registry.load_registry_entry(source_run_id)
        if (
            source_entry.get("run_id") != source_run_id
            or source_entry.get("status") != "completed"
            or source_entry.get("market_data_bundle_id") != bundle_id
            or source_entry.get("market_data_bundle_hash") != content_hash
        ):
            raise ValueError(
                "sealed_bundle_reuse source run is not a matching completed run"
            )

        source_snapshot = self.registry.resolve_run_paths(source_run_id)["snapshot_dir"]
        source_bundle_root = source_snapshot / "market_data_bundle" / bundle_id
        source_manifest_path = source_bundle_root / "manifest.json"
        app_root = Path(io_path(self.registry.app_paths["root"])).resolve()
        snapshots_root = (app_root / "run_snapshots").resolve()
        try:
            Path(io_path(source_snapshot)).resolve().relative_to(snapshots_root)
        except (OSError, ValueError) as exc:
            raise ValueError(
                "sealed_bundle_reuse source is outside app snapshots"
            ) from exc
        for path in (
            source_snapshot,
            source_snapshot / "market_data_bundle",
            source_bundle_root,
            source_manifest_path,
        ):
            if Path(io_path(path)).is_symlink():
                raise ValueError("sealed_bundle_reuse source contains a symbolic link")
        if not io_is_file(source_manifest_path):
            raise ValueError("sealed_bundle_reuse manifest is missing")
        if any(
            path.is_symlink() for path in Path(io_path(source_bundle_root)).rglob("*")
        ):
            raise ValueError("sealed_bundle_reuse bundle contains a symbolic link")
        if not _same_resolved_registry_path(
            source_entry.get("market_data_bundle_manifest"), source_manifest_path
        ):
            raise ValueError(
                "sealed_bundle_reuse manifest differs from source registry"
            )

        source_bundle = MarketDataBundleV3.open(io_path(source_manifest_path))
        source_manifest = source_bundle.read_manifest()
        if (
            source_manifest.get("bundle_id") != bundle_id
            or source_bundle.content_hash != content_hash
        ):
            raise ValueError("sealed_bundle_reuse sealed identity mismatch")
        source_bundle.validate_against_engine_request(engine_request)
        execution = source_manifest["execution_stream"]
        bar_spec = dict(execution.get("bar_spec") or {})
        is_day = bar_spec.get("unit") == "day" and bar_spec.get("step") == 1
        is_minute = bar_spec.get("unit") == "minute" and bar_spec.get("step") == 1
        if not (is_day or is_minute):
            raise ValueError("sealed_bundle_reuse requires one-day or continuous one-minute bars")
        requirements = self._dict_or_empty(engine_request.get("data_requirements"))
        start_raw = str(requirements.get("start_date") or "")
        end_raw = str(requirements.get("end_date") or "")
        if not start_raw or not end_raw:
            raise ValueError(
                "sealed_bundle_reuse requires an explicit evaluation range"
            )
        start = pd.Timestamp(start_raw)
        end = pd.Timestamp(end_raw)
        if is_minute:
            calendar = self._dict_or_empty(source_manifest.get("calendars")).get("CRYPTO_24_7")
            if (execution.get("calendar_id") != "CRYPTO_24_7"
                    or execution.get("timezone") != "UTC"
                    or not calendar or calendar.get("calendar_id") != execution.get("calendar_id")
                    or calendar.get("timezone") != "UTC"):
                raise ValueError("sealed_bundle_reuse minute calendar must be continuous UTC")
            if start.tzinfo is None or end.tzinfo is None:
                raise ValueError("sealed_bundle_reuse minute range requires UTC timestamps")
            start, end = start.tz_convert("UTC"), end.tz_convert("UTC")
            if start >= end or start != start.floor("min") or end != end.floor("min"):
                raise ValueError("sealed_bundle_reuse minute range is invalid")
            convention = self._dict_or_empty(execution.get("timestamp_semantics")).get("timestamp_convention")
            if convention not in {"bar_open", "bar_close"}:
                raise ValueError("sealed_bundle_reuse minute timestamp convention is unsupported")
            expected_index = pd.date_range(start, end, freq="min", inclusive="right" if convention == "bar_close" else "left")
            source_index = pd.DatetimeIndex(source_bundle.primary_frame().index)
            if source_index.tz is None or not source_index.tz_convert("UTC").equals(expected_index):
                raise ValueError("sealed_bundle_reuse minute rows do not exactly cover requested range")
            capability = self._dict_or_empty(self._dict_or_empty(engine_request.get("simulation")).get("cash_quantity_capability"))
        else:
            if start.tzinfo is not None:
                start = start.tz_convert("UTC").tz_localize(None)
            if end.tzinfo is not None:
                end = end.tz_convert("UTC").tz_localize(None)
            start = start.normalize()
            end = end.normalize()
            if start >= end:
                raise ValueError("sealed_bundle_reuse evaluation range is invalid")
            expected_index = pd.date_range(start, end - pd.Timedelta(days=1), freq="D")
            capability = self._dict_or_empty(
                self._dict_or_empty(engine_request.get("simulation")).get(
                    "cash_quantity_capability"
                )
            )
            if capability.get("schema_version") == "cash_quantity_execution.v5":
                # Match the normal reader's strict financial-window projection, while
                # retaining all validated raw timestamps for the coverage checks below.
                source_bundle.primary_frame(financial_window=(start_raw, end_raw))
                _, _, raw_index = source_bundle._execution_projection(fields=[])
                source_index = pd.DatetimeIndex(raw_index.unique())
            else:
                source_data = source_bundle.primary_frame()
                source_index = pd.DatetimeIndex(source_data.index)
            if source_index.tz is not None:
                source_index = source_index.tz_convert("UTC").tz_localize(None)
            scope = self._dict_or_empty(engine_request.get("workflow")).get("run_scope")
            validation_window = scope in {
                "validation_train_window",
                "validation_test_window",
            }
            timing = self._dict_or_empty(capability.get("execution_timing"))
            cash_previous_close = capability.get("schema_version") in {
                "cash_quantity_execution.v4",
                "cash_quantity_execution.v5",
            } and timing.get("reference_policy") in {
                "previous_completed_close",
                "decision_completed_close",
            }
            cash_session_calendar = capability.get("schema_version") in {
                "cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5",
            }
            if cash_session_calendar:
                calendar_id = str(execution.get("calendar_id") or "")
                calendar = self._dict_or_empty(source_manifest.get("calendars")).get(
                    calendar_id
                )
                if not calendar or calendar.get("calendar_id") != calendar_id:
                    raise ValueError(
                        "sealed_bundle_reuse execution calendar identity differs"
                    )
                sessions = source_bundle._table(f"session_windows.{calendar_id}")
                expected_index = pd.DatetimeIndex(
                    pd.to_datetime(sessions["session_label"], errors="raise")
                )
                expected_index = expected_index[
                    (expected_index >= start) & (expected_index < end)
                ]
                observed_index = source_index[
                    (source_index >= start) & (source_index < end)
                ]
                if (
                    expected_index.empty
                    or (cash_previous_close and not source_index[source_index < start].size)
                    or (cash_previous_close and source_index[source_index >= end].size)
                    or (not cash_previous_close and not validation_window and not source_index.equals(observed_index))
                    or not observed_index.equals(expected_index)
                ):
                    raise ValueError(
                        "sealed_bundle_reuse cash session coverage/reference differs"
                    )
            else:
                observed_index = (
                    source_index[source_index.isin(expected_index)]
                    if validation_window
                    else source_index
                )
                if not observed_index.equals(expected_index):
                    raise ValueError(
                        "sealed_bundle_reuse rows do not exactly cover the requested daily range"
                    )

        destination_root = Path(destination_root)
        if Path(io_path(destination_root)).exists():
            raise FileExistsError(
                f"sealed_bundle_reuse destination already exists: {destination_root}"
            )
        shutil.copytree(io_path(source_bundle_root), io_path(destination_root))
        bundle = MarketDataBundleV3.open(io_path(destination_root / "manifest.json"))
        manifest = bundle.read_manifest()
        bundle.validate_against_engine_request(engine_request)
        replay = validate_market_data_bundle_v3_replay(
            manifest, Path(io_path(destination_root))
        )
        if (
            replay.get("status") != "pass"
            or replay.get("bundle_id") != bundle_id
            or replay.get("content_hash") != content_hash
        ):
            raise ValueError(
                "sealed_bundle_reuse Rust replay did not confirm the sealed identity"
            )
        replay_summary = {
            "status": str(replay.get("status")),
            "policy": str(replay.get("policy")),
            "row_count": int(replay.get("row_count") or 0),
            "table_count": int(replay.get("table_count") or 0),
        }
        if (
            capability.get("stock_price_basis_policy", {}).get("schema_version")
            in {"stock_price_basis_authoring.v1", "stock_price_basis_authoring.v2"}
        ):
            from backtester.StockPriceBasisConfig_backtester import bind_request_source

            receipt_path = (
                source_snapshot / "market_data_bundle" / "stock_source_binding.json"
            )
            if Path(io_path(receipt_path)).is_symlink():
                raise ValueError("sealed_bundle_reuse stock producer binding receipt is a symbolic link")
            if io_is_file(receipt_path):
                with open(io_path(receipt_path), encoding="utf-8") as stream:
                    policy = json.load(stream).get("stock_price_basis_policy")
            elif capability.get("schema_version") == "cash_quantity_execution.v3":
                policy = self._committed_stock_source_policy(source_run_id, bundle_id, content_hash)
            else:
                raise ValueError("sealed_bundle_reuse stock producer binding receipt missing")
            bind_request_source(
                engine_request,
                policy,
                bundle.manifest_path,
            )
            with open(
                io_path(destination_root.parent / "stock_source_binding.json"),
                "x",
                encoding="utf-8",
            ) as stream:
                json.dump(
                    {
                        "request_hash": engine_request["request_hash"],
                        "stock_price_basis_policy": engine_request["simulation"][
                            "cash_quantity_capability"
                        ]["stock_price_basis_policy"],
                    },
                    stream,
                    indent=2,
                )
            bundle.validate_against_engine_request(engine_request)
        source_identity = {
            "source_run_id": source_run_id,
            "source_bundle_id": bundle_id,
            "source_content_hash": content_hash,
            "source_manifest_path": str(Path(io_path(source_manifest_path)).resolve()),
        }
        return (
            bundle,
            manifest,
            {**source_identity, "replay_validation": replay_summary},
        )

    @staticmethod
    def _wfa_dependencies():
        from validation_workflow.ConfigLoader_validation_workflow import (
            ConfigLoader as WFAConfigLoader,
        )
        from validation_workflow.ResultsExporter_validation_workflow import (
            ResultsExporter,
        )
        from validation_workflow.WalkForwardEngine_validation_workflow import (
            WalkForwardEngine,
        )

        return WFAConfigLoader, ResultsExporter, WalkForwardEngine

    def _preflight_source_continuation(
        self,
        config_path: str,
        reference: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Verify a failed run's sealed input before creating a new normal attempt."""
        from backtester.StrategyRunConfig_backtester import (
            normalize_strategy_run_config,
            plan_strategy_execution,
        )

        if set(reference) != {"source_run_id", "bundle_id", "content_hash"}:
            raise ValueError("source continuation fields are invalid")
        source_id = str(reference["source_run_id"])
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", source_id):
            raise ValueError("source continuation run identity is invalid")
        entry = self.registry.load_registry_entry(source_id)
        stages = {
            s["stage"]: s
            for s in self.registry.load_stage_status(source_id).get("stages", [])
        }
        if (
            entry.get("run_id") != source_id
            or entry.get("status") not in {"failed", "interrupted"}
            or not module_matches(str(entry.get("module") or ""), "autorunner")
            or stages.get("dataloader", {}).get("status") != "completed"
            or stages.get("backtester", {}).get("status") == "completed"
            or stages.get("valid", {}).get("status") == "completed"
            or stages.get("app_export", {}).get("status") != "pending"
            or self.registry.result_packages.commit_path(source_id).exists()
        ):
            raise ValueError(
                "source continuation requires a closed source-only failed run"
            )
        root = self.registry.resolve_run_paths(source_id)["snapshot_dir"]
        snapshots = self.registry.app_paths["root"] / "run_snapshots"
        root.resolve(strict=True).relative_to(snapshots.resolve(strict=True))
        for path in [snapshots, root, *root.rglob("*")]:
            if path.is_symlink():
                raise ValueError(
                    "source continuation snapshot contains a symbolic link"
                )
        if list(root.rglob("canonical_result_bundle*.json")) or list(
            root.rglob("result_validation_report*.json")
        ):
            raise ValueError(
                "source continuation has saved financial completion artifacts"
            )
        config_file = Path(config_path).resolve(strict=True)
        raw = self._load_json_config(config_file)
        if raw != self._read_json_artifact(root / "run_config.json"):
            raise ValueError("source continuation CONFIG identity mismatch")
        normalized = normalize_strategy_run_config(
            raw, source_path=config_file, repo_root=self.repo_root
        )
        saved = self._read_json_artifact(root / "strategy_run.json")
        if normalized != saved or plan_strategy_execution(
            saved
        ) != self._read_json_artifact(root / "execution_plan.json"):
            raise ValueError("source continuation normalized CONFIG/plan mismatch")
        config_data = _autorunner_config_loader_cls()().load_config(str(config_file))
        request = config_data.engine_request if config_data is not None else None
        if not isinstance(request, dict) or build_engine_request(saved) != request:
            raise ValueError("source continuation rebuilt EngineRequest mismatch")
        preflight_execution_capability(request)
        ref = self._read_json_artifact(root / "market_data_bundle_ref.json")
        bundle_id, content_hash = (
            str(reference["bundle_id"]),
            str(reference["content_hash"]),
        )
        if (
            not re.fullmatch(r"mdbv3-sha256-[0-9a-f]{64}", bundle_id)
            or not re.fullmatch(r"[0-9a-f]{64}", content_hash)
            or ref.get("bundle_id") != bundle_id
            or ref.get("content_hash") != content_hash
            or entry.get("market_data_bundle_id") != bundle_id
            or entry.get("market_data_bundle_hash") != content_hash
        ):
            raise ValueError("source continuation bundle identity mismatch")
        manifest_path = root / "market_data_bundle" / bundle_id / "manifest.json"
        if not _same_resolved_registry_path(
            ref.get("manifest_path"), manifest_path
        ) or not _same_resolved_registry_path(
            entry.get("market_data_bundle_manifest"), manifest_path
        ):
            raise ValueError("source continuation manifest ownership mismatch")
        Path(io_path(manifest_path)).resolve(strict=True).relative_to(
            Path(io_path(root)).resolve(strict=True)
        )
        bundle = MarketDataBundleV3.open(io_path(manifest_path))
        if bundle.bundle_id != bundle_id or bundle.content_hash != content_hash:
            raise ValueError("source continuation sealed identity mismatch")
        bundle.validate_against_engine_request(request)
        _unused_manifest = bundle.read_manifest()
        return {
            "bundle": bundle,
            "engine_request": request,
            "provenance": {
                "source_run_id": source_id,
                "source_bundle_id": bundle_id,
                "source_content_hash": content_hash,
                "source_manifest_path": str(manifest_path),
                "prior_source_stage_completed": True,
                "new_provider_request": False,
                "native_source_validation_route": "required_by_normal_native_preparation_before_strategy_execution",
            },
        }

    def _run_registered_workflow(self, registry_payload, stage_status, execute):
        run_id = registry_payload["run_id"]
        try:
            self.registry.write_registry_entry(registry_payload)
            self.registry.write_stage_status(run_id, stage_status)
            return execute()
        except Exception as exc:
            self.logger.exception("Unhandled workflow error for run %s", run_id)
            recorded = self.registry.load_registry_entry(run_id) or {}
            if recorded.get("completed_at") and recorded.get("status") in {
                "completed", "failed", "partial", "cancelled",
            }:
                return {
                    "run_id": run_id,
                    "status": recorded["status"],
                    **({"failure": recorded["failure"]} if "failure" in recorded else {}),
                }
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name=stage_status.get("current_stage") or "config_validation",
                message=str(exc) or type(exc).__name__,
            )

    def run_autorunner_config(
        self,
        config_path: str,
        emit: Callable[[str, str], None],
        *,
        source_continuation: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        continued = (
            self._preflight_source_continuation(config_path, source_continuation)
            if source_continuation is not None
            else None
        )
        run_id = self._new_run_id()
        run_paths = self.registry.build_run_paths(run_id)
        config_file = Path(config_path).resolve()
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
        registry_payload["display_label"] = config_file.name
        registry_payload["current_stage"] = stage_status["current_stage"]
        registry_payload["current_stage_message"] = None
        return self._run_registered_workflow(
            registry_payload, stage_status,
            lambda: self._execute_registered_autorunner(
                run_id, run_paths, config_file, continued,
                stage_status, registry_payload, emit,
            ),
        )

    def _execute_registered_autorunner(
        self, run_id, run_paths, config_file, continued,
        stage_status, registry_payload, emit,
    ) -> Dict[str, Any]:
        config_meta = self._load_app_config_metadata(config_file)
        registry_payload["display_label"] = config_meta.get("display_label") or config_file.name
        registry_payload["run_type"] = config_meta.get("run_type")
        registry_payload["is_default"] = config_meta.get("is_default") is True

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

        progress_tracker = getattr(emit, "progress_tracker", None)
        if not isinstance(progress_tracker, ProgressTracker):
            progress_tracker = ProgressTracker()

        def progress(
            *,
            major_stage: str,
            substep: str,
            substep_current: int,
            substep_total: int,
            status: str,
            message: str,
            unit: Optional[str] = None,
            current: Optional[int] = None,
            total: Optional[int] = None,
            rows_current: Optional[int] = None,
            rows_total: Optional[int] = None,
            subject: Optional[str] = None,
            last_successful_substep: Optional[str] = None,
            failure_substep: Optional[str] = None,
        ) -> None:
            publish_progress(
                emit,
                build_progress_event(
                    major_stage=major_stage,
                    substep=substep,
                    substep_current=substep_current,
                    substep_total=substep_total,
                    status=status,
                    message=message,
                    unit=unit,
                    current=current,
                    total=total,
                    rows_current=rows_current,
                    rows_total=rows_total,
                    subject=subject,
                    last_successful_substep=last_successful_substep,
                    failure_substep=failure_substep,
                ),
                tracker=progress_tracker,
            )

        config_progress_total = 5
        progress(
            major_stage="config_validation",
            substep="config_read",
            substep_current=1,
            substep_total=config_progress_total,
            status="running",
            message=f"Reading {config_file.name}",
            subject=config_file.name,
        )
        raw_config = self._load_json_config(config_file)
        progress(
            major_stage="config_validation",
            substep="config_read",
            substep_current=1,
            substep_total=config_progress_total,
            status="completed",
            message=f"Read {config_file.name}",
            subject=config_file.name,
        )
        sync_live_state("Validating config")
        progress(
            major_stage="config_validation",
            substep="format_validation",
            substep_current=2,
            substep_total=config_progress_total,
            status="running",
            message=f"Validating format | {self._config_run_profile(raw_config)}",
            subject=config_file.name,
        )
        loader = _autorunner_config_loader_cls()()
        prepare_native = getattr(loader, "prepare_native_strategy", None)
        config_data = None
        capability_error = None
        validation_errors = []
        if callable(prepare_native):
            try:
                config_data = prepare_native(raw_config, str(config_file))
            except ExecutionCapabilityPreflightError as exc:
                capability_error = exc
            except ValueError as exc:
                validation_errors = [str(exc)]
        native_prepared = config_data is not None or capability_error is not None
        if not native_prepared and not validation_errors:
            validator = _autorunner_config_validator_cls()()
            validation_errors = validate_strategy_run_file(str(config_file), validator=validator)
        if validation_errors:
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
        progress(
            major_stage="config_validation",
            substep="format_validation",
            substep_current=2,
            substep_total=config_progress_total,
            status="completed",
            message="Config format valid",
            subject=config_file.name,
        )

        progress(
            major_stage="config_validation",
            substep="engine_request_compile",
            substep_current=3,
            substep_total=config_progress_total,
            status="running",
            message="Compiling EngineRequest",
            subject=config_file.name,
        )
        if not native_prepared:
            config_data = loader.load_config(str(config_file))
        if config_data is None and capability_error is None:
            cause = getattr(loader, "last_error", None)
            if cause is not None:
                raise RuntimeError(f"Unable to compile {config_file.name}: {cause}") from cause
            raise RuntimeError(f"Unable to load autorunner config: {config_file}")
        is_strategy_run = self._is_strategy_run_config(raw_config)
        if not is_strategy_run:
            raise RuntimeError("Autorunner only accepts canonical strategy_run configs")
        engine_request = getattr(config_data, "engine_request", None)
        if not isinstance(engine_request, dict) and capability_error is None:
            raise RuntimeError("Canonical config did not compile an EngineRequest")
        progress(
            major_stage="config_validation",
            substep="engine_request_compile",
            substep_current=3,
            substep_total=config_progress_total,
            status="completed",
            message="EngineRequest compiled",
            subject=config_file.name,
        )
        progress(
            major_stage="config_validation",
            substep="execution_capability_preflight",
            substep_current=4,
            substep_total=config_progress_total,
            status="running",
            message="Checking execution capability",
            subject=config_file.name,
        )
        try:
            if capability_error is not None:
                raise capability_error
            if not native_prepared:
                preflight_loaded_strategy(config_data)
        except ExecutionCapabilityPreflightError as exc:
            progress(
                major_stage="config_validation",
                substep="execution_capability_preflight",
                substep_current=4,
                substep_total=config_progress_total,
                status="failed",
                message=str(exc),
                subject=config_file.name,
                last_successful_substep="engine_request_compile",
                failure_substep="execution_capability_preflight",
            )
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="config_validation",
                message=str(exc),
                failure=exc.to_payload(),
            )
        assert config_data is not None and isinstance(engine_request, dict)
        progress(
            major_stage="config_validation",
            substep="execution_capability_preflight",
            substep_current=4,
            substep_total=config_progress_total,
            status="completed",
            message="Execution capability accepted",
            subject=config_file.name,
        )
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
        progress(
            major_stage="config_validation",
            substep="config_ready",
            substep_current=config_progress_total,
            substep_total=config_progress_total,
            status="completed",
            message="Config valid and EngineRequest ready",
            subject=config_file.name,
        )
        sync_live_state("Config valid")

        emit("dataloader", f"Preparing data | {self._data_request_profile(raw_config)}")
        sync_live_state("Preparing data")
        data_loader = _autorunner_data_loader_cls()(logger=self.logger)
        data_loader.project_root = self.repo_root
        data_requirements = self._dict_or_empty(engine_request.get("data_requirements"))
        external_features = data_requirements.get("external_features")
        stream_total = 1 + (
            len(external_features) if isinstance(external_features, list) else 0
        )
        data_substep_total = stream_total * 3 + 6
        stream_positions: Dict[str, int] = {}
        last_announced_page: Dict[str, int] = {}
        stream_page_totals: Dict[str, Optional[int]] = {}
        stream_rows_totals: Dict[str, Optional[int]] = {}
        execution_rows_total: Optional[int] = None

        def publish_data_progress(event: Dict[str, Any]) -> None:
            kind = str(event.get("kind") or "")
            subject = str(event.get("subject") or "market_data")
            rows_total = stream_rows_totals.get(subject)
            if (
                rows_total is None
                and str(event.get("stream_role") or "") == "execution"
            ):
                rows_total = execution_rows_total
            if kind == "request_started":
                position = len(stream_positions) + 1
                stream_positions[subject] = position
                progress(
                    major_stage="dataloader",
                    substep="stream_request",
                    substep_current=1 + (position - 1) * 3 + 1,
                    substep_total=data_substep_total,
                    status="running",
                    message=f"Requesting {subject}",
                    rows_total=rows_total,
                    subject=subject,
                )
                return
            position = stream_positions.get(subject, 1)
            base = 1 + (position - 1) * 3
            if kind == "page":
                current = int(event.get("pages") or 0)
                total = int(
                    event.get("total_pages") or stream_page_totals.get(subject) or 0
                )
                previous = last_announced_page.get(subject, 0)
                threshold = max(1, (total + 19) // 20) if total else 1
                if current not in {1, total} and current - previous < threshold:
                    return
                last_announced_page[subject] = current
                page_progress = {}
                if current > 0 and total > 0:
                    page_progress = {"unit": "page", "current": current, "total": total}
                progress(
                    major_stage="dataloader",
                    substep="stream_download",
                    substep_current=base + 2,
                    substep_total=data_substep_total,
                    status="running",
                    message=f"Downloading {subject}",
                    **page_progress,
                    rows_current=int(event.get("rows") or 0),
                    rows_total=rows_total,
                    subject=subject,
                )
                return
            if kind == "request_completed":
                pages = int(event.get("pages") or stream_page_totals.get(subject) or 0)
                page_progress = {}
                if pages > 0:
                    page_progress = {"unit": "page", "current": pages, "total": pages}
                progress(
                    major_stage="dataloader",
                    substep="stream_download",
                    substep_current=base + 2,
                    substep_total=data_substep_total,
                    status="completed",
                    message=f"Downloaded {subject} data",
                    **page_progress,
                    rows_current=int(event.get("rows") or 0),
                    rows_total=rows_total,
                    subject=subject,
                )
                progress(
                    major_stage="dataloader",
                    substep="stream_validation",
                    substep_current=base + 3,
                    substep_total=data_substep_total,
                    status="running",
                    message=f"Validating {subject} descriptor and transport metadata",
                    rows_current=int(event.get("rows") or 0),
                    rows_total=rows_total,
                    subject=subject,
                )
                return
            if kind == "stream_validated":
                progress(
                    major_stage="dataloader",
                    substep="stream_validation",
                    substep_current=base + 3,
                    substep_total=data_substep_total,
                    status="completed",
                    message=f"Descriptor and transport metadata valid for {subject}",
                    rows_current=int(event.get("rows") or 0),
                    rows_total=rows_total,
                    subject=subject,
                )
                return
            bundle_step = 1 + stream_total * 3
            if kind == "bundle_prepare_completed":
                progress(
                    major_stage="dataloader",
                    substep="bundle_prepare",
                    substep_current=bundle_step + 1,
                    substep_total=data_substep_total,
                    status="completed",
                    message="Atomic market-data bundle prepared",
                    subject=subject,
                )
                return
            if kind == "bundle_prepare":
                progress(
                    major_stage="dataloader",
                    substep="bundle_prepare",
                    substep_current=bundle_step + 1,
                    substep_total=data_substep_total,
                    status="running",
                    message="Preparing atomic market-data bundle",
                    subject=subject,
                )
                return
            if kind == "bundle_validate":
                progress(
                    major_stage="dataloader",
                    substep="bundle_validate",
                    substep_current=bundle_step + 2,
                    substep_total=data_substep_total,
                    status="running",
                    message="Validating bundle manifest and stream contracts",
                    subject=subject,
                )
                return
            if kind == "bundle_validate_completed":
                progress(
                    major_stage="dataloader",
                    substep="bundle_validate",
                    substep_current=bundle_step + 2,
                    substep_total=data_substep_total,
                    status="completed",
                    message="Bundle descriptor and manifest valid",
                    subject=subject,
                )
                return
            if kind in {
                "bundle_reference_evidence_validation_started",
                "bundle_seal_started",
            }:
                progress(
                    major_stage="dataloader",
                    substep="bundle_reference_evidence_validation",
                    substep_current=bundle_step + 3,
                    substep_total=data_substep_total,
                    status="running",
                    message="Validating reference evidence at atomic seal",
                    subject=subject,
                )
                return
            if kind == "bundle_reference_evidence_validation_failed":
                progress(
                    major_stage="dataloader",
                    substep="bundle_reference_evidence_validation",
                    substep_current=bundle_step + 3,
                    substep_total=data_substep_total,
                    status="failed",
                    message=str(
                        event.get("message") or "Reference evidence validation failed"
                    ),
                    subject=subject,
                    failure_substep="bundle_reference_evidence_validation",
                )
                return
            if kind == "bundle_seal_failed":
                progress(
                    major_stage="dataloader",
                    substep="bundle_seal",
                    substep_current=bundle_step + 4,
                    substep_total=data_substep_total,
                    status="failed",
                    message=str(event.get("message") or "Atomic bundle seal failed"),
                    subject=subject,
                    failure_substep="bundle_seal",
                )
                return
            if kind == "bundle_reference_evidence_validation_completed":
                progress(
                    major_stage="dataloader",
                    substep="bundle_reference_evidence_validation",
                    substep_current=bundle_step + 3,
                    substep_total=data_substep_total,
                    status="completed",
                    message="Reference evidence accepted by atomic seal",
                    subject=subject,
                )
                return
            if kind == "bundle_seal_finalize_started":
                progress(
                    major_stage="dataloader",
                    substep="bundle_seal",
                    substep_current=bundle_step + 4,
                    substep_total=data_substep_total,
                    status="running",
                    message="Finalizing sealed bundle manifest",
                    subject=subject,
                )
                return
            if kind == "bundle_sealed":
                progress(
                    major_stage="dataloader",
                    substep="bundle_seal",
                    substep_current=bundle_step + 5,
                    substep_total=data_substep_total,
                    status="completed",
                    message="Atomic market-data bundle sealed",
                    subject=subject,
                )

        def publish_market_data_preflight(preflight: Dict[str, Any]) -> None:
            nonlocal execution_rows_total
            registry_payload["market_data_preflight"] = dict(preflight)
            stage_status["market_data_preflight"] = dict(preflight)
            dataloader_stage = next(
                item for item in stage_status["stages"] if item["stage"] == "dataloader"
            )
            dataloader_stage["market_data_preflight"] = dict(preflight)
            rows = preflight.get("estimated_rows")
            pages = preflight.get("estimated_pages")
            requests = preflight.get("estimated_requests")
            preflight_subject = str(preflight.get("canonical_source_id") or "execution")
            stream_page_totals[preflight_subject] = (
                int(pages) if pages is not None else None
            )
            stream_rows_totals[preflight_subject] = (
                int(rows) if rows is not None else None
            )
            execution_rows_total = int(rows) if rows is not None else None
            count_label = (
                f"pages={pages}" if pages is not None else f"requests={requests}"
            )
            message = (
                f"Request preflight | connector={preflight['connector_id']} | "
                f"rows={rows} | {count_label}"
            )
            self._mark_stage(stage_status, "dataloader", "running", message)
            emit("dataloader", message)
            progress(
                major_stage="dataloader",
                substep="execution_preflight",
                substep_current=1,
                substep_total=data_substep_total,
                status="running",
                message=message,
                **(
                    {"unit": "page", "current": 0, "total": int(pages)}
                    if pages is not None
                    else (
                        {"unit": "request", "current": 0, "total": int(requests)}
                        if requests is not None
                        else {}
                    )
                ),
                rows_total=int(rows) if rows is not None else None,
                subject=preflight_subject,
            )
            sync_live_state(message)

        try:
            request_simulation = self._dict_or_empty(engine_request.get("simulation"))
            cash_quantity_capability = request_simulation.get(
                "cash_quantity_capability"
            )
            is_cash_v3 = isinstance(
                cash_quantity_capability, dict
            ) and cash_quantity_capability.get("schema_version") in {
                "cash_quantity_execution.v3",
                "cash_quantity_execution.v4",
                "cash_quantity_execution.v5",
            }
            config_data_block = self._dict_or_empty(raw_config.get("data"))
            bundle_reuse_source: Optional[Dict[str, Any]] = None
            if continued is not None:
                if engine_request != continued["engine_request"]:
                    raise ValueError("source continuation normal EngineRequest changed")
                original = continued["bundle"]
                destination = (
                    run_paths["snapshot_dir"]
                    / "market_data_bundle"
                    / original.bundle_id
                )
                if destination.exists():
                    raise FileExistsError(
                        f"source continuation destination exists: {destination}"
                    )
                shutil.copytree(original.manifest_path.parent, io_path(destination))
                market_data_bundle = MarketDataBundleV3.open(
                    io_path(destination / "manifest.json")
                )
                market_data_bundle.validate_against_engine_request(engine_request)
                if (
                    market_data_bundle.bundle_id != original.bundle_id
                    or market_data_bundle.content_hash != original.content_hash
                ):
                    raise ValueError("source continuation copied identity mismatch")
                registry_payload["source_continuation"] = continued["provenance"]
                emit(
                    "dataloader",
                    "Continued previously prepared sealed source; full validation required by normal native preparation",
                )
            elif "sealed_bundle_reuse" in config_data_block:
                bundle_reuse_reference = config_data_block.get("sealed_bundle_reuse")
                if not isinstance(bundle_reuse_reference, dict):
                    raise ValueError("sealed_bundle_reuse must be an object")
                market_data_bundle, market_data_manifest, bundle_reuse_source = (
                    self._reuse_sealed_market_data_bundle(
                        reference=bundle_reuse_reference,
                        engine_request=engine_request,
                        destination_root=(
                            run_paths["snapshot_dir"]
                            / "market_data_bundle"
                            / str(bundle_reuse_reference.get("bundle_id") or "")
                        ),
                    )
                )
                emit(
                    "dataloader",
                    "Reused committed sealed bundle after Rust replay and request-identity validation",
                )
            else:
                market_data_bundle = data_loader.load_market_data_bundle(
                    engine_request,
                    output_root=run_paths["snapshot_dir"] / "market_data_bundle",
                    config_file_path=config_data.file_path,
                    cash_quantity_capability=request_simulation.get(
                        "cash_quantity_capability"
                    )
                    if is_cash_v3
                    else None,
                    instrument_terms=request_simulation.get("instrument_terms")
                    if is_cash_v3
                    else None,
                    preflight_callback=publish_market_data_preflight,
                    progress_callback=publish_data_progress,
                )
                market_data_manifest = market_data_bundle.read_manifest()
            market_data_manifest = market_data_bundle.read_manifest()
            frame_capability = (engine_request.get("simulation") or {}).get(
                "cash_quantity_capability"
            ) or {}
            frame_requirements = engine_request.get("data_requirements") or {}
            financial_window = (
                (
                    str(frame_requirements["start_date"]),
                    str(frame_requirements["end_date"]),
                )
                if frame_capability.get("schema_version")
                == "cash_quantity_execution.v5"
                else None
            )
            data = market_data_bundle.primary_frame(financial_window=financial_window)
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
        bundle_ref_payload = {
            "schema_version": market_data_manifest["schema_version"],
            "bundle_id": market_data_manifest["bundle_id"],
            "content_hash": market_data_bundle.content_hash,
            "manifest_path": str(market_data_bundle.manifest_path),
        }
        if continued is not None:
            bundle_ref_payload["source_continuation"] = continued["provenance"]
        if bundle_reuse_source is not None:
            bundle_ref_payload["sealed_bundle_reuse"] = bundle_reuse_source
            registry_payload["sealed_bundle_reuse"] = bundle_reuse_source
        self.registry.write_snapshot_file(
            run_id,
            "market_data_bundle_ref.json",
            bundle_ref_payload,
        )
        self.registry.write_snapshot_file(
            run_id, "bound_engine_request.json", engine_request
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
            f"Verified {len(data)} sealed rows in {market_data_manifest['bundle_id']}",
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
        backtest_substep_total = 5
        last_candidate_progress = 0
        last_native_event = None
        persisted_native_key = None
        last_prepared_progress = None

        def persist_native_progress(force: bool = False) -> None:
            nonlocal persisted_native_key
            if last_native_event is None:
                return
            key = tuple(last_native_event.get(name) for name in
                        ("phase", "operation_phase", "operation", "state", "table_id"))
            key += tuple((last_native_event.get(name) // 8192)
                         if isinstance(last_native_event.get(name), int) else None
                         for name in ("rows_processed", "processed_items"))
            key += (last_native_event.get("candidate_prepared"),)
            if not force and key == persisted_native_key:
                return
            record = next(item for item in stage_status["stages"] if item["stage"] == "backtester")
            record["native_progress"] = dict(last_native_event)
            sync_live_state()
            persisted_native_key = key
        progress(
            major_stage="backtester",
            substep="engine_prepare",
            substep_current=1,
            substep_total=backtest_substep_total,
            status="running",
            message="Preparing backtest engine",
            subject=str(request_strategy.get("strategy_id") or "strategy"),
        )

        def publish_backtest_progress(event: Dict[str, Any]) -> None:
            nonlocal last_candidate_progress, last_native_event, last_prepared_progress
            phase = str(event.get("phase") or "")
            from .run_progress import native_backtest_work_progress, prepared_progress_should_publish

            if phase:
                last_native_event = {
                    name: (value[:160] if isinstance(value, str) else value)
                    for name in ("phase", "operation_phase", "operation", "state", "table_id",
                                 "rows_processed", "processed_items", "candidate_prepared", "candidate_completed", "candidate_total")
                    if (value := event.get(name)) is not None
                    and (isinstance(value, str) or type(value) is int)
                }
                if not prepared_progress_should_publish(event, last_prepared_progress):
                    return
                last_prepared_progress = ((phase, event.get("candidate_prepared"))
                    if phase in {"source_candidate_binding", "source_candidate_materialization"} else None)
                persist_native_progress()
            work = native_backtest_work_progress(event)
            if work is not None:
                progress(
                    major_stage="backtester",
                    substep_total=backtest_substep_total,
                    subject=str(request_strategy.get("strategy_id") or "strategy"),
                    **work,
                )
                return
            if phase == "workload_estimate":
                budget = int(event.get("estimated_budget_seconds") or 0)
                explicit = event.get("explicit_timeout_seconds")
                timeout_note = (
                    f"; config timeout={int(explicit)}s is informational"
                    if explicit is not None
                    else ""
                )
                progress(
                    major_stage="backtester",
                    substep="engine_prepare",
                    substep_current=1,
                    substep_total=backtest_substep_total,
                    status="running",
                    message=(
                        f"Workload estimate {budget}s{timeout_note}; "
                        "estimate only, healthy progress continues"
                    ),
                    subject=str(request_strategy.get("strategy_id") or "strategy"),
                )
                return
            candidate_total = int(event.get("candidate_total") or 0)
            candidate_current = int(event.get("candidate_completed") or 0)
            if candidate_current:
                threshold = (
                    max(1, (candidate_total + 19) // 20) if candidate_total else 1
                )
                if (
                    candidate_current not in {1, candidate_total}
                    and candidate_current - last_candidate_progress < threshold
                ):
                    return
                last_candidate_progress = candidate_current
                candidate_progress = {}
                if candidate_total > 0:
                    candidate_progress = {
                        "unit": "candidate",
                        "current": candidate_current,
                        "total": candidate_total,
                    }
                progress(
                    major_stage="backtester",
                    substep="candidate_batch",
                    substep_current=3,
                    substep_total=backtest_substep_total,
                    status="running",
                    message="Evaluating strategy candidates",
                    **candidate_progress,
                    rows_current=int(event.get("rows_processed") or 0),
                    subject=str(request_strategy.get("strategy_id") or "strategy"),
                )
                return
            if phase in {"computed_signals", "signals_ready"}:
                progress(
                    major_stage="backtester",
                    substep="indicators_signals",
                    substep_current=2,
                    substep_total=backtest_substep_total,
                    status="running",
                    message="Indicators and signals ready",
                    subject=str(request_strategy.get("strategy_id") or "strategy"),
                )
            elif phase in {"accounting", "accounting_complete", "post_candidate"}:
                progress(
                    major_stage="backtester",
                    substep="accounting",
                    substep_current=4,
                    substep_total=backtest_substep_total,
                    status="running",
                    message="Calculating accounting and equity results",
                    subject=str(request_strategy.get("strategy_id") or "strategy"),
                )

        try:
            backtest_results = backtest_runner.run_backtest(
                market_data_bundle,
                engine_request,
                config_file_path=config_data.file_path,
                export_config=config_data.backtester_config.get("export_config", {}),
                progress_callback=publish_backtest_progress,
            )
        except Exception as exc:
            persist_native_progress(force=True)
            self.logger.exception("Autorunner backtester failed for %s", run_id)
            failure_builder = getattr(exc, "to_payload", None)
            failure = failure_builder() if callable(failure_builder) else None
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="backtester",
                message=f"backtester failed: {exc}",
                failure=failure,
            )
        persist_native_progress(force=True)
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
        progress(
            major_stage="backtester",
            substep="result_complete",
            substep_current=backtest_substep_total,
            substep_total=backtest_substep_total,
            status="completed",
            message="Backtest result completed",
            subject=str(request_strategy.get("strategy_id") or "strategy"),
            last_successful_substep="accounting",
        )
        sync_live_state(self._backtest_result_message(backtest_results))

        execution_plan_path = backtest_results.get("execution_plan_path")
        self._write_run_snapshot(
            run_id,
            config_data=config_data,
            module="autorunner",
            execution_plan_path=execution_plan_path,
        )
        portfolio_matrix_summary_path = self._write_portfolio_matrix_summary(
            run_id, backtest_results
        )

        try:
            self._run_result_validation_stage(
                run_id=run_id,
                stage_status=stage_status,
                backtest_results=backtest_results,
                engine_request=engine_request,
                source_bundle_id=str(market_data_manifest.get("bundle_id") or ""),
                source_content_hash=str(
                    self._dict_or_empty(market_data_manifest.get("seal")).get(
                        "content_hash"
                    )
                    or ""
                ),
                emit=emit,
            )
            # Persist result summaries only after request-bound validation has succeeded.
            self._write_backtest_result_index(run_id, backtest_results)
            sync_live_state("Canonical result validation completed")
        except Exception as exc:
            self.logger.exception("Autorunner result validation failed for %s", run_id)
            failure_builder = getattr(exc, "to_payload", None)
            failure = failure_builder() if callable(failure_builder) else None
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="valid",
                message=f"result validation failed: {exc}",
                failure=failure,
            )

        try:
            metrics_summary = self._cash_ledger_metrics_unavailable(
                stage_status=stage_status,
                backtest_results=backtest_results,
                emit=emit,
            )
            if metrics_summary is None:
                metrics_summary = self._run_metrics_stage(
                    stage_status,
                    backtest_results,
                    config_data.metricstracker_config,
                    emit,
                    metrics_context={
                        "market_data_bundle_manifest": str(
                            market_data_bundle.manifest_path
                        ),
                        "bar_time_contract": self._dict_or_empty(
                            self._dict_or_empty(raw_config.get("data")).get("bar_time")
                        ),
                        "benchmark_symbol": self._benchmark_symbol(raw_config),
                        "benchmark_provider": self._benchmark_provider(raw_config),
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
        return self._finalize_autorunner_outputs(
            run_id=run_id,
            config_file=config_file,
            raw_config=raw_config,
            config_data=config_data,
            config_meta=config_meta,
            data=data,
            market_data_bundle=market_data_bundle,
            bundle_reuse_source=bundle_reuse_source,
            backtest_results=backtest_results,
            portfolio_matrix_summary_path=portfolio_matrix_summary_path,
            metrics_summary=metrics_summary,
            stage_status=stage_status,
            registry_payload=registry_payload,
            run_paths=run_paths,
            emit=emit,
            progress=progress,
            sync_live_state=sync_live_state,
        )

    @staticmethod
    def _verify_saved_reporting_source_bytes(bundle, receipt) -> bool:
        """Reuse a caller-trusted complete source baseline, never a replay claim."""
        records = receipt.get("source_and_copy_identity")
        if not records:
            return False
        manifest_path = Path(io_path(bundle.manifest_path))
        source_root = manifest_path.parent.resolve(strict=True)

        def owned(value):
            path = Path(io_path(value))
            for ancestor in [path, *path.parents]:
                if ancestor.is_symlink():
                    raise ValueError("saved source baseline path is a symlink")
                if ancestor == source_root:
                    break
            path = path.resolve(strict=True)
            path.relative_to(source_root)
            if not path.is_file():
                raise ValueError("saved source baseline path is not a regular file")
            return path

        expected = {owned(manifest_path)}

        def collect(tables):
            if not isinstance(tables, dict):
                raise ValueError("saved source tables are malformed")
            if "path" in tables:
                relative = Path(tables["path"])
                if relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("saved source table escapes bundle")
                expected.add(owned(source_root / relative))
            else:
                for table in tables.values():
                    collect(table)

        collect(bundle.read_manifest()["tables"])
        recorded = {}
        for record in records:
            path = Path(io_path(record["path"])).resolve(strict=True)
            if not path.is_relative_to(source_root):
                continue  # The receipt also retains the original source copy.
            path = owned(record["path"])
            if path in recorded:
                raise ValueError("saved source baseline has duplicate paths")
            recorded[path] = record["sha256"]
        if set(recorded) != expected:
            raise ValueError(
                "saved source baseline must cover manifest and every table"
            )
        for path, sha in recorded.items():
            digest = hashlib.sha256()
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            if digest.hexdigest() != sha:
                raise ValueError("saved source baseline byte hash mismatch")
        return True

    def _write_cash_canonical_bundle(
        self, run_id: str, results: Dict[str, Any]
    ) -> Path:
        """Package the validated native account result without recomputing finance."""
        from dataclasses import asdict

        children = results.get("cash_matrix_results") or [results]
        root = self.registry.resolve_run_paths(run_id)["snapshot_dir"]
        config = self._read_json_artifact(root / "strategy_run.json")
        candidates = []
        contexts = {}
        paths = []
        for child in children:
            performance = child["cash_performance"]
            report = child["cash_native_validation"]
            ledger = child["cash_ledger_result"]
            valuation = child["cash_valuation_result"]
            if report.get("status") != "valid" or performance.get(
                "result_hash"
            ) != report.get("result_hash"):
                raise ValueError(
                    "cash canonical bundle requires every native result identity"
                )
            candidate_config = config
            if "native_request" in child:
                from backtester.EngineRequest_backtester import validate_engine_request, strategy_run_from_engine_request
                request = child["native_request"]
                if not isinstance(request, dict):
                    raise ValueError("cash canonical native request is invalid")
                validate_engine_request(request)
                if (request.get("strategy", {}).get("strategy_id") != ledger.strategy_id
                    or request.get("request_id") != ledger.request_id or request.get("request_hash") != ledger.request_hash
                    or valuation.strategy_id != ledger.strategy_id or valuation.request_id != ledger.request_id
                    or valuation.request_hash != ledger.request_hash or valuation.source_bundle_id != ledger.source_bundle_id
                    or valuation.source_content_hash != ledger.source_content_hash
                    or performance.get("candidate_id") != ledger.strategy_id or performance.get("request_hash") != ledger.request_hash
                    or performance.get("source_bundle_id") != ledger.source_bundle_id or performance.get("source_content_hash") != ledger.source_content_hash
                    or report.get("errors")):
                    raise ValueError("cash canonical native request identity differs")
                candidate_config = strategy_run_from_engine_request(request)
            tables = {
                "equity_curve": performance["equity_curve"]["path"],
                "cash_valuation_series": valuation.artifacts["valuation_series"][
                    "path"
                ],
            }
            candidates.append(
                {
                    "strategy_id": ledger.strategy_id,
                    "request_id": ledger.request_id,
                    "request_hash": ledger.request_hash,
                    "source_bundle_id": ledger.source_bundle_id,
                    "source_content_hash": ledger.source_content_hash,
                    "config": candidate_config,
                    "result_type": "cash_spot",
                    "table_paths": tables,
                    "run_validation": {"result_validation": report},
                }
            )
            paths.extend(child.get("exported_files") or [])
            paths.extend(child.get("metrics_artifacts") or [])
            contexts[ledger.strategy_id] = {
                "schema_version": "cash_reporting_context.v1",
                "cash_ledger_result": asdict(ledger),
                "cash_valuation_result": asdict(valuation),
                "cash_performance": performance,
                "cash_native_validation": report,
                "exported_files": child.get("exported_files") or [],
                "metrics_artifacts": child.get("metrics_artifacts") or [],
                "cash_valuation_artifacts": child.get("cash_valuation_artifacts"),
            }
        paths = list(dict.fromkeys([*paths, *(results.get("exported_files") or [])]))
        bundle = build_canonical_result_bundle(
            run_id=run_id,
            candidates=candidates,
            table_paths=candidates[0]["table_paths"] if len(candidates) == 1 else {},
            artifact_paths=paths,
            artifact_type="cash_spot_bundle",
            result_table_kernel="rust_cash_nav_performance.v1",
        )
        if results.get("execution_counts"):
            bundle["execution_counts"] = results["execution_counts"]
        self.registry.write_snapshot_file(
            run_id, "canonical_result_bundle.json", bundle
        )
        path = root / "canonical_result_bundle.json"
        results["validated_canonical_bundle_path"] = str(path)
        results["exported_files"] = list(dict.fromkeys([*paths, str(path)]))
        if len(contexts) == 1 and not results.get("cash_matrix_results"):
            context = next(iter(contexts.values()))
            context["validated_canonical_bundle_path"] = str(path)
        else:
            context = {
                "schema_version": "cash_matrix_reporting_context.v1",
                "candidates": contexts,
                "execution_counts": results["execution_counts"],
                "validated_canonical_bundle_path": str(path),
                "portfolio_matrix_summary": results.get("portfolio_matrix_summary"),
                "replay_inputs": results.get("replay_inputs"),
            }
        self.registry.write_snapshot_file(
            run_id, "cash_reporting_context.json", context
        )
        return path

    def _resume_validated_cash_reports(
        self, run_id, emit, *, financial_integrity_receipt
    ):
        """Resume only publication of a completed native account and metrics."""
        paths = self.registry.resolve_run_paths(run_id)
        root = paths["snapshot_dir"]
        registry = self.registry.load_registry_entry(run_id)
        stages = self.registry.load_stage_status(run_id)
        state = {item["stage"]: item for item in stages["stages"]}
        if (
            registry.get("status") not in {"failed", "interrupted"}
            or any(
                state.get(key, {}).get("status") != "completed"
                for key in (
                    "config_validation",
                    "dataloader",
                    "backtester",
                    "valid",
                    "metricstracker",
                )
            )
            or state.get("app_export", {}).get("status") != "failed"
            or self.registry.result_packages.commit_path(run_id).exists()
        ):
            raise ValueError(
                "cash report resume requires closed validated finance and completed metrics"
            )
        receipt = financial_integrity_receipt
        if receipt.get("run_id") != run_id or not receipt.get("financial_files"):
            raise ValueError("cash resume requires a trusted complete byte receipt")
        recorded = {}
        for record in receipt["financial_files"]:
            path = Path(io_path(record["path"]))
            if path.is_symlink():
                raise ValueError("cash resume input is a symlink")
            path.resolve(strict=True).relative_to(Path(io_path(root)).resolve())
            if self._hash_file(path).removeprefix("sha256:") != record["sha256"]:
                raise ValueError("cash resume financial byte receipt differs")
            recorded[str(path)] = record["sha256"]
        context_path = root / "cash_reporting_context.json"
        if str(Path(io_path(context_path))) not in recorded:
            raise ValueError("cash resume receipt does not bind reporting context")
        saved = self._read_json_artifact(context_path)
        matrix_saved = saved.get("schema_version") == "cash_matrix_reporting_context.v1"
        contexts = list(saved["candidates"].values()) if matrix_saved else [saved]
        children = []
        reports = []
        required = {str(Path(io_path(root / "result_validation_report.json")))}
        for context in contexts:
            child = dict(context)
            child["cash_ledger_result"] = CashLedgerOnlyResult(
                **context["cash_ledger_result"]
            )
            child["cash_valuation_result"] = CashValuationResult(
                **context["cash_valuation_result"]
            )
            ledger, valuation = (
                child["cash_ledger_result"],
                child["cash_valuation_result"],
            )
            performance, report = (
                child["cash_performance"],
                child["cash_native_validation"],
            )
            if (
                performance.get("result_hash") != report.get("result_hash")
                or performance.get("request_hash") != ledger.request_hash
                or performance.get("source_content_hash") != ledger.source_content_hash
                or valuation.request_hash != ledger.request_hash
            ):
                raise ValueError("cash resume native validation identity differs")
            reports.append(report)
            required.update(
                str(Path(io_path(value)))
                for value in [
                    performance["metrics"]["Native_result_path"],
                    performance["equity_curve"]["path"],
                    *child["metrics_artifacts"],
                ]
            )
            for value in [*ledger.artifacts.values(), *valuation.artifacts.values()]:
                for key in ("path", "manifest_path"):
                    if value.get(key):
                        required.add(str(Path(io_path(value[key]))))
            refs = child.get("cash_valuation_artifacts")
            if not isinstance(refs, dict):
                raise ValueError("cash resume omits valuation summary locators")
            required.update(
                str(Path(io_path(refs[key])))
                for key in ("summary_path", "manifest_path")
            )
            children.append(child)
        batch = self._read_json_artifact(root / "result_validation_report.json")
        receipt_hashes = receipt.get("result_hashes") or [receipt.get("result_hash")]
        if (
            batch.get("status") != "valid"
            or batch.get("reports") != reports
            or receipt_hashes != [report["result_hash"] for report in reports]
            or not required.issubset(recorded)
        ):
            raise ValueError(
                "cash resume receipt omits or differs from native financial identities"
            )
        results = dict(children[0]) if len(children) == 1 else {}
        if matrix_saved:
            results.update(
                cash_matrix_results=children,
                execution_counts=saved["execution_counts"],
                portfolio_matrix_summary=saved["portfolio_matrix_summary"],
                replay_inputs=saved.get("replay_inputs"),
                exported_files=[
                    path
                    for child in children
                    for path in child.get("exported_files", [])
                ],
            )
        ledger = children[0]["cash_ledger_result"]
        raw = self._read_json_artifact(root / "run_config.json")
        snapshot = self._read_json_artifact(root / "run_snapshot.json")
        config_file = Path(snapshot["resolved_configs"]["run_config"]["config_path"])
        if self._load_json_config(config_file) != raw:
            raise ValueError("cash resume saved/current CONFIG differs")
        config_data = _autorunner_config_loader_cls()().load_config(str(config_file))
        ref = self._read_json_artifact(root / "market_data_bundle_ref.json")
        bundle = MarketDataBundleV3.open(io_path(ref["manifest_path"]))
        if (
            bundle.bundle_id != ledger.source_bundle_id
            or bundle.content_hash != ledger.source_content_hash
        ):
            raise ValueError("cash resume source bundle differs")
        bound_path = root / "bound_engine_request.json"
        request = (
            self._read_json_artifact(bound_path)
            if bound_path.is_file()
            else config_data.engine_request
        )
        bundle.validate_against_engine_request(request)
        if not self._verify_saved_reporting_source_bytes(bundle, receipt):
            raise ValueError("cash resume receipt must bind every sealed source byte")
        self._write_cash_canonical_bundle(run_id, results)
        results.setdefault("results", [])
        results.setdefault("portfolio_results", [])
        metrics = {
            "tasks": [
                {
                    "source_path": child["cash_performance"]["equity_curve"]["path"],
                    "output_path": child["metrics_artifacts"][0],
                    "metadata_path": child["metrics_artifacts"][1],
                }
                for child in children
            ]
        }
        stages.pop("failure", None)
        state["app_export"].pop("failure", None)
        stages["status"] = "running"
        registry["status"] = "running"

        def sync_live_state(message=None):
            registry["current_stage"] = stages.get("current_stage")
            registry["current_stage_message"] = message
            self.registry.write_stage_status(run_id, stages)
            self.registry.write_registry_entry(registry)

        tracker = ProgressTracker()

        def progress(**kwargs):
            publish_progress(emit, build_progress_event(**kwargs), tracker=tracker)

        sync_live_state("Resuming validated cash publication only")
        outcome = self._finalize_autorunner_outputs(
            run_id=run_id,
            config_file=config_file,
            raw_config=raw,
            config_data=config_data,
            config_meta=self._load_app_config_metadata(config_file),
            data=bundle.primary_frame(
                financial_window=(
                    str(request["data_requirements"]["start_date"]),
                    str(request["data_requirements"]["end_date"]),
                )
                if (
                    (request.get("simulation") or {}).get("cash_quantity_capability")
                    or {}
                ).get("schema_version")
                == "cash_quantity_execution.v5"
                else None
            ),
            market_data_bundle=bundle,
            bundle_reuse_source=registry.get("sealed_bundle_reuse"),
            backtest_results=results,
            portfolio_matrix_summary_path=None,
            metrics_summary=metrics,
            stage_status=stages,
            registry_payload=registry,
            run_paths=paths,
            emit=emit,
            progress=progress,
            sync_live_state=sync_live_state,
        )
        for record in receipt["financial_files"]:
            # The context/canonical envelopes are publication metadata; finance remains immutable.
            if Path(record["path"]).name == "cash_reporting_context.json":
                continue
            if (
                self._hash_file(Path(record["path"])).removeprefix("sha256:")
                != record["sha256"]
            ):
                raise ValueError("cash publication changed a native financial byte")
        return outcome

    def _resume_committed_cash_reports(self, run_id, emit):
        """Complete benchmark publication for an already committed cash result."""
        import copy
        from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config, plan_strategy_execution
        from backtester.SavedBenchmark_backtester import produce_config_benchmarks

        store = self.registry.result_packages
        paths = self.registry.resolve_run_paths(run_id)
        root = paths["snapshot_dir"]
        registry = self.registry.load_registry_entry(run_id)
        stages = self.registry.load_stage_status(run_id)
        state = {item["stage"]: item for item in stages["stages"]}
        if (registry.get("status") not in {"failed", "interrupted"}
                or not module_matches(str(registry.get("module") or ""), "autorunner")
                or any(state.get(k, {}).get("status") != "completed" for k in
                       ("config_validation", "dataloader", "backtester", "valid"))
                or any(item["status"] not in {"completed", "skipped"} for item in stages["stages"]
                       if item["stage"] not in {"metricstracker", "statanalyser", "app_export"})):
            raise ValueError("committed cash resume requires interrupted validated primary")
        package_path = store.commit_path(run_id)
        package_hash = self._hash_file(package_path)
        package = store.load_committed(run_id)
        workflow = package.get("workflow")
        if workflow not in {"parameter_matrix", "single_backtest"}:
            raise ValueError("committed cash resume requires a supported workflow")
        artifacts = package["artifacts"]
        for artifact in artifacts:
            store.verify_artifact_path(run_id, store.app_root / artifact["relative_path"])

        def one(kind):
            rows = [a for a in artifacts if a["artifact_type"] == kind]
            if len(rows) != 1:
                raise ValueError(f"committed cash resume requires unique {kind}")
            return self._read_json_artifact(store.app_root / rows[0]["relative_path"])

        canonical = one("canonical_result_bundle_json")
        requests = (one("engine_request_collection.v2") if workflow == "parameter_matrix"
                    else [self._read_json_artifact(root / "bound_engine_request.json")])
        lineage = one("data_lineage_manifest_json")
        snapshot = self._read_json_artifact(root / "run_snapshot.json")
        health = self._read_json_artifact(root / "dataloader_health.json")
        for name, path in (("run_snapshot", root / "run_snapshot.json"),
                           ("dataloader_health", root / "dataloader_health.json")):
            links = [x for x in lineage["linked_artifacts"] if x.get("artifact_type") == name]
            if len(links) != 1 or self._hash_file(path) != links[0].get("content_hash"):
                raise ValueError(f"committed cash resume {name} identity differs")
        config_file = Path(snapshot["resolved_configs"]["run_config"]["config_path"])
        config_file.resolve(strict=True).relative_to(self.repo_root.resolve())
        strategy_file = root / "strategy_run.json"
        for key, path in (("run_config", config_file), ("strategy_run_config", strategy_file)):
            if self._hash_file(path) != lineage["config"][key]["content_hash"]:
                raise ValueError("committed cash resume CONFIG identity differs")
        raw = self._load_json_config(config_file)
        if raw != self._read_json_artifact(root / "run_config.json"):
            raise ValueError("committed cash resume saved CONFIG differs")
        normalized = normalize_strategy_run_config(raw, source_path=config_file, repo_root=self.repo_root)
        if normalized != self._read_json_artifact(strategy_file):
            raise ValueError("committed cash resume normalization differs")
        plan = plan_strategy_execution(normalized)
        config_data = _autorunner_config_loader_cls()().load_config(str(config_file))
        if config_data is None or config_data.statanalyser_config.get("enabled") is not False:
            raise ValueError("committed cash resume cannot establish statistics stage")
        candidates = {x["candidate_id"] for x in package["candidates"]}
        if workflow == "single_backtest" and (len(package["candidates"]) != 1 or len(canonical["candidates"]) != 1):
            raise ValueError("committed cash resume single candidate differs")
        ref = self._read_json_artifact(root / "market_data_bundle_ref.json")
        bundle = MarketDataBundleV3.open(io_path(ref["manifest_path"]))
        if workflow == "single_backtest":
            from backtester.EngineRequest_backtester import validate_engine_request
            from backtester.EvaluationInterval_backtester import resolve_evaluation_interval, apply_evaluation_interval
            request = requests[0]
            validate_engine_request(request)
            if request["request_hash"] != canonical["candidates"][0]["request_hash"]:
                interval = resolve_evaluation_interval(engine_request=request, manifest=bundle.read_manifest(), execution_session_labels=bundle.load_execution_timeline()["session_label"].tolist())
                request = apply_evaluation_interval(request, interval)
                validate_engine_request(request)
            requests = [request]
        requested = {x["strategy"]["strategy_id"] for x in requests}
        saved = {x["strategy_id"] for x in canonical["candidates"]}
        if (not candidates or candidates != requested or candidates != saved
                or len(requests) != len(candidates)
                or len(canonical["candidates"]) != len(candidates)
                or canonical.get("validation", {}).get("status") != "valid"
                or canonical.get("validation", {}).get("validated_candidates") != len(candidates)
                or (workflow == "parameter_matrix" and any(canonical.get("execution_counts", {}).get(key) != len(candidates) for key in ("domain_count", "selected_count", "executed_count")))):
            raise ValueError("committed cash resume candidate set differs")
        by_id = {x["strategy"]["strategy_id"]: x for x in requests}
        for candidate in canonical["candidates"]:
            request = by_id[candidate["strategy_id"]]
            validation = candidate["run_validation"]["result_validation"]
            if (candidate["request_hash"] != request["request_hash"]
                    or request["lineage"]["plan_hash"] != plan["plan_hash"]
                    or candidate["source_bundle_id"] != bundle.bundle_id
                    or candidate["source_content_hash"] != bundle.content_hash
                    or validation.get("status") != "valid"
                    or validation.get("result_hash") not in canonical["result_hashes"]):
                raise ValueError("committed cash resume native identity differs")
            bundle.validate_against_engine_request(request)
        ids = [a.get("candidate_id") for a in artifacts if a["artifact_type"] == "cash_valuation_result.v1"]
        if len(ids) != len(candidates) or set(ids) != candidates:
            raise ValueError("committed cash resume incomplete valuations")
        metrics = [a for a in artifacts if a["artifact_type"] == "metricstracker_metadata"]
        parquet = {Path(a["relative_path"]).name for a in artifacts if a["artifact_type"] == "metricstracker_parquet"}
        hashes = {c["strategy_id"]: c["run_validation"]["result_validation"]["result_hash"] for c in canonical["candidates"]}
        if len(set(hashes.values())) != len(candidates) or set(hashes.values()) != set(canonical["result_hashes"]):
            raise ValueError("committed cash resume result identities differ")
        seen = set()
        for record in metrics:
            name = Path(record["relative_path"]).name
            rows = self._read_json_artifact(store.app_root / record["relative_path"])
            if not name.endswith("_metadata.json") or name[:-14] + "_metrics.parquet" not in parquet or len(rows) != 1:
                raise ValueError("committed cash resume metrics pair differs")
            candidate_id = rows[0]["Backtest_id"]
            if candidate_id in seen or hashes.get(candidate_id) != rows[0].get("Native_result_hash"):
                raise ValueError("committed cash resume metrics identity differs")
            seen.add(candidate_id)
        if seen != candidates or len(parquet) != len(candidates):
            raise ValueError("committed cash resume incomplete metrics")
        manifest = self.registry.load_artifact_manifest(run_id)
        committed = {str((store.app_root / a["relative_path"]).resolve()): a for a in artifacts}
        for item in manifest["artifacts"]:
            record = committed.get(str(Path(item["path"]).resolve()))
            if (item.get("status") != "ready" or not record
                    or (item["artifact_type"] != record["artifact_type"]
                        and not (item["artifact_type"] == "chart_payload" and record["artifact_type"] == "managed_artifact"))):
                raise ValueError("committed cash resume artifact manifest differs")
        receipt_path = root / f"committed_report_resume_{self._new_run_id()}.json"
        with receipt_path.open("x", encoding="utf-8") as stream:
            json.dump({"run_id": run_id, "package_hash_observed": package_hash,
                       "original_registry": copy.deepcopy(registry),
                       "original_stage_status": copy.deepcopy(stages)}, stream, indent=2)
        relations = produce_config_benchmarks(self.registry, run_id, raw)
        if len(relations) != len(candidates) or {r["relation"]["primary"]["candidate_id"] for r in relations} != candidates:
            raise ValueError("committed cash resume benchmark relations incomplete")
        if self._hash_file(package_path) != package_hash:
            raise ValueError("committed cash resume primary package changed")
        for artifact in artifacts:
            store.verify_artifact_path(run_id, store.app_root / artifact["relative_path"])
        self._mark_stage(stages, "metricstracker", "completed", "Committed metrics verified")
        self._mark_stage(stages, "statanalyser", "skipped", "Disabled in saved CONFIG")
        self._mark_stage(stages, "app_export", "completed", "Benchmarks and committed artifacts verified")
        if any(item["status"] not in {"completed", "skipped"} for item in stages["stages"]):
            raise ValueError("committed cash resume contains unresolved stages")
        emit("app_export", "Finalizing recovered app registry")
        return self._complete_autorunner_registry(
            run_id, config_file, config_data, raw, self._load_app_config_metadata(config_file),
            health, lineage, manifest, stages, registry, paths,
        )

    def resume_validated_autorunner_reports(
        self,
        run_id: str,
        emit: Callable[[str, str], None],
        *,
        financial_integrity_receipt: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Resume reports only; the caller must supply a trusted prior byte receipt."""
        import copy
        import time
        from backtester.StrategyRunConfig_backtester import (
            normalize_strategy_run_config,
            plan_strategy_execution,
        )
        from backtester.UnifiedBacktestRunner_backtester import (
            UnifiedBacktestRunnerBacktester,
        )

        started = time.monotonic()
        cash_context = (
            self.registry.resolve_run_paths(run_id)["snapshot_dir"]
            / "cash_reporting_context.json"
        )
        if io_is_file(cash_context) and self.registry.result_packages.commit_path(run_id).is_file():
            return self._resume_committed_cash_reports(run_id, emit)
        if io_is_file(cash_context):
            return self._resume_validated_cash_reports(
                run_id, emit, financial_integrity_receipt=financial_integrity_receipt
            )
        paths = self.registry.resolve_run_paths(run_id)
        registry_payload = self.registry.load_registry_entry(run_id)
        stage_status = self.registry.load_stage_status(run_id)
        stages = {s["stage"]: s for s in stage_status.get("stages", [])}
        if (
            registry_payload.get("status") not in {"failed", "interrupted"}
            or not module_matches(
                str(registry_payload.get("module") or ""), "autorunner"
            )
            or any(
                stages.get(s, {}).get("status") != "completed"
                for s in ("config_validation", "dataloader", "backtester")
            )
            or stages.get("valid", {}).get("status") not in {"pending", "completed"}
            or stages.get("metricstracker", {}).get("status") == "completed"
            or stages.get("app_export", {}).get("status") != "pending"
            or self.registry.result_packages.commit_path(run_id).exists()
        ):
            raise ValueError(
                "report resume requires a closed valid run with pending app export"
            )
        root = paths["snapshot_dir"]
        raw = self._read_json_artifact(root / "run_config.json")
        platform = self._dict_or_empty(raw.get("platform"))
        if (
            platform.get("workflow_id") != "parameter_matrix"
            or platform.get("strategy_mode_id") != "multi_asset_portfolio"
            or "perpetual_execution_config"
            in self._dict_or_empty(raw.get("simulation"))
        ):
            raise ValueError("report resume supports portfolio parameter_matrix only")
        snapshot = self._read_json_artifact(root / "run_snapshot.json")
        config_file = Path(
            snapshot["resolved_configs"]["run_config"]["config_path"]
        ).resolve(strict=True)
        if self._load_json_config(config_file) != raw:
            raise ValueError("saved/current CONFIG identity mismatch")
        normalized = normalize_strategy_run_config(
            raw, source_path=config_file, repo_root=self.repo_root
        )
        if normalized != self._read_json_artifact(
            root / "strategy_run.json"
        ) or plan_strategy_execution(normalized) != self._read_json_artifact(
            root / "execution_plan.json"
        ):
            raise ValueError("saved normalized CONFIG/execution plan identity mismatch")
        config_data = _autorunner_config_loader_cls()().load_config(str(config_file))
        if config_data is None or not isinstance(config_data.engine_request, dict):
            raise ValueError("saved CONFIG cannot compile its EngineRequest")
        engine_request = config_data.engine_request
        preflight_execution_capability(engine_request)
        context = self._load_saved_autorunner_reporting_context(
            run_id,
            financial_integrity_receipt=financial_integrity_receipt,
        )
        ref = self._read_json_artifact(root / "market_data_bundle_ref.json")
        manifest_path = str(ref["manifest_path"])
        if manifest_path.startswith("\\\\?\\UNC\\"):
            manifest_path = "\\\\" + manifest_path[8:]
        elif manifest_path.startswith("\\\\?\\"):
            manifest_path = manifest_path[4:]
        if Path(io_path(manifest_path)).is_symlink() or not io_is_file(manifest_path):
            raise ValueError("saved source manifest is not an owned regular file")
        bundle_path = Path(manifest_path).resolve()
        bundle_path.relative_to(root.resolve())
        bundle = MarketDataBundleV3.open(io_path(bundle_path))
        if (
            bundle.bundle_id != ref.get("bundle_id")
            or bundle.content_hash != ref.get("content_hash")
            or bundle.bundle_id != registry_payload.get("market_data_bundle_id")
            or bundle.content_hash != registry_payload.get("market_data_bundle_hash")
        ):
            raise ValueError("saved source bundle identity mismatch")
        bundle.validate_against_engine_request(engine_request)
        source_bytes_reused = self._verify_saved_reporting_source_bytes(
            bundle, financial_integrity_receipt
        )
        if not source_bytes_reused:
            validate_market_data_bundle_v3_replay(
                bundle.read_manifest(), bundle.manifest_path.parent
            )
        from backtester.EngineRequest_backtester import strategy_run_from_engine_request
        from backtester.EvaluationInterval_backtester import (
            _required_reference_ids,
            apply_evaluation_interval,
            resolve_evaluation_interval,
        )

        timeline = bundle.load_execution_timeline()
        references = {}
        for feature_id in _required_reference_ids(
            engine_request.get("data_requirements") or {}
        ):
            reference_rows = bundle.load_reference_rows(feature_id)
            if "source_session_label" in reference_rows.columns:
                references[feature_id] = (
                    reference_rows["source_session_label"].astype(str).tolist()
                )
            del reference_rows
        interval = resolve_evaluation_interval(
            engine_request=engine_request,
            manifest=bundle.read_manifest(),
            execution_session_labels=timeline["session_label"]
            .astype(str)
            .drop_duplicates()
            .tolist(),
            reference_session_labels=references,
        )
        execution_request = apply_evaluation_interval(engine_request, interval)
        del references, timeline
        execution_config = strategy_run_from_engine_request(execution_request)
        runner = UnifiedBacktestRunnerBacktester(logger=self.logger)
        portfolio_config = runner._portfolio_config_from_normalized(execution_config)
        portfolio_config["execution_plan"] = runner._execution_plan(execution_config)
        variants = runner._portfolio_variants_for_workflow(
            portfolio_config=portfolio_config,
            raw_config=execution_config,
        )
        requests = runner._resolved_engine_requests_for_variants(
            engine_request=execution_request,
            variants=variants,
        )
        rows = context["summary"]["rows"]
        if len(requests) != len(rows):
            raise ValueError(
                "saved Matrix candidate count differs from compiled CONFIG"
            )
        for index, (request, row) in enumerate(zip(requests, rows)):
            if variants[index]["config"] != context["canonical"]["candidates"][
                index
            ].get("config"):
                raise ValueError(
                    "saved candidate full financial CONFIG identity mismatch"
                )
            descriptor = row.get("candidate_detail_artifact") or {}
            if (
                descriptor.get("run_id") != run_id
                or descriptor.get("candidate_index") != index
                or descriptor.get("candidate_id") != request["strategy"]["strategy_id"]
                or descriptor.get("request_id") != request["request_id"]
                or descriptor.get("request_hash") != request["request_hash"]
            ):
                raise ValueError("saved candidate EngineRequest identity mismatch")
        receipt_bytes = json.dumps(
            financial_integrity_receipt, sort_keys=True, separators=(",", ":")
        ).encode()
        attempt = {
            "mode": "validated_report_only",
            "original_registry": copy.deepcopy(registry_payload),
            "original_stage_status": copy.deepcopy(stage_status),
            "financial_integrity_receipt": financial_integrity_receipt,
            "receipt_payload_sha256": hashlib.sha256(receipt_bytes).hexdigest(),
            "receipt_trust": "caller-trusted prior content baseline; native validation did not bind table byte hashes",
            "source_bundle_id": bundle.bundle_id,
            "source_content_hash": bundle.content_hash,
            "source_validation": (
                "prior_native_validation_with_trusted_complete_byte_baseline"
                if source_bytes_reused
                else "fresh_native_replay"
            ),
            "source_replay_performed": not source_bytes_reused,
            "candidate_count": len(requests),
            "status": "running",
        }
        attempt_name = f"report_resume_{self._new_run_id()}.json"
        self.registry.write_snapshot_file(run_id, attempt_name, attempt)
        self._mark_stage(
            stage_status, "valid", "completed", "Restored from saved validated report"
        )
        stage_status["status"] = "running"
        registry_payload["status"] = "running"
        tracker = ProgressTracker()

        def sync_live_state(message=None):
            registry_payload["current_stage"] = stage_status.get("current_stage")
            registry_payload["current_stage_message"] = message
            self.registry.write_stage_status(run_id, stage_status)
            self.registry.write_registry_entry(registry_payload)

        def progress(**kwargs):
            publish_progress(emit, build_progress_event(**kwargs), tracker=tracker)

        sync_live_state("Resuming validated reports")
        try:
            metrics = self._run_metrics_stage(
                stage_status,
                context["backtest_results"],
                config_data.metricstracker_config,
                emit,
                metrics_context={
                    "market_data_bundle_manifest": str(bundle.manifest_path),
                    "bar_time_contract": self._dict_or_empty(raw.get("data")).get(
                        "bar_time"
                    ),
                    "benchmark_symbol": self._benchmark_symbol(raw),
                    "benchmark_provider": self._benchmark_provider(raw),
                },
            )
            data = bundle.primary_frame()
            result = self._finalize_autorunner_outputs(
                run_id=run_id,
                config_file=config_file,
                raw_config=raw,
                config_data=config_data,
                config_meta=self._load_app_config_metadata(config_file),
                data=data,
                market_data_bundle=bundle,
                bundle_reuse_source=registry_payload.get("sealed_bundle_reuse"),
                backtest_results=context["backtest_results"],
                portfolio_matrix_summary_path=context["summary_path"],
                metrics_summary=metrics,
                stage_status=stage_status,
                registry_payload=registry_payload,
                run_paths=paths,
                emit=emit,
                progress=progress,
                sync_live_state=sync_live_state,
            )
            attempt["status"] = result["status"]
            return result
        except Exception as exc:
            attempt["status"] = "failed"
            attempt["error"] = str(exc)
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="metricstracker",
                message=f"report resume failed: {exc}",
            )
        finally:
            attempt["elapsed_seconds"] = time.monotonic() - started
            try:
                from runtime_transport import rust_core_bridge

                process = rust_core_bridge._ENGINE_SERVICE_CLIENT.process
                if process is not None:
                    binary = Path(process.args[0]).resolve(strict=True)
                    digest = hashlib.sha256()
                    with binary.open("rb") as stream:
                        for block in iter(lambda: stream.read(1024 * 1024), b""):
                            digest.update(block)
                    attempt["report_binary"] = {
                        "path": str(binary),
                        "sha256": digest.hexdigest(),
                    }
            except Exception as exc:
                attempt["report_binary_observation_error"] = str(exc)
            self.registry.write_snapshot_file(run_id, attempt_name, attempt)

    def _replay_registry_metadata(self, replay):
        """Bind original server-owned input bytes; never accept client filesystem paths."""
        from runtime_contracts.windows_path_io import assert_no_symlink_ancestry

        raw_app_root = Path(io_path(self.registry.app_paths["root"]))
        app_root = raw_app_root.resolve()
        inputs = []
        for record in replay["immutable_inputs"]:
            path = assert_no_symlink_ancestry(
                record["path"],
                root=raw_app_root,
                error_message="replay immutable input ancestry is a symlink",
            )
            relative = path.relative_to(app_root)
            digest = hashlib.sha256()
            with open(io_path(path), "rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            actual = "sha256:" + digest.hexdigest()
            if actual != record["content_hash"]:
                raise ValueError("replay immutable input changed before publication")
            inputs.append(
                {"relative_path": relative.as_posix(), "content_hash": actual}
            )
        collection = assert_no_symlink_ancestry(
            replay["request_collection_path"],
            root=raw_app_root,
            error_message="replay request collection ancestry is a symlink",
        )
        return {
            "immutable_inputs": inputs,
            "immutable_provenance": {
                key: str(replay[key])
                for key in ("native_sha256", "source_bundle_id", "source_content_hash")
            },
            "replay_request_collection": collection.relative_to(app_root).as_posix(),
        }

    def _finalize_autorunner_outputs(
        self,
        *,
        run_id,
        config_file,
        raw_config,
        config_data,
        config_meta,
        data,
        market_data_bundle,
        bundle_reuse_source,
        backtest_results,
        portfolio_matrix_summary_path,
        metrics_summary,
        stage_status,
        registry_payload,
        run_paths,
        emit,
        progress,
        sync_live_state,
    ) -> Dict[str, Any]:
        """Publish the same normal/report-only autorunner output tail."""
        cash_children = backtest_results.get("cash_matrix_results")
        if isinstance(cash_children, list):
            tasks = (metrics_summary or {}).get("tasks", [])
            for child in cash_children:
                matching = [
                    task
                    for task in tasks
                    if task.get("source_path")
                    == child["cash_performance"]["equity_curve"]["path"]
                ]
                if len(matching) != 1:
                    raise ValueError("cash matrix metrics task identity differs")
                child["metrics_artifacts"] = [
                    matching[0]["output_path"],
                    matching[0]["metadata_path"],
                ]
            backtest_results["metrics_artifacts"] = [
                path for child in cash_children for path in child["metrics_artifacts"]
            ]
            self._write_cash_canonical_bundle(run_id, backtest_results)
        else:
            if isinstance(backtest_results.get("cash_performance"), dict):
                tasks = (metrics_summary or {}).get("tasks", [])
                if len(tasks) == 1:
                    backtest_results["metrics_artifacts"] = [
                        tasks[0]["output_path"],
                        tasks[0]["metadata_path"],
                    ]
                self._write_cash_canonical_bundle(run_id, backtest_results)
        stat_summary = self._run_statanalyser_stage(
            stage_status,
            data,
            config_data,
            emit,
        )

        progress(
            major_stage="app_export",
            substep="export_start",
            substep_current=1,
            substep_total=2,
            status="running",
            message="Starting app export",
        )
        try:
            artifacts = self._collect_autorunner_artifacts(
                backtest_results=backtest_results,
                metrics_summary=metrics_summary,
                stat_summary=stat_summary,
            )
            if portfolio_matrix_summary_path is not None:
                artifacts.append(portfolio_matrix_summary_path)
            canonical_path = backtest_results.get("validated_canonical_bundle_path")
            authoritative = Path(str(canonical_path)) if canonical_path else None
            if authoritative is not None and not io_is_file(authoritative):
                raise ValueError("validated canonical result handoff is missing")
            artifacts = self._normalize_managed_artifact_names(
                run_id=run_id,
                module="autorunner",
                config_file=config_file,
                config_data=config_data,
                artifacts=artifacts,
                preserve_paths=tuple(
                    ([authoritative] if authoritative is not None else [])
                    + (
                        [
                            Path(path)
                            for path in backtest_results.get("metrics_artifacts", [])
                        ]
                        if (
                            isinstance(backtest_results.get("cash_performance"), dict)
                            or isinstance(
                                backtest_results.get("cash_matrix_results"), list
                            )
                        )
                        else []
                    )
                ),
            )
            if canonical_path:
                authoritative = Path(str(canonical_path))
                if not io_is_file(authoritative):
                    raise ValueError("validated canonical result handoff is missing")
                artifacts = self._existing_paths([*artifacts, authoritative])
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
            if bundle_reuse_source is not None:
                data_lineage_manifest["sealed_bundle_reuse"] = {
                    **bundle_reuse_source,
                    "consumed_manifest_path": str(market_data_bundle.manifest_path),
                    "consumed_bundle_id": market_data_bundle.bundle_id,
                    "consumed_content_hash": market_data_bundle.content_hash,
                }
                self.registry.write_snapshot_file(
                    run_id, "data_lineage_manifest.json", data_lineage_manifest
                )
            lineage_path = self.registry.build_run_paths(run_id)[
                "data_lineage_manifest"
            ]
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
            detail_artifacts = self._completion_backtest_detail_artifacts(
                run_id,
                artifacts,
                backtest_results,
                raw_config,
                config_data,
            )
            if detail_artifacts:
                artifact_manifest["artifacts"].extend(detail_artifacts)
            self.registry.write_artifact_manifest(run_id, artifact_manifest)
            data_lineage_manifest = self._finalize_data_lineage_manifest_links(
                run_id,
                data_lineage_manifest,
            )
            if isinstance(backtest_results.get("replay_inputs"), dict):
                registry_payload.update(
                    self._replay_registry_metadata(backtest_results["replay_inputs"])
                )
            self._publish_result_package(
                run_id=run_id,
                workflow=str(
                    self._dict_or_empty(raw_config.get("platform")).get("workflow_id")
                    or "backtest"
                ),
                artifacts=artifacts,
                backtest_results=backtest_results,
                artifact_manifest=artifact_manifest,
            )

            from backtester.SavedBenchmark_backtester import produce_config_benchmarks

            produce_config_benchmarks(self.registry, run_id, raw_config,
                                      acquire_source=self._acquire_benchmark_execution_source)
            emit("app_export", "Finalizing app registry")
            self._mark_stage(
                stage_status,
                "app_export",
                "completed",
                "Registry and manifests written",
            )
            sync_live_state("Registry and manifests written")
            progress(
                major_stage="app_export",
                substep="export_complete",
                substep_current=2,
                substep_total=2,
                status="completed",
                message="App export completed",
                unit="artifact",
                current=len(artifact_manifest["artifacts"]),
                total=len(artifact_manifest["artifacts"]),
                last_successful_substep="export_start",
            )
            return self._complete_autorunner_registry(
                run_id, config_file, config_data, raw_config, config_meta, dataloader_health,
                data_lineage_manifest, artifact_manifest, stage_status, registry_payload, run_paths,
            )
        except Exception as exc:
            self.logger.exception("Autorunner app export failed for %s", run_id)
            failure_builder = getattr(exc, "to_payload", None)
            failure = failure_builder() if callable(failure_builder) else None
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="app_export",
                message=f"app export failed: {exc}",
                failure=failure,
            )

    def _complete_autorunner_registry(
        self, run_id, config_file, config_data, raw_config, config_meta, dataloader_health,
        data_lineage_manifest, artifact_manifest, stage_status, registry_payload, run_paths,
    ):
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
        profile = cls._embedded_strategy_run_config(config) or config
        selected = cls._dict_or_empty(profile.get("combo_limits")).get(
            "execution_selection"
        )
        if isinstance(selected, list) and selected:
            domain = cls._parameter_candidate_count(profile)
            return f"{base}: domain_count={domain}; selected_count={len(selected)}; executed_count=pending"
        candidate_count = cls._display_parameter_candidate_count(config)
        details: List[str] = []
        if candidate_count > 1:
            details.append(
                f"parameter matrix with {candidate_count} parameter candidates"
            )
            details.append("Rust selected-candidate evaluation")
            details.append("building selected result artifacts")
        if not details:
            return base
        return f"{base}: " + "; ".join(details)

    @classmethod
    def _display_parameter_candidate_count(cls, config: Dict[str, Any]) -> int:
        strategy_run_config = cls._embedded_strategy_run_config(config)
        profile_config = strategy_run_config or config
        workflow = (
            cls._dict_or_empty(config.get("platform")).get("workflow_id")
            or cls._dict_or_empty(config.get("wfa_config")).get("workflow_id")
            or config.get("workflow_id")
            or cls._dict_or_empty(profile_config.get("platform")).get("workflow_id")
        )
        if workflow in {"walk_forward_analysis", "rolling_validation"}:
            return cls._parameter_candidate_count(profile_config)
        selected = cls._dict_or_empty(profile_config.get("combo_limits")).get(
            "execution_selection"
        )
        if isinstance(selected, list) and selected:
            return len(selected)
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

    def _completion_backtest_detail_artifacts(
        self,
        run_id: str,
        artifacts: List[Path],
        backtest_results: Dict[str, Any],
        raw_config: Dict[str, Any],
        config_data: Any,
    ) -> List[Dict[str, Any]]:
        """Save one fixed detail without fanning out a parameter matrix.

        Rust already persists matrix candidate artifacts and their descriptors.
        Completion therefore only materializes the single fixed result; matrix
        candidates remain static-artifact reads and are never recomputed here.
        """
        if backtest_results.get("result_type") == "usdt_perpetual":
            # Native details are read from the committed package and its one
            # candidate index. The legacy projector would reinterpret account
            # valuations as a portfolio and duplicate the financial result.
            return []

        raw_platform = self._dict_or_empty(raw_config.get("platform"))
        workflow_id = str(raw_platform.get("workflow_id") or "").strip()
        if not workflow_id:
            backtester_config = self._dict_or_empty(
                getattr(config_data, "backtester_config", {})
            )
            strategy_run_config = self._dict_or_empty(
                backtester_config.get("strategy_run_config")
            )
            workflow_id = str(
                self._dict_or_empty(strategy_run_config.get("platform")).get(
                    "workflow_id"
                )
                or ""
            ).strip()

        matrix_summary = self._dict_or_empty(
            backtest_results.get("portfolio_matrix_summary")
        )
        matrix_rows = matrix_summary.get("rows")
        variant_count = int(
            matrix_summary.get("variant_count")
            or (len(matrix_rows) if isinstance(matrix_rows, list) else 0)
        )
        if workflow_id == "parameter_matrix" or variant_count > 1:
            return []

        candidate_id = str(backtest_results.get("Backtest_id") or "").strip()
        if not candidate_id:
            portfolio_results = backtest_results.get("portfolio_results") or []
            first_result = portfolio_results[0] if portfolio_results else None
            if isinstance(first_result, dict):
                candidate_id = str(
                    first_result.get("strategy_id")
                    or first_result.get("Backtest_id")
                    or ""
                ).strip()
            else:
                candidate_id = str(
                    getattr(first_result, "strategy_id", "")
                    or getattr(first_result, "Backtest_id", "")
                    or ""
                ).strip()
        if not candidate_id:
            return []
        validate_canonical_candidate_id(candidate_id)
        return self._write_backtest_detail_payloads(
            run_id,
            artifacts,
            target_backtest_id=candidate_id,
        )

    @staticmethod
    def _backtest_result_message(backtest_results: Dict[str, Any]) -> str:
        counts = backtest_results.get("execution_counts")
        if isinstance(counts, dict):
            return "Backtest completed: " + "; ".join(
                f"{key}={counts[key]}"
                for key in ("domain_count", "selected_count", "executed_count")
            )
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
        return parameter_domain_values(spec)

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
        from validation_workflow.strategy_source import resolve_wfa_wrapper_path

        config_file = resolve_wfa_wrapper_path(config_path, repo_root=self.repo_root)
        run_id = self._new_run_id()
        run_paths = self.registry.build_run_paths(run_id)
        stage_status = self._new_stage_status(run_id, VALIDATION_WORKFLOW_CANONICAL)
        registry_payload = self._base_registry(
            run_id=run_id,
            module=VALIDATION_WORKFLOW_CANONICAL,
            entrypoint="app-run-center",
            status="running",
        )
        registry_payload["config_filename"] = config_file.name
        registry_payload["config_snapshot_dir"] = str(run_paths["snapshot_dir"])
        registry_payload["artifact_manifest_path"] = str(run_paths["artifact_manifest"])
        registry_payload["dataloader_health_path"] = str(run_paths["dataloader_health"])
        registry_payload["data_lineage_manifest_path"] = str(
            run_paths["data_lineage_manifest"]
        )
        return self._run_registered_workflow(
            registry_payload, stage_status,
            lambda: self._execute_registered_wfa(
                run_id, run_paths, config_file,
                stage_status, registry_payload, emit,
            ),
        )

    def _execute_registered_wfa(
        self, run_id, run_paths, config_file,
        stage_status, registry_payload, emit,
    ) -> Dict[str, Any]:
        WFAConfigLoader, ResultsExporter, WalkForwardEngine = self._wfa_dependencies()
        emit("config_validation", f"Validating {config_file.name}")
        try:
            loader = WFAConfigLoader(repo_root=self.repo_root)
            config_data = loader.load_required(str(config_file))
            raw_config = config_data.frozen.wrapper.raw()
            config_meta = self._app_config_metadata(raw_config, config_file)
        except Exception as exc:
            return self._fail_run(
                run_id=run_id, registry_payload=registry_payload,
                stage_status=stage_status, stage_name="config_validation", message=str(exc),
            )
        embedded_strategy_run_config = (
            config_data.backtester_config.get("strategy_run_config") or {}
        )
        try:
            wfa_admission_request = WalkForwardEngine.admission_request(
                embedded_strategy_run_config,
                config_data.wfa_config,
                request_id=f"{run_id}:execution_capability_preflight",
            )
        except ExecutionCapabilityPreflightError as exc:
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="config_validation",
                message=str(exc),
                failure=exc.to_payload(),
            )
        except ValueError as exc:
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name="config_validation",
                message=str(exc),
            )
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
            progress_callback=_wfa_progress_publisher(emit),
            market_data_bundle_root=run_paths["snapshot_dir"] / "market_data_bundle",
            artifact_output_dir=managed_root / "candidate_details",
            oos_artifact_owner_resolver=lambda request: self._wfa_oos_artifact_owner(
                run_id, request
            ),
            sealed_bundle_loader=lambda request,
            destination: self._reuse_sealed_market_data_bundle(
                reference=embedded_strategy_run_config["data"]["sealed_bundle_reuse"],
                engine_request=request,
                destination_root=destination
                / embedded_strategy_run_config["data"]["sealed_bundle_reuse"][
                    "bundle_id"
                ],
            )[0],
        )
        results = engine.run()
        if not results:
            return self._fail_run(
                run_id=run_id,
                registry_payload=registry_payload,
                stage_status=stage_status,
                stage_name=VALIDATION_WORKFLOW_CANONICAL,
                message=getattr(engine, "failure_message", None)
                or "validation_workflow failed",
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
        try:
            bundle_ref = self._dict_or_empty(results.get("market_data_bundle"))
            market_data_bundle = MarketDataBundleV3.open(
                str(bundle_ref.get("manifest_path") or "")
            )
            market_data_manifest = market_data_bundle.read_manifest()
            frame_capability = (wfa_admission_request.get("simulation") or {}).get("cash_quantity_capability") or {}
            frame_requirements = wfa_admission_request.get("data_requirements") or {}
            financial_window = (
                (str(frame_requirements["start_date"]), str(frame_requirements["end_date"]))
                if frame_capability.get("schema_version") == "cash_quantity_execution.v5"
                else None
            )
            wfa_data = market_data_bundle.primary_frame(financial_window=financial_window)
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
                self._link_wfa_perpetual_windows(results)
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
            lineage_raw_config = self._lineage_raw_config_with_embedded_strategy_run(
                config_data.frozen.wrapper.normalized(),
                config_data.frozen.strategy.normalized(),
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
            self._verify_frozen_wfa_publication(run_id, config_data, data_lineage_manifest)
            data_lineage_manifest = self._finalize_data_lineage_manifest_links(run_id, data_lineage_manifest)
            lineage_path = run_paths["data_lineage_manifest"]
            artifacts.append(lineage_path)
            artifacts.extend(
                [
                    run_paths["snapshot_dir"] / "market_data_bundle_ref.json",
                    market_data_bundle.manifest_path,
                    *market_data_bundle.artifact_paths(),
                ]
            )
            artifact_manifest, data_lineage_manifest = self._publish_wfa_projection(
                run_id,
                artifacts,
                results,
                data_lineage_manifest,
                config_data=config_data,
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
        except Exception as exc:
            message = f"WFA publication failed: {exc}"
            failure = None
            if isinstance(exc, WfaFrozenConfigMismatch):
                failure = {
                    "schema_version": "run_failure.v1",
                    "error_code": exc.error_code,
                    "stage": "app_export",
                    "message": message,
                }
            return self._fail_run(
                run_id=run_id, registry_payload=registry_payload,
                stage_status=stage_status, stage_name="app_export",
                message=message, failure=failure,
            )

    def _acquire_benchmark_execution_source(self, config, declaration, primary):
        from backtester.InitialHoldBenchmark_backtester import author_missing_benchmark_source
        from backtester.SavedBenchmark_backtester import identity_hash
        from dataloader.connectors.yfinance_connector import verify_benchmark_stock_identity

        timezone = config["data"]["bar_time"]["session_model"]["timezone"]
        def verify(provider, symbol, currency):
            if provider != "yfinance":
                raise ValueError("initial benchmark: provider instrument verification unavailable")
            verify_benchmark_stock_identity(symbol, currency, timezone)

        source = author_missing_benchmark_source(config, declaration, primary, verify)
        folder = self.registry.app_paths["root"] / "benchmark_source_configs"
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f"{identity_hash(source)}.json"
        content = json.dumps(source, ensure_ascii=False, sort_keys=True).encode("utf-8")
        try:
            with path.open("xb") as stream:
                stream.write(content)
        except FileExistsError:
            if path.read_bytes() != content:
                raise ValueError("initial benchmark: source configuration identity mismatch") from None
        result = self.run_autorunner_config(str(path), lambda stage, message: self.logger.info(
            "Benchmark execution source %s: %s", stage, message,
        ))
        if result.get("status") != "completed":
            raise ValueError(f"initial benchmark: source run failed: {result.get('failure')}")
        return result["run_id"]

    def _wfa_oos_artifact_owner(self, parent_run_id, request):
        from utils.filename_utils import artifact_run_id_from_canonical_id

        if request["workflow"]["run_scope"] not in {
            "validation_train_window",
            "validation_test_window",
        }:
            raise ValueError(
                "WFA child ownership requires an actual train or selected OOS request"
            )
        child_id = artifact_run_id_from_canonical_id(
            f"{parent_run_id}:{request['request_hash']}"
        )
        managed = (
            self.registry.build_run_paths(child_id)["snapshot_dir"]
            / "managed_artifacts"
        )
        return {
            "run_id": child_id,
            "managed_root": str(managed),
            "request_hash": request["request_hash"],
        }

    def _publish_cash_wfa_child(self, parent_run_id, owner, records, source_context, source_ref):
        """Prepare cash publication using the contract-bound writer entry point."""
        import copy
        from backtester.BacktestResult_backtester import CashLedgerOnlyResult, CashValuationResult
        from backtester.EngineRequest_backtester import validate_engine_request

        if not isinstance(owner, dict) or not records:
            raise ValueError("cash WFA child owner and records required")
        first = records[0]["request"]
        scope = first["workflow"].get("run_scope")
        timing = os.environ.get("LO2CIN4BT_WFA_TASK_TIMING") == "1"
        phase_started = time.perf_counter() if timing else 0.0
        def mark_phase(phase):
            nonlocal phase_started
            if timing:
                now = time.perf_counter()
                self.logger.info("WFA_TASK_TIMING phase=%s scope=%s candidates=%s seconds=%.6f", phase, scope, len(records), now - phase_started)
                phase_started = now
        if owner != self._wfa_oos_artifact_owner(parent_run_id, first):
            raise ValueError("cash WFA child ownership differs")
        child_id = owner["run_id"]
        snapshot_root = Path(io_path(self.registry.build_run_paths(child_id)["snapshot_dir"])).resolve()
        root = Path(io_path(owner["managed_root"])).resolve()
        if not root.is_relative_to(snapshot_root):
            raise ValueError("cash WFA managed owner escaped snapshot")
        if not isinstance(source_ref, dict) or source_ref.get("parent_run_id") != parent_run_id or source_ref.get("schema_version") != "wfa_parent_source.v1":
            raise ValueError("cash WFA parent source reference missing")
        from dataloader.market_data_bundle import MarketDataBundleV3
        parent_root = Path(io_path(self.registry.resolve_run_paths(parent_run_id)["snapshot_dir"])).resolve()
        relative = Path(str(source_ref.get("manifest_relative_path") or ""))
        if relative.is_absolute() or ".." in relative.parts:
            raise ValueError("cash WFA parent source path invalid")
        manifest_path = parent_root / relative
        if manifest_path.is_symlink():
            raise ValueError("cash WFA parent source symlink")
        manifest_path = manifest_path.resolve(strict=True)
        manifest_path.relative_to(parent_root)
        source_bundle = MarketDataBundleV3.open(manifest_path)
        if source_bundle.bundle_id != source_ref.get("bundle_id") or source_bundle.content_hash != source_ref.get("content_hash"):
            raise ValueError("cash WFA parent source identity differs")
        children, rows = [], []
        window = first["workflow"].get("window")
        for record in records:
            request = record["request"]
            validate_engine_request(request)
            source_bundle.validate_against_engine_request(request)
            if request["workflow"].get("run_scope") != scope or request["workflow"].get("window") != window:
                raise ValueError("cash WFA child window differs")
            ledger = record["cash_ledger_result"]
            valuation = record["cash_valuation_result"]
            if isinstance(ledger, dict):
                ledger = CashLedgerOnlyResult(**ledger)
            if isinstance(valuation, dict):
                valuation = CashValuationResult(**valuation)
            performance, report = record["cash_performance"], record["cash_native_validation"]
            cid = request["strategy"]["strategy_id"]
            if (ledger.strategy_id != cid or valuation.strategy_id != cid
                    or ledger.request_id != request["request_id"] or valuation.request_id != request["request_id"]
                    or ledger.request_hash != request["request_hash"] or valuation.request_hash != request["request_hash"]
                    or ledger.source_bundle_id != source_bundle.bundle_id or ledger.source_content_hash != source_bundle.content_hash
                    or ledger.source_bundle_id != valuation.source_bundle_id or ledger.source_content_hash != valuation.source_content_hash
                    or performance.get("candidate_id") != cid or performance.get("request_hash") != request["request_hash"]
                    or performance.get("source_bundle_id") != ledger.source_bundle_id or performance.get("source_content_hash") != ledger.source_content_hash
                    or report.get("status") != "valid" or report.get("errors") or performance.get("result_hash") != report.get("result_hash")):
                raise ValueError("cash WFA child native identity differs")
            paths = list(record.get("exported_files") or []) + list(record.get("metrics_artifacts") or [])
            if any(not Path(io_path(path)).resolve().is_relative_to(snapshot_root) for path in paths):
                raise ValueError("cash WFA child artifact escaped owner snapshot")
            child = {"Backtest_id":cid, "native_request":copy.deepcopy(request), "cash_ledger_result":ledger, "cash_valuation_result":valuation,
                     "cash_performance":performance, "cash_native_validation":report,
                     "exported_files":list(record.get("exported_files") or []), "metrics_artifacts":list(record.get("metrics_artifacts") or [])}
            child["cash_ledger_validation"] = self._validate_cash_ledger_result(run_id=child_id, result=ledger, native_validation=report)
            child["cash_valuation_validation"] = self._validate_cash_valuation_result(
                run_id=child_id, result=valuation, ledger_result=ledger, engine_request=request,
                cash_runtime_reason=record.get("cash_runtime_reason"), runner_bundle_id=ledger.source_bundle_id,
                runner_bundle_hash=record.get("market_data_bundle_hash"), source_bundle_id=source_bundle.bundle_id,
                source_content_hash=source_bundle.content_hash)
            children.append(child)
            rows.append({**performance["metrics"], "strategy_id":cid, "backtest_id":cid, "result_type":"cash_spot",
                         "semantic_combo":request["workflow"].get("resolved_parameters") or {}})
        mark_phase("child_validation")
        strategy = strategy_run_from_engine_request(first)
        self.registry.write_snapshot_file(child_id, "strategy_run.json", strategy)
        self.registry.write_snapshot_file(child_id, "run_config.json", strategy)
        self.registry.write_snapshot_file(child_id, "wfa_source_context.json", source_context or {})
        self.registry.write_snapshot_file(child_id, "wfa_parent_source.json", source_ref)
        self.registry.write_snapshot_file(child_id, "result_validation_report.json", {"status":"valid", "reports":[x["cash_native_validation"] for x in children]})
        replay = records[0].get("replay_inputs")
        if (not isinstance(replay, dict) or not replay.get("request_collection_path") or not replay.get("native_sha256")
                or replay.get("source_bundle_id") != source_bundle.bundle_id or replay.get("source_content_hash") != source_bundle.content_hash
                or any(record.get("replay_inputs") != replay for record in records)):
            raise ValueError("cash WFA replay inputs missing or inconsistent")
        if not Path(io_path(replay["request_collection_path"])).resolve().is_relative_to(snapshot_root):
            raise ValueError("cash WFA replay request collection escaped owner snapshot")
        guard = first["workflow"].get("combo_guard") or {}
        domain_count = guard.get("domain_count")
        fixed_base = self._dict_or_empty(source_context).get("normalized_strategy_run")
        fixed_workflow = first["workflow"]
        if (fixed_workflow.get("workflow_id") == "rolling_validation"
                and fixed_workflow.get("parameter_domains") == {}
                and fixed_workflow.get("resolved_parameters") == {}
                and len(children) == 1
                and isinstance(fixed_base, dict)
                and self._dict_or_empty(fixed_base.get("platform")).get("workflow_id") == "single_backtest"
                and fixed_base.get("parameter_domains") == {}
                and "allocation_search" not in self._dict_or_empty(source_context)
                and all(type(guard.get(k)) is int and guard[k] == 0
                        for k in ("domain_count", "selected_count", "estimated_total_combos"))):
            domain_count = 1  # One executed fixed policy; the canonical zero-domain guard is unchanged.
        if isinstance(domain_count, bool) or not isinstance(domain_count, int) or domain_count < len(children):
            raise ValueError("cash WFA domain count invalid")
        counts = {"domain_count":domain_count, "selected_count":len(children), "executed_count":len(children)}
        payload = {"result_type":"cash_spot_matrix" if len(children)>1 else "cash_spot", "cash_matrix_results":children,
                   "execution_counts":counts, "replay_inputs":replay,
                   "Backtest_id":children[0]["Backtest_id"],
                   "portfolio_matrix_summary":{"schema_version":"portfolio_matrix_summary.v1", "rows":rows, **counts}}
        self.registry.write_snapshot_file(child_id, "cash_matrix_validation.json", {
            "schema_version": "cash_matrix_validation.v1", "status": "valid", "run_id": child_id,
            "candidates": {child["Backtest_id"]: {
                "ledger": child["cash_ledger_validation"],
                "valuation": child["cash_valuation_validation"],
                "native": child["cash_native_validation"],
            } for child in children},
            "source_bundle_id": source_bundle.bundle_id,
            "source_content_hash": source_bundle.content_hash,
            "execution_counts": counts,
        })
        self._write_backtest_result_index(child_id, payload)
        self._write_portfolio_matrix_summary(child_id, payload)
        mark_phase("child_index")
        # The collector uses extended spelling for I/O internally and returns
        # the caller's canonical spelling, so package paths deduplicate with
        # the native references before the package owner validates them.
        artifacts = self._collect_directory_artifacts(self.registry.build_run_paths(child_id)["snapshot_dir"])
        manifest = self._build_artifact_manifest(child_id, artifacts)
        mark_phase("child_artifacts")
        chart_artifacts = self._write_backtest_chart_payloads(child_id, artifacts)
        mark_phase("child_chart")
        detail_artifacts = self._completion_backtest_detail_artifacts(
            child_id, artifacts, payload, strategy, None
        )
        mark_phase("child_detail")
        manifest["artifacts"].extend([*chart_artifacts, *detail_artifacts])
        package = self._publish_result_package(
            run_id=child_id, workflow=first["workflow"]["workflow_id"], artifacts=artifacts,
            backtest_results=payload, artifact_manifest=manifest, stage_only=True,
        )
        mark_phase("child_package_stage")
        return _StagedWfaChild(package, {
            "run_id": child_id, "module": "backtester", "parent_run_id": parent_run_id,
            "result_type": "cash_spot",
        })

    def _stage_wfa_native_children(self, parent_run_id, results):
        from runtime_contracts.windows_path_io import read_text as read_native_text
        from backtester.PerpetualResult_backtester import matrix_row
        from runtime_contracts.windows_path_io import read_text

        source_context = results.get("metadata", {}).get("source_context") or {}
        metadata = results.get("metadata", {})
        staged = []
        benchmarks = []
        has_cash = bool(metadata.get("cash_train_batches")) or any(
            getattr(item.get("oos_result"), "account_model", None) == "cash_spot"
            for item in results.get("window_backtests", []) if isinstance(item, dict))
        has_perpetual = bool(source_context) and any(
            getattr(item.get("oos_result"), "account_model", None) == "usdt_perpetual"
            for item in results.get("window_backtests", []) if isinstance(item, dict))
        source_ref = None
        if has_cash or has_perpetual:
            from dataloader.market_data_bundle import MarketDataBundleV3
            parent_root = Path(io_path(self.registry.resolve_run_paths(parent_run_id)["snapshot_dir"])).resolve(strict=True)
            manifest_path = Path(io_path(str(metadata.get("market_data_bundle_manifest") or "")))
            if manifest_path.is_symlink():
                raise ValueError("cash WFA source manifest is a symlink")
            manifest_path = manifest_path.resolve(strict=True)
            relative = manifest_path.relative_to(parent_root)
            bundle = MarketDataBundleV3.open(manifest_path)
            if bundle.bundle_id != metadata.get("market_data_bundle_id") or bundle.content_hash != metadata.get("market_data_bundle_hash"):
                raise ValueError("cash WFA parent source identity differs")
            source_ref = {"schema_version":"wfa_parent_source.v1", "parent_run_id":parent_run_id,
                          "manifest_relative_path":relative.as_posix(), "bundle_id":bundle.bundle_id, "content_hash":bundle.content_hash}
        for batch in results.get("metadata", {}).get("cash_train_batches", []):
            staged.append(self._publish_cash_wfa_child(
                parent_run_id, batch.get("owner"), batch.get("children") or [], source_context, source_ref,
            ))
        cash_oos_published = {}
        for item in results.get("window_backtests", []):
            result = item.get("oos_result") if isinstance(item, dict) else None
            if getattr(result, "account_model", None) == "cash_spot":
                owner = getattr(result, "app_artifact_owner", None)
                owner_id = owner.get("run_id") if isinstance(owner, dict) else None
                request_hash = result.native_request.get("request_hash")
                if owner_id in cash_oos_published:
                    if cash_oos_published[owner_id] != request_hash:
                        raise ValueError("cash WFA duplicate child identity differs")
                    continue
                cash_oos_published[owner_id] = request_hash
                child = result.cash_child
                staged.append(self._publish_cash_wfa_child(parent_run_id, owner, [{
                    "request":result.native_request, "cash_ledger_result":child["cash_ledger_result"],
                    "cash_valuation_result":child["cash_valuation_result"], "cash_performance":child["cash_performance"],
                    "cash_native_validation":child["cash_native_validation"], "exported_files":child.get("exported_files", []),
                    "metrics_artifacts":child.get("metrics_artifacts", []), "replay_inputs":child.get("replay_inputs"),
                    "cash_runtime_reason":child.get("_cash_runtime_reason"), "market_data_bundle_hash":child.get("_market_data_bundle_hash")}], source_context, source_ref))
                declaration = source_context.get("tradable_benchmark")
                if declaration is not None:
                    benchmarks.append(partial(
                        self._produce_wfa_child_benchmark, owner_id, result.strategy_id, declaration, child,
                    ))
        for batch in results.get("metadata", {}).get("native_train_batches", []):
            owner = batch["owner"]
            child_id = owner["run_id"]
            canonical = json.loads(read_text(batch["canonical_path"], encoding="utf-8"))
            replay = json.loads(
                read_text(batch["replay_inputs_path"], encoding="utf-8")
            )
            requests = json.loads(
                read_text(replay["request_collection_path"], encoding="utf-8")
            )
            native = [
                json.loads(read_text(path, encoding="utf-8"))
                for path in canonical["artifact_paths"]
                if Path(path).name == "perpetual_backtest_result.v1.json"
            ]
            reports = [
                item["run_validation"]["result_validation"]
                for item in canonical["candidates"]
            ]
            if len(native) != len(requests) or any(
                request["workflow"]["run_scope"] != "validation_train_window"
                for request in requests
            ):
                raise ValueError("WFA native train publication coverage differs")
            strategy = strategy_run_from_engine_request(requests[0])
            strategy["metadata"].update(
                parent_run_id=parent_run_id, source_workflow="walk_forward_analysis"
            )
            self.registry.write_snapshot_file(child_id, "strategy_run.json", strategy)
            metadata = batch["shared_artifact_metadata"]
            payload = {
                "result_type": "usdt_perpetual",
                "perpetual_backtest_results": native,
                "perpetual_result_validations": reports,
                "perpetual_batch_run_id": canonical["run_id"],
                "shared_artifact_metadata": metadata,
                "replay_inputs": replay,
                "results": [
                    {
                        "Backtest_id": item["candidate_id"],
                        "strategy_id": item["candidate_id"],
                        "result_type": "usdt_perpetual",
                        "params": {},
                    }
                    for item in native
                ],
                "portfolio_matrix_summary": {
                    "schema_version": "portfolio_matrix_summary.v1",
                    "shared_artifact_metadata": metadata,
                    "rows": [
                        matrix_row(item, report, strategy)
                        for item, report in zip(native, reports, strict=True)
                    ],
                },
            }
            self._write_backtest_result_index(child_id, payload)
            self._write_portfolio_matrix_summary(child_id, payload)
            artifacts = self._collect_directory_artifacts(Path(owner["managed_root"]))
            manifest = self._build_artifact_manifest(child_id, artifacts)
            package = self._publish_result_package(
                run_id=child_id,
                workflow="walk_forward_analysis",
                artifacts=artifacts,
                backtest_results=payload,
                artifact_manifest=manifest,
                stage_only=True,
            )
            staged.append(_StagedWfaChild(package, {
                "run_id": child_id,
                "module": "backtester",
                "parent_run_id": parent_run_id,
                "result_type": "usdt_perpetual",
                **self._replay_registry_metadata(replay),
            }))
        perpetual_oos_published = {}
        for item in results.get("window_backtests", []):
            result = item.get("oos_result")
            if getattr(result, "account_model", None) != "usdt_perpetual":
                continue
            owner = result.app_artifact_owner
            request = result.native_request
            if owner != self._wfa_oos_artifact_owner(parent_run_id, request):
                raise ValueError(
                    "WFA selected child ownership differs from actual request"
                )
            child_id = owner["run_id"]
            if child_id in perpetual_oos_published:
                if perpetual_oos_published[child_id] != request["request_hash"]:
                    raise ValueError("perpetual WFA duplicate child identity differs")
            else:
                perpetual_oos_published[child_id] = request["request_hash"]
                child_strategy = strategy_run_from_engine_request(request)
                child_strategy["metadata"].update(
                    {
                        "source_workflow": request["workflow"]["workflow_id"],
                        "parent_run_id": parent_run_id,
                        "wfa_window_id": item["window_id"],
                        "engine_request_hash": request["request_hash"],
                        "resolved_params": dict(
                            request["workflow"].get("resolved_parameters") or {}
                        ),
                        "source_window": dict(request["workflow"].get("window") or {}),
                    }
                )
                self.registry.write_snapshot_file(
                    child_id, "strategy_run.json", child_strategy
                )
                if source_ref is not None:
                    if not isinstance(source_context.get("normalized_strategy_run"), dict):
                        raise ValueError("WFA perpetual source context missing")
                    self.registry.write_snapshot_file(child_id, "run_config.json", source_context["normalized_strategy_run"])
                    self.registry.write_snapshot_file(child_id, "wfa_source_context.json", source_context)
                    self.registry.write_snapshot_file(child_id, "wfa_parent_source.json", source_ref)
                native = result.native_result
                report = result.validation_report["result_validation"]
                metadata = result.shared_artifact_metadata
                index_path = Path(metadata["index_path"])
                canonical_path = index_path.parent / "canonical_result_bundle.json"
                canonical = json.loads(read_native_text(canonical_path, encoding="utf-8"))
                batch_id = canonical["run_id"]
                replay = json.loads(read_native_text(index_path.parent / "replay_inputs.json", encoding="utf-8"))
                payload = {
                    "replay_inputs": replay,
                    "result_type": "usdt_perpetual",
                    "perpetual_backtest_results": [native],
                    "perpetual_result_validations": [report],
                    "perpetual_batch_run_id": batch_id,
                    "results": [
                        {
                            "Backtest_id": native["candidate_id"],
                            "strategy_id": native["candidate_id"],
                            "result_type": "usdt_perpetual",
                            "params": {},
                        }
                    ],
                    "shared_artifact_metadata": metadata,
                    "portfolio_matrix_summary": {
                        "schema_version": "portfolio_matrix_summary.v1",
                        "shared_artifact_metadata": metadata,
                        "rows": [matrix_row(native, report, result.config)],
                    },
                    "exported_files": [str(index_path), str(canonical_path)],
                }
                self.registry.write_snapshot_file(
                    child_id,
                    "wfa_native_execution.json",
                    {
                        "parent_run_id": parent_run_id,
                        "window_id": item["window_id"],
                        "request": request,
                        "native_result": native,
                        "validation_report": report,
                        "shared_artifact_metadata": metadata,
                    },
                )
                self._write_backtest_result_index(child_id, payload)
                self._write_portfolio_matrix_summary(child_id, payload)
                artifacts = self._collect_directory_artifacts(self.registry.build_run_paths(child_id)["snapshot_dir"])
                manifest = self._build_artifact_manifest(child_id, artifacts)
                package = self._publish_result_package(
                    run_id=child_id,
                    workflow="backtester",
                    artifacts=artifacts,
                    backtest_results=payload,
                    artifact_manifest=manifest,
                    stage_only=True,
                )
                staged.append(_StagedWfaChild(package, {
                    "run_id": child_id,
                    "module": "backtester",
                    "parent_run_id": parent_run_id,
                    "result_type": "usdt_perpetual",
                }))
                if source_ref is not None and source_context.get("tradable_benchmark") is not None:
                    benchmarks.append(partial(
                        self._produce_wfa_child_benchmark, child_id, native["candidate_id"],
                        source_context["tradable_benchmark"], result,
                    ))
        return staged, benchmarks

    def _publish_wfa_native_children(self, parent_run_id, results):
        """Replay missing child packages for an already committed parent."""
        self.registry.result_packages.load_committed(parent_run_id)
        self._commit_wfa_native_children(*self._stage_wfa_native_children(parent_run_id, results))

    def _commit_wfa_native_children(self, staged, benchmarks):
        for child in staged:
            self.registry.result_packages.commit_prepared(
                run_id=child.registry_entry["run_id"], prepared=child.package,
            )
            self.registry.write_registry_entry({
                **child.registry_entry, "status": "completed", "completed_at": self._now_iso(),
            })
        for produce_benchmark in benchmarks:
            produce_benchmark()

    def _produce_wfa_child_benchmark(self, run_id, candidate_id, declaration, target):
        from backtester.SavedBenchmark_backtester import prepare_saved_benchmark, produce_prepared

        timing = os.environ.get("LO2CIN4BT_WFA_TASK_TIMING") == "1"
        start = time.perf_counter()
        plan = prepare_saved_benchmark(
            self.registry, run_id, candidate_id, declaration,
            acquire_source=self._acquire_benchmark_execution_source,
        )
        prepared_at = time.perf_counter()
        relation = produce_prepared(self.registry, plan)
        if isinstance(target, dict):
            target["benchmark_relation"] = relation
        else:
            target.benchmark_relation = relation
        if timing:
            self.logger.info("WFA_TASK_TIMING phase=benchmark_prepare scope=validation_test_window candidates=1 seconds=%.6f", prepared_at - start)
            self.logger.info("WFA_TASK_TIMING phase=benchmark_produce scope=validation_test_window candidates=1 seconds=%.6f", time.perf_counter() - prepared_at)

    @staticmethod
    def _link_wfa_perpetual_windows(results):
        rows = results.get("selected_optimum")
        for item in results.get("window_backtests", []):
            result = item.get("oos_result")
            if getattr(result, "account_model", None) != "usdt_perpetual":
                continue
            child_id = result.app_artifact_owner["run_id"]
            mask = (rows["window_id"] == item["window_id"]) & (
                rows["objective"] == item["objective"]
            )
            rows.loc[mask, "linked_backtest_run_id"] = child_id
            rows.loc[mask, "linked_backtest_id"] = result.native_result["candidate_id"]

    def _verify_frozen_wfa_publication(self, run_id, config_data, expected_lineage):
        """Verify the saved publication input without rebuilding or overwriting it."""
        try:
            self._verify_wfa_snapshot(run_id, config_data)
            paths = self.registry.resolve_run_paths(run_id)
            saved = self._load_json_config(paths["data_lineage_manifest"])
            expected_config = self._lineage_config_refs(
                run_id=run_id, raw_config=config_data.frozen.wrapper.normalized(),
                dataloader_config=config_data.dataloader_config,
            )
            snapshot_ref = self._lineage_artifact_ref("run_snapshot", paths["snapshot_dir"] / "run_snapshot.json")
            if (saved != expected_lineage or saved.get("config") != expected_config
                    or snapshot_ref not in saved.get("linked_artifacts", [])):
                raise ValueError("data_lineage_manifest.json: contents or configuration references differ")
        except (OSError, ValueError, KeyError, TypeError) as exc:
            message = str(exc).removeprefix("wfa_frozen_config_mismatch: ")
            raise WfaFrozenConfigMismatch(f"wfa_frozen_config_mismatch: {message}") from exc

    @serialized_projection("metrics")
    @serialized_projection("projection")
    def _prepare_wfa_artifact_manifest(self, run_id, artifacts):
        artifact_manifest = self._build_artifact_manifest(run_id, artifacts)
        chart_artifacts = self._write_wfa_chart_payloads(
            run_id, [Path(io_path(path)) for path in artifacts]
        )
        if chart_artifacts:
            artifact_manifest["artifacts"].extend(chart_artifacts)
        self.registry.write_artifact_manifest(run_id, artifact_manifest)
        return artifact_manifest

    def _publish_wfa_projection(
        self, run_id, artifacts, results, data_lineage_manifest, *, config_data,
    ):
        if not self._is_unified_wfa_payload(results):
            return self._publish_wfa_parent_only(
                run_id, artifacts, results, data_lineage_manifest, config_data=config_data,
            )

        # Stage both levels before the gate. Each child owns independent locks.
        manifest, parent = self._stage_wfa_parent(
            run_id, artifacts, results, data_lineage_manifest, config_data=config_data,
        )
        children, benchmarks = self._stage_wfa_native_children(run_id, results)
        self._wfa_final_frozen_gate(run_id, config_data, data_lineage_manifest)
        self._commit_wfa_native_children(children, benchmarks)
        self.registry.result_packages.commit_prepared(run_id=run_id, prepared=parent)
        return manifest, data_lineage_manifest

    @serialized_projection("metrics")
    @serialized_projection("projection")
    def _stage_wfa_parent(self, run_id, artifacts, results, data_lineage_manifest, *, config_data):
        manifest = self._prepare_wfa_artifact_manifest(run_id, artifacts)
        self._verify_frozen_wfa_publication(run_id, config_data, data_lineage_manifest)
        package = self._publish_result_package(
            run_id=run_id,
            workflow="wfa",
            artifacts=artifacts,
            backtest_results=results if isinstance(results, dict) else {},
            artifact_manifest=manifest,
            stage_only=True,
        )
        return manifest, package

    @serialized_projection("metrics")
    @serialized_projection("projection")
    def _wfa_final_frozen_gate(self, run_id, config_data, data_lineage_manifest):
        self._verify_frozen_wfa_publication(run_id, config_data, data_lineage_manifest)

    @serialized_projection("metrics")
    @serialized_projection("projection")
    def _publish_wfa_parent_only(
        self, run_id, artifacts, results, data_lineage_manifest, *, config_data,
    ):
        """Keep the parent-only chart and package in the same generation."""
        manifest, parent = self._stage_wfa_parent(
            run_id, artifacts, results, data_lineage_manifest, config_data=config_data,
        )
        self._wfa_final_frozen_gate(run_id, config_data, data_lineage_manifest)
        self.registry.result_packages.commit_prepared(run_id=run_id, prepared=parent)
        return manifest, data_lineage_manifest

    @staticmethod
    def _wfa_results_have_successful_windows(results: Any) -> bool:
        if not isinstance(results, dict):
            return False
        selected = results.get("selected_optimum")
        if isinstance(selected, pd.DataFrame):
            if not selected.empty:
                return True
            metadata = results.get("metadata") or {}
            outcomes = metadata.get("selection_outcomes") or []
            diagnostics = results.get("candidate_diagnostics")
            return bool(outcomes) and isinstance(diagnostics, pd.DataFrame) and not diagnostics.empty and all(
                isinstance(item, dict) and item.get("status") == "not_selected"
                and item.get("reason") in ("no_eligible_candidates", "no_rankable_candidates") for item in outcomes)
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
                if getattr(result, "account_model", None) == "cash_spot":
                    owner = getattr(result, "app_artifact_owner", None)
                    if not isinstance(owner, dict) or not owner.get("run_id"):
                        raise ValueError("cash WFA window owner is required")
                    window_backtest_refs[(int(item["window_id"]), str(item["objective"]))] = {
                        "run_id": owner["run_id"], "backtest_id": validate_canonical_candidate_id(result.strategy_id)}
                    continue
                if getattr(result, "account_model", None) == "usdt_perpetual":
                    window_backtest_refs[
                        (int(item["window_id"]), str(item["objective"]))
                    ] = {
                        "run_id": result.app_artifact_owner["run_id"],
                        "backtest_id": result.native_result["candidate_id"],
                    }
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
        if isinstance(selected_frame, pd.DataFrame) and selected_frame.empty:
            optimizer = wfa_config.get("optimizer") or {}
            objective = str(optimizer.get("primary_objective") or "").strip()
            if not objective:
                raise ValueError("diagnostic-only WFA requires primary objective")
            if "wfa_row_type" not in selected_frame:
                selected_frame["wfa_row_type"] = pd.Series(dtype="str")
            selected_frame.to_parquet(output_dir / f"wfa_unified_selected_optimum_{objective}.parquet", index=False)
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
        publish_progress(
            emit,
            build_progress_event(
                major_stage="metricstracker",
                substep="metrics_start",
                substep_current=1,
                substep_total=2,
                status="running",
                message="Starting metrics calculation",
                unit="result",
                current=0,
                total=1,
            ),
        )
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
            expected_count = len(
                backtest_results.get("cash_matrix_results") or [backtest_results]
            )
            if processed_count != expected_count or failed_count != 0:
                task_errors = [
                    str(task.get("error") or "").strip()
                    for task in summary.get("tasks", [])
                    if isinstance(task, dict)
                    and str(task.get("status") or "") == "failed"
                    and str(task.get("error") or "").strip()
                ]
                if task_errors:
                    raise RuntimeError(
                        "metricstracker canonical export failed: " + task_errors[0]
                    )
                raise RuntimeError(
                    "metricstracker requires one successful native export per cash candidate; "
                    f"metrics export; success={processed_count}, failed={failed_count}"
                )
            message = f"Metrics export completed: {expected_count} canonical parquet processed"
            self._mark_stage(
                stage_status,
                "metricstracker",
                "completed",
                message,
            )
            emit("metricstracker", message)
            publish_progress(
                emit,
                build_progress_event(
                    major_stage="metricstracker",
                    substep="metrics_complete",
                    substep_current=2,
                    substep_total=2,
                    status="completed",
                    message=message,
                    unit="result",
                    current=1,
                    total=1,
                    last_successful_substep="metrics_start",
                ),
            )
            return summary
        except Exception as exc:
            self._mark_stage(stage_status, "metricstracker", "failed", str(exc))
            emit("metricstracker", f"Metrics export failed: {exc}")
            publish_progress(
                emit,
                build_progress_event(
                    major_stage="metricstracker",
                    substep="metrics_complete",
                    substep_current=2,
                    substep_total=2,
                    status="failed",
                    message=f"Metrics export failed: {exc}",
                    failure_substep="metrics_complete",
                    last_successful_substep="metrics_start",
                ),
            )
            raise

    def _cash_ledger_metrics_unavailable(
        self,
        *,
        stage_status: Dict[str, Any],
        backtest_results: Dict[str, Any],
        emit: Callable[[str, str], None],
    ) -> Optional[Dict[str, Any]]:
        if not isinstance(
            backtest_results.get("cash_ledger_result"), CashLedgerOnlyResult
        ):
            return None
        if isinstance(backtest_results.get("cash_performance"), dict):
            self._required_result_validation(
                backtest_results.get("cash_native_validation")
            )
            return None
        summary = {
            "executed": False,
            "status": "unavailable",
            "reason": "cash_ledger_only_no_performance",
            "performance_claims": False,
        }
        backtest_results["metrics_status"] = {
            "status": "unavailable",
            "reason": "cash_ledger_only_no_performance",
        }
        self._mark_stage(
            stage_status,
            "metricstracker",
            "skipped",
            "Cash ledger-only result has no performance metrics",
        )
        emit("metricstracker", "Metrics unavailable for cash ledger-only result")
        return summary

    @staticmethod
    def _benchmark_symbol(raw_config: Dict[str, Any]) -> str:
        data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        benchmark = data.get("benchmark") or raw_config.get("benchmark") or {}
        if isinstance(benchmark, dict):
            return str(benchmark.get("symbol") or "").strip()
        return str(benchmark or "").strip()

    @staticmethod
    def _benchmark_provider(raw_config: Dict[str, Any]) -> str:
        data = _RunOrchestrationMixin._dict_or_empty(raw_config.get("data"))
        benchmark = data.get("benchmark") or raw_config.get("benchmark") or {}
        if isinstance(benchmark, dict):
            return str(
                benchmark.get("provider")
                or benchmark.get("provider_id")
                or data.get("provider")
                or data.get("source")
                or ""
            ).strip()
        return str(data.get("provider") or data.get("source") or "").strip()

    def _run_result_validation_stage(
        self,
        *,
        run_id: str,
        stage_status: Dict[str, Any],
        backtest_results: Dict[str, Any],
        emit: Callable[[str, str], None],
        engine_request: Optional[Dict[str, Any]] = None,
        source_bundle_id: Optional[str] = None,
        source_content_hash: Optional[str] = None,
    ) -> Dict[str, Any]:
        emit("valid", "Validating canonical Rust result contracts")
        publish_progress(
            emit,
            build_progress_event(
                major_stage="valid",
                substep="result_validation_start",
                substep_current=1,
                substep_total=3,
                status="running",
                message="Starting result validation",
                unit="result",
                current=0,
                total=1,
            ),
        )
        self._mark_stage(
            stage_status,
            "valid",
            "running",
            "Checking every backtest result",
        )
        cash_children = backtest_results.get("cash_matrix_results")
        if isinstance(cash_children, list):
            requests = backtest_results.get("cash_engine_requests") or []
            if len(cash_children) != len(requests) or not cash_children:
                raise ValueError("cash matrix validation candidate set differs")
            validations = {}
            reports = []
            for child, request in zip(cash_children, requests, strict=True):
                ledger = child["cash_ledger_result"]
                valuation = child["cash_valuation_result"]
                ledger_validation = self._validate_cash_ledger_result(
                    run_id=run_id, result=ledger
                )
                valuation_validation = self._validate_cash_valuation_result(
                    run_id=run_id,
                    result=valuation,
                    ledger_result=ledger,
                    engine_request=request,
                    cash_runtime_reason=child.get("_cash_runtime_reason"),
                    runner_bundle_id=child.get("market_data_bundle_id"),
                    runner_bundle_hash=child.get("_market_data_bundle_hash"),
                    source_bundle_id=source_bundle_id,
                    source_content_hash=source_content_hash,
                )
                performance = child["cash_performance"]
                report = self._required_result_validation(
                    child["cash_native_validation"]
                )
                if (
                    performance["request_hash"] != request["request_hash"]
                    or performance["candidate_id"] != ledger.strategy_id
                    or performance["source_content_hash"] != source_content_hash
                    or performance["result_hash"] != report["result_hash"]
                    or performance["nav_source_sha256"]
                    != valuation.artifacts["valuation_series"]["sha256"]
                ):
                    raise ValueError(
                        "cash matrix native/result/source identity differs"
                    )
                if ledger.strategy_id in validations:
                    raise ValueError("cash matrix duplicate candidate")
                child["cash_valuation_validation"] = valuation_validation
                validations[ledger.strategy_id] = {
                    "ledger": ledger_validation,
                    "valuation": valuation_validation,
                    "native": report,
                }
                reports.append(report)
            payload = {
                "schema_version": "cash_matrix_validation.v1",
                "status": "valid",
                "run_id": run_id,
                "candidates": validations,
                "source_bundle_id": source_bundle_id,
                "source_content_hash": source_content_hash,
                "execution_counts": backtest_results["execution_counts"],
            }
            self.registry.write_snapshot_file(
                run_id, "cash_matrix_validation.json", payload
            )
            self.registry.write_snapshot_file(
                run_id,
                "result_validation_report.json",
                {
                    "schema_version": "result_validation_batch.v1",
                    "status": "valid",
                    "validated_results": len(reports),
                    "result_hashes": [report["result_hash"] for report in reports],
                    "reports": reports,
                },
            )
            self._write_cash_canonical_bundle(run_id, backtest_results)
            self._mark_stage(
                stage_status,
                "valid",
                "completed",
                "Validated every Rust cash matrix candidate",
            )
            emit("valid", f"Validated {len(reports)} independent Rust cash accounts")
            return payload
        cash_ledger_result = backtest_results.get("cash_ledger_result")
        if isinstance(cash_ledger_result, CashLedgerOnlyResult):
            try:
                payload = self._validate_cash_ledger_result(
                    run_id=run_id,
                    result=cash_ledger_result,
                )
                self.registry.write_snapshot_file(
                    run_id, "cash_ledger_validation.json", payload
                )
                valuation_result = backtest_results.get("cash_valuation_result")
                if isinstance(valuation_result, CashValuationResult):
                    valuation_validation = self._validate_cash_valuation_result(
                        run_id=run_id,
                        result=valuation_result,
                        ledger_result=cash_ledger_result,
                        engine_request=engine_request,
                        cash_runtime_reason=backtest_results.get(
                            "_cash_runtime_reason"
                        ),
                        runner_bundle_id=backtest_results.get("market_data_bundle_id"),
                        runner_bundle_hash=backtest_results.get(
                            "_market_data_bundle_hash"
                        ),
                        source_bundle_id=source_bundle_id,
                        source_content_hash=source_content_hash,
                    )
                    self.registry.write_snapshot_file(
                        run_id,
                        "cash_valuation_validation.json",
                        valuation_validation,
                    )
                    backtest_results["cash_valuation_validation"] = valuation_validation
                performance = backtest_results.get("cash_performance")
                if isinstance(performance, dict):
                    report = self._required_result_validation(
                        backtest_results.get("cash_native_validation")
                    )
                    if (
                        performance.get("request_hash")
                        != cash_ledger_result.request_hash
                        or performance.get("source_content_hash")
                        != cash_ledger_result.source_content_hash
                        or performance.get("candidate_id")
                        != cash_ledger_result.strategy_id
                        or performance.get("result_hash") != report["result_hash"]
                        or performance.get("nav_source_sha256")
                        != valuation_result.artifacts["valuation_series"]["sha256"]
                    ):
                        raise ValueError("cash performance/native NAV identity differs")
                    self.registry.write_snapshot_file(
                        run_id,
                        "result_validation_report.json",
                        {
                            "schema_version": "result_validation_batch.v1",
                            "status": "valid",
                            "validated_results": 1,
                            "result_hashes": [report["result_hash"]],
                            "reports": [report],
                        },
                    )
                    self._write_cash_canonical_bundle(run_id, backtest_results)

            except Exception as exc:
                self._mark_stage(stage_status, "valid", "failed", str(exc))
                raise
            self._mark_stage(
                stage_status,
                "valid",
                "completed",
                "Validated Rust cash ledger artifacts without performance claims",
            )
            emit("valid", "Cash ledger artifact validation completed")
            publish_progress(
                emit,
                build_progress_event(
                    major_stage="valid",
                    substep="result_validation_complete",
                    substep_current=3,
                    substep_total=3,
                    status="completed",
                    message="Cash ledger artifact validation completed",
                    unit="artifact",
                    current=len(payload["artifacts"]),
                    total=len(payload["artifacts"]),
                    last_successful_substep="result_validation_start",
                ),
            )
            return payload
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
        publish_progress(
            emit,
            build_progress_event(
                major_stage="valid",
                substep="shared_artifact_reference_validation",
                substep_current=2,
                substep_total=3,
                status="running",
                message="Validating shared artifact references",
                unit="result",
                current=0,
                total=1,
                last_successful_substep="result_validation_start",
            ),
        )
        canonical_bundle_path = self._ensure_canonical_result_bundle(
            run_id=run_id,
            backtest_results=backtest_results,
            reports=reports,
        )
        if canonical_bundle_path is None:
            canonical_bundle_path = self._resolve_authoritative_canonical_bundle(
                run_id=run_id,
                backtest_results=backtest_results,
                reports=reports,
            )
        canonical_bundle_path = canonical_bundle_path.resolve()
        backtest_results["validated_canonical_bundle_path"] = str(canonical_bundle_path)
        payload["canonical_bundle_path"] = str(canonical_bundle_path)
        message = f"Validated {len(reports)} backtest result(s)"
        self._mark_stage(stage_status, "valid", "completed", message)
        emit("valid", message)
        publish_progress(
            emit,
            build_progress_event(
                major_stage="valid",
                substep="result_validation_complete",
                substep_current=3,
                substep_total=3,
                status="completed",
                message=message,
                unit="result",
                current=len(reports),
                total=len(reports),
                last_successful_substep="shared_artifact_reference_validation",
            ),
        )
        return payload

    def _validate_cash_ledger_result(
        self,
        *,
        run_id: str,
        result: CashLedgerOnlyResult,
        native_validation: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        from utils.filename_utils import artifact_run_id_from_canonical_id

        if (
            result.schema_version
            not in {"cash_ledger_result.v1", "cash_ledger_result.v2"}
            or result.result_type != "cash_ledger_only"
        ):
            raise ValueError("cash_ledger_artifact_invalid: result schema differs")
        if result.performance_claims is not False:
            raise ValueError(
                "cash_ledger_artifact_invalid: performance claims must be disabled"
            )
        artifact_refs: List[Dict[str, Any]] = []
        expected_run_id = artifact_run_id_from_canonical_id(result.strategy_id)
        if result.status == "filled" or (result.status == "no_trade" and (result.schema_version == "cash_ledger_result.v2" or result.artifacts)):
            required = {
                "financial_events": "cash_financial_events.v1",
                "fill_lineage": "cash_fill_lineage.v1",
            }
            if result.status == "no_trade" and result.schema_version == "cash_ledger_result.v1":
                required["execution_projection"] = "cash_execution_projection.v1"
            if "execution_projection" in result.artifacts:
                required["execution_projection"] = "cash_execution_projection.v1"
            for key, schema in required.items():
                artifact = result.artifacts.get(key)
                if (
                    not isinstance(artifact, dict)
                    or artifact.get("schema_version") != schema
                ):
                    raise ValueError(
                        f"cash_ledger_artifact_invalid: {key} schema differs"
                    )
                path = Path(str(artifact.get("path") or "")).resolve()
                if not io_is_file(path):
                    raise ValueError(
                        f"cash_ledger_artifact_invalid: {key} path is unavailable"
                    )
                digest = hashlib.sha256(io_read_bytes(path)).hexdigest()
                if digest != str(artifact.get("sha256") or ""):
                    raise ValueError(
                        f"cash_ledger_artifact_invalid: {key} hash differs"
                    )
                rows = int(pq.ParquetFile(io_path(path)).metadata.num_rows)
                if rows != int(artifact.get("row_count", -1)):
                    raise ValueError(
                        f"cash_ledger_artifact_invalid: {key} row count differs"
                    )
                artifact_refs.append(
                    {
                        "artifact_type": schema,
                        "path": str(path),
                        "sha256": digest,
                        "row_count": rows,
                    }
                )
                if key in {"fill_lineage", "execution_projection"}:
                    manifest_path = Path(
                        str(artifact.get("manifest_path") or "")
                    ).resolve()
                    if not io_is_file(manifest_path):
                        raise ValueError(
                            "cash_ledger_artifact_invalid: lineage manifest is unavailable"
                        )
                    manifest_bytes = io_read_bytes(manifest_path)
                    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
                    if manifest_hash != str(artifact.get("manifest_sha256") or ""):
                        raise ValueError(
                            "cash_ledger_artifact_invalid: lineage manifest hash differs"
                        )
                    manifest = json.loads(manifest_bytes)
                    if key == "execution_projection" and getattr(result, "trade_summary", None) is not None and manifest.get("trade_summary") != result.trade_summary:
                        raise ValueError("cash_ledger_artifact_invalid: trade summary differs from projection manifest")
                    if (
                        manifest.get("schema_version") != schema
                        or manifest.get("run_id") != expected_run_id
                        or manifest.get("candidate_id") != result.strategy_id
                        or manifest.get("input_key") != result.source_content_hash
                        or manifest.get("financial_artifact_sha256")
                        != result.artifacts["financial_events"].get("sha256")
                        or manifest.get("artifact_file_sha256") != digest
                        or int(manifest.get("row_count", -1)) != rows
                    ):
                        raise ValueError(
                            "cash_ledger_artifact_invalid: lineage provenance differs"
                        )
                    artifact_refs.append(
                        {
                            "artifact_type": schema.removesuffix(".v1")
                            + "_manifest.v1",
                            "path": str(manifest_path),
                            "sha256": manifest_hash,
                            "row_count": 1,
                        }
                    )
        elif result.status != "no_trade" or result.artifacts:
            raise ValueError(
                "cash_ledger_artifact_invalid: no-trade result has artifacts or invalid status"
            )
        if result.status == "no_trade" and result.schema_version == "cash_ledger_result.v1" and result.artifacts:
            from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
            UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(
                result=result,
                output_root=self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "managed_artifacts",
                expected_run_id=expected_run_id,
            )
        if (
            result.realized_pnl_atoms is not None
            and result.position_quantity_atoms == "0"
        ):
            cash_delta = int(result.cash_atoms) - int(result.starting_cash_atoms)
            realized = int(result.realized_pnl_atoms)
            settled_dividends = 0
            if cash_delta != realized and isinstance(native_validation, dict) and native_validation.get("status") == "valid" and not native_validation.get("errors"):
                # The native report was already bound to the child request,
                # source and result before this publication check. Read only
                # its hash-verified canonical journal; receivables are not cash.
                events = pq.read_table(io_path(result.artifacts["financial_events"]["path"]),
                    columns=["event_kind", "canonical_payload"], filters=[("event_kind", "=", "corporate_action")])
                seen = set()
                for row in events.to_pylist():
                    event = json.loads(row["canonical_payload"])
                    action = event.get("corporate_action") or {}
                    if event.get("schema") != "cash_financial_event.v1" or event.get("event_kind") != "corporate_action":
                        raise ValueError("cash_ledger_artifact_invalid: corporate action event differs")
                    if action.get("kind") == "dividend_simulated_settlement":
                        action_id, amount = action.get("source_action_id"), action.get("settlement_money_atoms")
                        if not isinstance(action_id, str) or not action_id or action_id in seen or not isinstance(amount, str) or not amount.isdigit():
                            raise ValueError("cash_ledger_artifact_invalid: dividend settlement evidence invalid")
                        seen.add(action_id)
                        settled_dividends += int(amount)
            if result.position_basis_atoms != "0" or cash_delta != realized + settled_dividends:
                raise ValueError(
                    "cash_ledger_artifact_invalid: closed-position realized PnL differs from cash"
                )
        return {
            "schema_version": "cash_ledger_validation.v1",
            "status": "valid",
            "run_id": run_id,
            "candidate_id": result.strategy_id,
            "cash_ledger_status": result.status,
            "realized_pnl_atoms": result.realized_pnl_atoms,
            "source_bundle_id": result.source_bundle_id,
            "source_content_hash": result.source_content_hash,
            "performance_claims": False,
            "metrics_status": {
                "status": "unavailable",
                "reason": "cash_ledger_only_no_performance",
            },
            "artifacts": artifact_refs,
        }

    def _validate_cash_valuation_result(
        self,
        *,
        run_id: str,
        result: CashValuationResult,
        ledger_result: CashLedgerOnlyResult,
        engine_request: Optional[Dict[str, Any]] = None,
        cash_runtime_reason: Any = None,
        runner_bundle_id: Any = None,
        runner_bundle_hash: Any = None,
        source_bundle_id: Optional[str] = None,
        source_content_hash: Optional[str] = None,
    ) -> Dict[str, Any]:
        from utils.filename_utils import artifact_run_id_from_canonical_id

        if (
            result.schema_version != "cash_valuation_result.v1"
            or result.result_type != "cash_valuation"
            or result.strategy_id != ledger_result.strategy_id
            or result.request_id != ledger_result.request_id
            or result.request_hash != ledger_result.request_hash
            or result.source_bundle_id != ledger_result.source_bundle_id
            or result.source_content_hash != ledger_result.source_content_hash
            or result.performance_claims is not False
            or result.terminal_liquidation is not False
            or result.total_return_status != "unavailable"
        ):
            raise ValueError(
                "cash_valuation_artifact_invalid: result identity or claim differs"
            )
        no_trade_flat = ledger_result.status == "no_trade" and ledger_result.schema_version != "cash_ledger_result.v2"
        if no_trade_flat:
            request = engine_request if isinstance(engine_request, dict) else {}
            strategy = self._dict_or_empty(request.get("strategy"))
            decision_plan = self._dict_or_empty(strategy.get("decision_plan"))
            signals = self._dict_or_empty(decision_plan.get("signals"))
            simulation = self._dict_or_empty(request.get("simulation"))
            capability = self._dict_or_empty(simulation.get("cash_quantity_capability"))
            window = self._dict_or_empty(
                self._dict_or_empty(request.get("workflow")).get("window")
            )
            target_weight = signals.get("target_weight")
            position = self._dict_or_empty(signals.get("position_decision"))
            if position.get("kind") == "long_flat":
                target_weight = self._dict_or_empty(
                    decision_plan.get("allocation")
                ).get("long_weight")
            policy_matches = (
                request.get("schema_version") == "engine_request.v2"
                and strategy.get("strategy_id") == ledger_result.strategy_id
                and request.get("request_id") == ledger_result.request_id
                and request.get("request_hash") == ledger_result.request_hash
                and isinstance(target_weight, (int, float))
                and not isinstance(target_weight, bool)
                and target_weight == 1
                and capability.get("schema_version")
                in {
                    "cash_quantity_execution.v3",
                    "cash_quantity_execution.v4",
                    "cash_quantity_execution.v5",
                }
                and cash_runtime_reason == "no_entry_signal"
                and source_bundle_id == ledger_result.source_bundle_id
                and source_bundle_id == result.source_bundle_id
                and source_bundle_id == runner_bundle_id
                and source_content_hash == ledger_result.source_content_hash
                and source_content_hash == result.source_content_hash
                and source_content_hash == runner_bundle_hash
                and window.get("start") == result.window_start
                and window.get("end") == result.window_end
            )
            if not policy_matches:
                raise ValueError(
                    "cash_valuation_artifact_invalid: no-trade policy attestation differs"
                )
        full_no_trade_ledger_validation = None
        if no_trade_flat and ledger_result.artifacts:
            # A native full no-trade result carries a validated journal,
            # empty fill lineage and projection. Legacy no-artifact results
            # retain their existing path; neither bypasses the checks below.
            full_no_trade_ledger_validation = self._validate_cash_ledger_result(run_id=run_id, result=ledger_result)
        if no_trade_flat and (
            ledger_result.cash_atoms != ledger_result.starting_cash_atoms
            or ledger_result.position_quantity_atoms != "0"
            or ledger_result.position_basis_atoms != "0"
            or result.nav_status != "available"
            or not result.series_complete
            or result.terminal_position_open
            or result.final_nav_atoms != ledger_result.starting_cash_atoms
            or int(result.expected_mark_count) <= 0
            or int(result.observed_mark_count) != int(result.expected_mark_count)
            or result.window_start > result.window_end
        ):
            raise ValueError(
                "cash_valuation_artifact_invalid: no-trade flat result is unsupported"
            )
        expected_run_id = artifact_run_id_from_canonical_id(result.strategy_id)
        artifact = result.artifacts.get("valuation_series")
        if (
            not isinstance(artifact, dict)
            or artifact.get("schema_version") != "cash_valuation_series.v1"
        ):
            raise ValueError("cash_valuation_artifact_invalid: series schema differs")
        path = Path(str(artifact.get("path") or "")).resolve()
        manifest_path = Path(str(artifact.get("manifest_path") or "")).resolve()
        if not io_is_file(path) or not io_is_file(manifest_path):
            raise ValueError(
                "cash_valuation_artifact_invalid: series path is unavailable"
            )
        digest = hashlib.sha256(io_read_bytes(path)).hexdigest()
        if digest != str(artifact.get("sha256") or ""):
            raise ValueError("cash_valuation_artifact_invalid: series hash differs")
        rows = int(pq.ParquetFile(io_path(path)).metadata.num_rows)
        if rows != int(result.observed_mark_count) or rows != int(
            artifact.get("row_count", -1)
        ):
            raise ValueError(
                "cash_valuation_artifact_invalid: series row count differs"
            )
        manifest_bytes = io_read_bytes(manifest_path)
        manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
        if manifest_hash != str(artifact.get("manifest_sha256") or ""):
            raise ValueError("cash_valuation_artifact_invalid: manifest hash differs")
        manifest = json.loads(manifest_bytes)
        expected_manifest = {
            "schema_version": "cash_valuation_series.v1",
            "run_id": expected_run_id,
            "candidate_id": result.strategy_id,
            "request_id": result.request_id,
            "request_hash": result.request_hash,
            "source_bundle_id": result.source_bundle_id,
            "source_content_hash": result.source_content_hash,
            "valuation_model_id": result.valuation_model_id,
            "series_complete": result.series_complete,
            "expected_mark_count": int(result.expected_mark_count),
            "observed_mark_count": rows,
            "row_count": rows,
            "artifact_file_sha256": digest,
        }
        if any(manifest.get(key) != value for key, value in expected_manifest.items()):
            raise ValueError(
                "cash_valuation_artifact_invalid: manifest provenance differs"
            )
        try:
            frame = pd.read_parquet(io_path(path))
        except Exception as exc:
            raise ValueError(
                "cash_valuation_artifact_invalid: series is unreadable"
            ) from exc
        if len(frame.index) != rows:
            raise ValueError(
                "cash_valuation_artifact_invalid: loaded row count differs"
            )
        required_columns = {
            "stable_mark_event_id",
            "source_row_id",
            "source_identity",
            "mark_price_atoms",
            "cash_atoms",
            "position_quantity_atoms",
            "position_basis_atoms",
            "entry_fee_pool_atoms",
            "market_value_atoms",
            "unrealized_atoms",
            "nav_atoms",
            "currency",
        }
        if no_trade_flat:
            required_columns.add("event_time_ns")
        if not required_columns.issubset(frame.columns):
            raise ValueError("cash_valuation_artifact_invalid: series columns differ")
        if (
            frame["stable_mark_event_id"].duplicated().any()
            or frame[["source_row_id", "source_identity"]].isna().any().any()
        ):
            raise ValueError(
                "cash_valuation_artifact_invalid: mark source identity differs"
            )
        if no_trade_flat:
            try:
                event_dates = pd.to_datetime(
                    frame["event_time_ns"].astype("int64"), unit="ns", utc=True
                ).dt.strftime("%Y-%m-%d")
            except (TypeError, ValueError, OverflowError) as exc:
                raise ValueError(
                    "cash_valuation_artifact_invalid: mark time is invalid"
                ) from exc
            if (
                event_dates.isna().any()
                or event_dates.duplicated().any()
                or event_dates.min() < result.window_start
                or event_dates.max() > result.window_end
            ):
                raise ValueError("cash_valuation_artifact_invalid: mark window differs")
        # Shared-wallet validation consumes the entire row. Ordinary rows only
        # need these columns; avoid converting unrelated Arrow-backed values.
        row_frame = frame
        if "account_scope" not in frame.columns and frame.columns.is_unique:
            row_columns = required_columns - {"event_time_ns"}
            if "receivable_atoms" in frame.columns:
                row_columns = row_columns | {"receivable_atoms"}
            row_frame = frame.loc[:, frame.columns.isin(row_columns)]
        for row in row_frame.to_dict(orient="records"):
            if row.get("account_scope") == "shared_candidate_wallet":
                from runtime_contracts.cash_portfolio_projection import (
                    validate_portfolio_row,
                )

                validate_portfolio_row(
                    row,
                    result.currency,
                    signed=result.valuation_model_id
                    == "sealed_raw_common_close_shared_stock_margin_r2",
                )
                continue
            try:
                atom_keys = (
                    "mark_price_atoms",
                    "cash_atoms",
                    "position_quantity_atoms",
                    "position_basis_atoms",
                    "entry_fee_pool_atoms",
                    "market_value_atoms",
                    "unrealized_atoms",
                    "nav_atoms",
                )
                if any(
                    not isinstance(row[key], str) or not row[key].lstrip("-").isdigit()
                    for key in atom_keys
                ):
                    raise ValueError("atom columns must be integer strings")
                (
                    mark,
                    cash,
                    quantity,
                    basis,
                    entry_fee_pool,
                    market_value,
                    unrealized,
                    nav,
                ) = (int(row[key]) for key in atom_keys)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    "cash_valuation_artifact_invalid: exact atoms are invalid"
                ) from exc
            receivable_text = row.get("receivable_atoms", "0")
            if not isinstance(receivable_text, str) or not receivable_text.isdigit():
                raise ValueError(
                    "cash_valuation_artifact_invalid: receivable atoms invalid"
                )
            receivable = int(receivable_text)
            row_identity_invalid = (
                mark <= 0
                or row["currency"] != result.currency
                or not row["stable_mark_event_id"]
                or not row["source_row_id"]
                or not row["source_identity"]
            )
            if no_trade_flat:
                accounting_invalid = (
                    quantity != 0
                    or basis != 0
                    or entry_fee_pool != 0
                    or market_value != 0
                    or unrealized != 0
                    or cash != int(ledger_result.starting_cash_atoms)
                    or nav != cash + receivable
                )
            elif quantity == 0:
                accounting_invalid = (
                    basis != 0
                    or entry_fee_pool != 0
                    or market_value != 0
                    or unrealized != 0
                    or nav != cash + receivable
                )
            else:
                accounting_invalid = (
                    quantity <= 0
                    or quantity * mark != market_value
                    or market_value - (basis + entry_fee_pool) != unrealized
                    or cash + market_value + receivable != nav
                )
            if row_identity_invalid or accounting_invalid:
                raise ValueError(
                    "cash_valuation_artifact_invalid: exact accounting identity differs"
                )
        if result.nav_status == "available":
            if (
                not rows
                or str(int(frame.iloc[-1]["nav_atoms"])) != result.final_nav_atoms
            ):
                raise ValueError(
                    "cash_valuation_artifact_invalid: final NAV differs from series"
                )
        elif result.final_nav_atoms is not None:
            raise ValueError(
                "cash_valuation_artifact_invalid: unavailable NAV has a final value"
            )
        return {
            "schema_version": "cash_valuation_validation.v1",
            "status": "valid",
            "run_id": run_id,
            "candidate_id": result.strategy_id,
            "request_id": result.request_id,
            "request_hash": result.request_hash,
            "source_bundle_id": result.source_bundle_id,
            "source_content_hash": result.source_content_hash,
            "window_start": result.window_start,
            "window_end": result.window_end,
            "no_trade_attestation": {
                "schema_version": "cash_no_trade_attestation.v1",
                "capability": "cash_quantity_execution.v3",
                "target_weight": 1,
                "reason": "no_entry_signal",
                "starting_cash_atoms": ledger_result.starting_cash_atoms,
                "financial_event_count": "0",
            }
            if no_trade_flat and not ledger_result.artifacts
            else None,
            **({"full_no_trade_ledger_validation": full_no_trade_ledger_validation}
               if full_no_trade_ledger_validation is not None else {}),
            "nav_status": result.nav_status,
            "series_complete": result.series_complete,
            "final_nav_atoms": result.final_nav_atoms,
            "terminal_position_open": result.terminal_position_open,
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "artifacts": [
                {
                    "artifact_type": "cash_valuation_series.v1",
                    "path": str(path),
                    "sha256": digest,
                    "row_count": rows,
                },
                {
                    "artifact_type": "cash_valuation_series_manifest.v1",
                    "path": str(manifest_path),
                    "sha256": manifest_hash,
                    "row_count": 1,
                },
            ],
        }

    def _resolve_authoritative_canonical_bundle(
        self,
        *,
        run_id: str,
        backtest_results: Dict[str, Any],
        reports: List[Dict[str, Any]],
    ) -> Path:
        """Select exactly one validated canonical bundle before post-processing."""

        snapshot_dir = self.registry.build_run_paths(run_id)["snapshot_dir"].resolve()
        expected_hashes = {str(report["result_hash"]) for report in reports}
        eligible: List[Path] = []
        for raw_path in backtest_results.get("exported_files", []) or []:
            path = Path(str(raw_path or "").strip())
            if path.suffix.lower() != ".json":
                continue
            try:
                resolved = path.resolve()
                resolved.relative_to(snapshot_dir)
                candidate = json.loads(io_read_text(resolved, encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError, ValueError):
                continue
            if (
                not isinstance(candidate, dict)
                or candidate.get("schema_version") != "canonical_result_bundle.v1"
                or self._dict_or_empty(candidate.get("validation")).get("status")
                != "valid"
                or set(candidate.get("result_hashes") or []) != expected_hashes
            ):
                continue
            bundle_paths = self._dict_or_empty(candidate.get("bundle_paths"))
            if backtest_results.get("result_type") == "usdt_perpetual":
                from backtester.PerpetualResult_backtester import (
                    publication_contexts,
                    publication_artifacts,
                )

                managed_root = snapshot_dir / "managed_artifacts"
                contexts = publication_contexts(backtest_results, managed_root)
                if all(
                    result.get("result_materialization") == "summary_only"
                    for result, _, _ in contexts
                ):
                    metadata = self._dict_or_empty(
                        backtest_results.get("shared_artifact_metadata")
                    )
                    from runtime_contracts.candidate_detail_locator import (
                        load_candidate_detail_index,
                    )

                    for result, report, owner_root in contexts:
                        publication_artifacts(result, report, owner_root)
                        indexed = load_candidate_detail_index(
                            metadata,
                            managed_root=managed_root,
                            candidate_id=result["candidate_id"],
                        )
                        ref = indexed.get("summary_refs", {}).get(
                            result["candidate_id"]
                        )
                        if not ref or ref.get("request_hash") != result["request_hash"]:
                            raise ValueError("Summary canonical index identity differs")
                    eligible.append(resolved)
                    continue
            equity_raw = bundle_paths.get("execution_equity_curve") or bundle_paths.get(
                "equity_curve"
            )
            equity_paths = (
                [equity_raw]
                if isinstance(equity_raw, str) and equity_raw.strip()
                else []
            )
            if not equity_paths:
                candidates = candidate.get("candidates")
                if not isinstance(candidates, list) or len(candidates) != len(reports):
                    continue
                equity_paths = [
                    self._dict_or_empty(row.get("table_paths")).get(
                        "execution_equity_curve"
                    )
                    or self._dict_or_empty(row.get("table_paths")).get("equity_curve")
                    for row in candidates
                ]
            owned = True
            for raw in equity_paths:
                if not isinstance(raw, str) or not raw.strip():
                    owned = False
                    break
                try:
                    equity_path = Path(raw).resolve()
                    equity_path.relative_to(snapshot_dir)
                    if not io_is_file(equity_path):
                        owned = False
                        break
                except (OSError, ValueError):
                    owned = False
                    break
            if owned and equity_paths:
                eligible.append(resolved)
        unique = list(dict.fromkeys(eligible))
        if len(unique) != 1:
            raise ValueError(
                "result validation requires exactly one authoritative canonical "
                f"bundle with native retained evidence; found {len(unique)}"
            )
        return unique[0]

    def _ensure_canonical_result_bundle(
        self,
        *,
        run_id: str,
        backtest_results: Dict[str, Any],
        reports: List[Dict[str, Any]],
    ) -> Optional[Path]:
        """Publish the canonical matrix bundle from durable summary metadata.

        The Rust summary-only path deliberately does not retain full result
        frames in Python.  This stage therefore uses the validated matrix rows
        plus the one shared artifact manifest, and materializes only the one
        metrics input stream required by the downstream contract.
        """
        if backtest_results.get("result_type") == "usdt_perpetual":
            from backtester.PerpetualResult_backtester import (
                publication_artifacts,
                publication_contexts,
            )

            managed_root = (
                self.registry.resolve_run_paths(run_id)["snapshot_dir"]
                / "managed_artifacts"
            )
            contexts = publication_contexts(backtest_results, managed_root)
            if reports != [report for _, report, _ in contexts]:
                raise ValueError(
                    "perpetual_result: native report stage coverage differs"
                )
            for result, report, owner_root in contexts:
                publication_artifacts(result, report, owner_root)
            # Full native output already owns its canonical bundle and sole index.
            # Continue through the existing authoritative resolver; never rebuild
            # it as a portfolio matrix or derive another metrics stream in Python.
            return None
        matrix_summary = self._dict_or_empty(
            backtest_results.get("portfolio_matrix_summary")
        )
        rows = [row for row in matrix_summary.get("rows", []) if isinstance(row, dict)]
        if not rows:
            # Preserve the existing scalar/single-result export contract.
            return None
        metadata = self._dict_or_empty(
            matrix_summary.get("shared_artifact_metadata")
            or backtest_results.get("shared_artifact_metadata")
        )
        if metadata.get("schema_version") not in {
            "shared_matrix_artifact_metadata.v1",
            "shared_matrix_artifact_metadata.v2",
        }:
            variant_count = int(matrix_summary.get("variant_count") or len(rows))
            retained_count = int(matrix_summary.get("retained_result_count") or 0)
            if variant_count == 1 and retained_count == 1:
                # A full single result also carries a one-row matrix summary for
                # the common frontend table.  It is not a shared matrix artifact
                # and must continue through the exported canonical bundle path.
                return None
            raise CandidateDetailLocatorError(
                "artifact_locator_missing",
                "matrix result is missing shared artifact metadata",
            )

        snapshot_dir = self.registry.build_run_paths(run_id)["snapshot_dir"]
        managed_root = (snapshot_dir / "managed_artifacts").resolve()
        managed_root.mkdir(parents=True, exist_ok=True)

        indexed_context: Dict[str, Any] = {}
        if metadata.get("schema_version") == "shared_matrix_artifact_metadata.v2":
            indexed_context = load_candidate_detail_index(
                metadata, managed_root=managed_root
            )

        def managed_file(raw_path: Any, *, label: str) -> Optional[Path]:
            text = str(raw_path or "").strip()
            if not text:
                return None
            path = Path(text).resolve()
            try:
                path.relative_to(managed_root)
            except ValueError as exc:
                raise CandidateDetailLocatorError(
                    "artifact_path_escape",
                    f"{label} escapes managed artifact root",
                ) from exc
            if not io_is_file(path):
                raise CandidateDetailLocatorError(
                    "artifact_unavailable", f"{label} does not exist: {path}"
                )
            return path

        canonical_path = managed_file(
            metadata.get("canonical_metrics_path"), label="canonical metrics path"
        )
        if canonical_path is None:
            table_paths = self._dict_or_empty(
                indexed_context.get("table_paths") or metadata.get("table_paths")
            )
            raw_paths = table_paths.get("execution_equity_curve") or table_paths.get(
                "equity_curve"
            )
            if isinstance(raw_paths, str):
                raw_paths = [raw_paths]
            if not isinstance(raw_paths, list) or not raw_paths:
                raise CandidateDetailLocatorError(
                    "artifact_required_table_missing",
                    "shared artifact metadata has no equity curve table paths",
                    details={"missing_table_groups": ["canonical_equity_curve"]},
                )
            source_paths = [
                managed_file(raw_path, label="shared result table")
                for raw_path in raw_paths
            ]
            source_paths = [path for path in source_paths if path is not None]
            source_paths = list(dict.fromkeys(source_paths))
            if not source_paths:
                raise CandidateDetailLocatorError(
                    "artifact_unavailable", "shared result table paths are empty"
                )
            if len(source_paths) == 1:
                # Current Rust writers already publish one shared table. Reuse
                # its identity and bytes; only older multipart sources need joining.
                canonical_path = source_paths[0]
            else:
                output_dir = managed_root / "portfolio"
                output_dir.mkdir(parents=True, exist_ok=True)
                canonical_path = output_dir / (
                    f"{run_id}_canonical_execution_equity_curve.parquet"
                )
                temp_path: Optional[Path] = None
                writer = None
                try:
                    import pyarrow.parquet as parquet

                    with tempfile.NamedTemporaryFile(
                        prefix=canonical_path.name + ".",
                        suffix=".tmp",
                        dir=output_dir,
                        delete=False,
                    ) as handle:
                        temp_path = Path(handle.name)
                    for source_path in source_paths:
                        table = parquet.read_table(source_path)
                        if writer is None:
                            writer = parquet.ParquetWriter(temp_path, table.schema)
                        elif table.schema != writer.schema:
                            raise ValueError(
                                "shared result tables have incompatible schemas"
                            )
                        writer.write_table(table)
                    if writer is None:
                        raise ValueError("shared result tables produced no rows")
                    writer.close()
                    writer = None
                    os.replace(temp_path, canonical_path)
                    temp_path = None
                finally:
                    if writer is not None:
                        writer.close()
                    if temp_path is not None and temp_path.exists():
                        temp_path.unlink()

        locator_path = managed_file(
            metadata.get("index_path") or metadata.get("locator_path"),
            label="shared candidate index",
        )
        artifact_paths = [str(canonical_path)]
        if locator_path is not None:
            artifact_paths.append(str(locator_path))

        canonical_table_paths = {
            "execution_equity_curve": str(canonical_path),
        }
        ledger_role_sets = {
            frozenset(
                ALL_ASSET_LEDGER_TABLES.intersection(
                    self._dict_or_empty(report.get("table_row_counts"))
                )
            )
            for report in reports
        }
        if len(ledger_role_sets) > 1:
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch",
                "matrix candidates disagree about the declared asset ledger roles",
            )
        declared_ledger_roles = next(iter(ledger_role_sets), frozenset())
        if declared_ledger_roles:
            indexed_table_paths = self._dict_or_empty(
                indexed_context.get("table_paths")
            )
            for role in sorted(declared_ledger_roles):
                raw_role_paths = indexed_table_paths.get(role)
                if isinstance(raw_role_paths, str):
                    raw_role_paths = [raw_role_paths]
                if not isinstance(raw_role_paths, list) or not raw_role_paths:
                    raise CandidateDetailLocatorError(
                        "artifact_required_table_missing",
                        f"shared candidate index has no declared asset ledger table: {role}",
                        details={"missing_tables": [role]},
                    )
                role_paths = [
                    managed_file(raw_path, label=f"shared {role} table")
                    for raw_path in raw_role_paths
                ]
                unique_role_paths = list(
                    dict.fromkeys(path for path in role_paths if path is not None)
                )
                if len(unique_role_paths) != 1:
                    raise CandidateDetailLocatorError(
                        "artifact_locator_invalid",
                        f"shared candidate index must resolve {role} to one run-wide table",
                    )
                role_path = unique_role_paths[0]
                canonical_table_paths[role] = str(role_path)
                if str(role_path) not in artifact_paths:
                    artifact_paths.append(str(role_path))

        configs = self._dict_or_empty(
            backtest_results.get("resolved_candidate_configs")
        )
        if len(rows) != len(reports):
            raise ValueError("matrix candidate and validation counts disagree")
        candidate_ids = {
            str(row.get("backtest_id") or row.get("strategy_id") or "").strip()
            for row in rows
        }
        if configs and set(configs) != candidate_ids:
            raise ValueError("matrix resolved config identities disagree with results")
        candidates = []
        for row, report in zip(rows, reports):
            candidate_id = str(
                row.get("backtest_id") or row.get("strategy_id") or ""
            ).strip()
            if not candidate_id:
                raise ValueError("matrix row is missing candidate identity")
            candidates.append(
                {
                    "schema_version": "multi_asset_portfolio_export.v1",
                    "artifact_type": "multi_asset_portfolio_backtest",
                    "strategy_id": candidate_id,
                    "run_id": candidate_id,
                    **({"config": configs[candidate_id]} if configs else {}),
                    "run_validation": {
                        "status": "valid",
                        "result_validation": report,
                        **(
                            {
                                "rust_artifact_bundle": {
                                    "run_id": metadata["storage_run_id"],
                                    "candidate_count": metadata["candidate_count"],
                                    "candidate_index_schema": metadata["index_schema"],
                                    "candidate_index_path": metadata["index_path"],
                                    "candidate_index_content_hash": metadata[
                                        "index_content_hash"
                                    ],
                                }
                            }
                            if metadata.get("schema_version")
                            == "shared_matrix_artifact_metadata.v2"
                            else {}
                        ),
                    },
                }
            )

        # Full materialization already exported a canonical candidate bundle.
        # Enrich that same authority with the post-processing table references;
        # publishing another config-bearing bundle makes composition ambiguous.
        destination = snapshot_dir / "canonical_result_bundle.json"
        existing_bundles: Dict[Path, Dict[str, Any]] = {}
        for raw_path in backtest_results.get("exported_files", []) or []:
            path = Path(str(raw_path)).resolve()
            if path.suffix.lower() != ".json":
                continue
            try:
                path.relative_to(snapshot_dir.resolve())
            except ValueError:
                continue
            body = json.loads(io_read_text(path, encoding="utf-8"))
            if (
                isinstance(body, dict)
                and body.get("schema_version") == "canonical_result_bundle.v1"
            ):
                existing_bundles[path] = body
        if len(existing_bundles) > 1:
            raise ValueError("matrix publication has ambiguous canonical metadata")
        if existing_bundles:
            destination, existing = next(iter(existing_bundles.items()))
            existing_rows = existing.get("candidates")
            if not isinstance(existing_rows, list) or not all(
                isinstance(row, dict) for row in existing_rows
            ):
                raise ValueError("existing canonical candidate metadata is invalid")
            by_id = {row.get("strategy_id"): row for row in existing_rows}
            if (
                len(by_id) != len(existing_rows)
                or set(by_id) != candidate_ids
                or self._dict_or_empty(existing.get("validation")).get("status")
                != "valid"
            ):
                raise ValueError(
                    "existing canonical candidate identities disagree with results"
                )
            for candidate in candidates:
                previous = by_id[candidate["strategy_id"]]
                previous_validation = self._dict_or_empty(
                    previous.get("run_validation")
                )
                if (
                    previous_validation.get("status") != "valid"
                    or previous_validation.get("result_validation")
                    != candidate["run_validation"]["result_validation"]
                    or (configs and previous.get("config") != candidate["config"])
                ):
                    raise ValueError(
                        "existing canonical candidate evidence disagrees with results"
                    )
            # Preserve the full candidate's accounting, feature and config evidence.
            candidates = [by_id[candidate["strategy_id"]] for candidate in candidates]

        payload = build_canonical_result_bundle(
            run_id=run_id,
            candidates=candidates,
            table_paths=canonical_table_paths,
            artifact_paths=artifact_paths,
            artifact_type="multi_asset_portfolio_matrix_bundle",
            result_table_kernel="rust_arrow_parquet_bundle.v1",
        )
        Path(io_path(destination.parent)).mkdir(parents=True, exist_ok=True)
        temp_json: Optional[Path] = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                prefix=destination.name + ".",
                suffix=".tmp",
                dir=io_path(destination.parent),
                delete=False,
            ) as handle:
                temp_json = Path(handle.name)
                json.dump(payload, handle, ensure_ascii=False, indent=2, default=str)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(io_path(temp_json), io_path(destination))
            temp_json = None
        finally:
            if temp_json is not None and temp_json.exists():
                temp_json.unlink()
        exported_files = backtest_results.setdefault("exported_files", [])
        for path in [*artifact_paths, str(destination)]:
            if path not in exported_files:
                exported_files.append(path)
        return destination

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
        publish_progress(
            emit,
            build_progress_event(
                major_stage="statanalyser",
                substep="statistics_start",
                substep_current=1,
                substep_total=2,
                status="running",
                message="Starting statistics analysis",
                unit="row",
                current=0,
                total=len(data),
            ),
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
            publish_progress(
                emit,
                build_progress_event(
                    major_stage="statanalyser",
                    substep="statistics_complete",
                    substep_current=2,
                    substep_total=2,
                    status=stage_state,
                    message="Statistics analysis completed",
                    unit="row",
                    current=len(data),
                    total=len(data),
                    last_successful_substep="statistics_start",
                ),
            )
            return summary
        except Exception as exc:  # pragma: no cover - defensive
            self._mark_stage(stage_status, "statanalyser", "failed", str(exc))
            publish_progress(
                emit,
                build_progress_event(
                    major_stage="statanalyser",
                    substep="statistics_complete",
                    substep_current=2,
                    substep_total=2,
                    status="failed",
                    message=f"Statistics analysis failed: {exc}",
                    failure_substep="statistics_complete",
                    last_successful_substep="statistics_start",
                ),
            )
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
