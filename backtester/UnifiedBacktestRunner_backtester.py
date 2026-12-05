"""Unified vector-hybrid backtest runner facade.

This facade is the runtime boundary for strategies that are already expressible
as target weights or portfolio policies.  It keeps the autorunner thin while the
NodeIR/native runtime owns supported single-asset execution.
"""

from __future__ import annotations

import copy
import hashlib
import json
import logging
import math
import os
import shutil
import tempfile
import time
from dataclasses import asdict, is_dataclass
from datetime import date
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional

import pandas as pd

from runtime_contracts.candidate_detail_locator import (
    CandidateDetailLocatorError,
    load_candidate_detail_index,
    load_validated_shared_locator,
    write_candidate_detail_index,
)
from runtime_contracts.windows_path_io import (
    io_path,
    is_file as io_is_file,
    read_bytes as io_read_bytes,
)
from backtester.EngineRequest_backtester import (
    CANDIDATE_ID_FIXED_SUFFIX,
    canonical_candidate_id,
    canonical_parameter_suffix,
    engine_request_hash,
    strategy_run_from_engine_request,
    validate_base_strategy_id,
    validate_canonical_candidate_id,
    validate_engine_request,
)
from backtester.EvaluationInterval_backtester import (
    _required_reference_ids,
    apply_evaluation_interval,
    resolve_evaluation_interval,
)
from backtester.ExecutionCapabilityPreflight_backtester import (
    ExecutionCapabilityPreflightError,
    preflight_execution_capability,
    validate_sealed_v3_execution_route,
)
from backtester.RustEffectiveContext_backtester import (
    EFFECTIVE_CONTEXT_KEY,
    _HASH_RE,
    validate_effective_scoring_context,
)
from backtester.BacktestResult_backtester import (
    CashLedgerOnlyResult,
    CashValuationResult,
    MultiAssetBacktestResult,
)
from backtester.MultiAssetPortfolioBundleExporter_backtester import (
    MultiAssetPortfolioBundleExporterBacktester,
)
from backtester.RuntimeContracts_backtester import build_canonical_result_bundle
from runtime_contracts.asset_ledger import load_asset_ledger_frames
from backtester.StrategyRunConfig_backtester import (
    expand_parameter_combinations,
    normalize_strategy_run_document,
    plan_strategy_execution,
)
from runtime_transport.matrix_workload_planner import (
    STALL_HEARTBEAT_TIMEOUT_SECONDS,
    build_matrix_workload_plan,
)
from dataloader.market_data_bundle import MarketDataBundleV3
from utils.filename_utils import (
    artifact_run_id_from_canonical_id,
    bounded_filename_stem,
    validate_artifact_run_identity,
)


PortfolioVariantExpander = Callable[[Dict[str, Any]], List[Dict[str, Any]]]
PathResolver = Callable[[Any, Optional[str]], Optional[Path]]


def _dict_or_empty(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _list_or_empty(value: Any) -> List[Any]:
    return value if isinstance(value, list) else []


def _requested_asof_feature_ids(engine_request: Dict[str, Any]) -> set[str]:
    requirements = _dict_or_empty(engine_request.get("data_requirements"))
    return {
        str(feature.get("feature_id") or "")
        for feature in _list_or_empty(requirements.get("external_features"))
        if isinstance(feature, dict)
        and _dict_or_empty(feature.get("alignment")).get("policy_version")
        in {"asof_available.v1", "asof_available_v1"}
    }


def _supports_rust_effective_context_route(
    engine_request: Dict[str, Any], manifest: Dict[str, Any]
) -> bool:
    """Recognize only the sealed-v3 route whose score window is Rust-owned."""

    if engine_request.get("schema_version") != "engine_request.v2":
        return False
    requirements = _dict_or_empty(engine_request.get("data_requirements"))
    policy = _dict_or_empty(requirements.get("evaluation_policy"))
    if (
        policy.get("contract_version") != "evaluation-policy.v1"
        or policy.get("start_mode") not in {"cold_start", "prehistory"}
    ):
        return False
    request_asof_features = _requested_asof_feature_ids(engine_request)
    if not request_asof_features:
        return False
    window = _dict_or_empty(engine_request.get("workflow")).get("window")
    if not isinstance(window, dict) or set(window) != {
        "history_start",
        "start",
        "end",
    }:
        return False
    try:
        history_start = date.fromisoformat(str(window["history_start"]))
        start = date.fromisoformat(str(window["start"]))
        end = date.fromisoformat(str(window["end"]))
    except (TypeError, ValueError):
        return False
    if not history_start <= start <= end:
        return False
    if manifest.get("schema_version") != "market_data_bundle.v3":
        return False
    seal = _dict_or_empty(manifest.get("seal"))
    content_hash = str(seal.get("content_hash") or "")
    if seal.get("state") != "sealed" or not _HASH_RE.fullmatch(content_hash):
        return False
    references = _list_or_empty(manifest.get("reference_streams"))
    if not references:
        return False
    manifest_reference_ids = {
        str(reference.get("feature_id") or "")
        for reference in references
        if isinstance(reference, dict)
    }
    if not request_asof_features.issubset(manifest_reference_ids):
        return False
    return all(
        isinstance(reference, dict)
        and isinstance(reference.get("feature_identity"), dict)
        and bool(_dict_or_empty(reference.get("feature_identity")).get("alignment"))
        for reference in references
    )


class UnifiedBacktestRunnerBacktester:
    """Run single-as-portfolio and multi-asset portfolio strategies."""

    def __init__(
        self,
        *,
        logger: Optional[logging.Logger] = None,
        portfolio_variant_expander: Optional[PortfolioVariantExpander] = None,
        path_resolver: Optional[PathResolver] = None,
    ) -> None:
        self.logger = logger or logging.getLogger("lo2cin4bt.backtester.unified")
        self.portfolio_variant_expander = (
            portfolio_variant_expander or self._default_variant_expander
        )
        self.path_resolver = path_resolver
        self._last_shared_artifact_metadata: Optional[Dict[str, Any]] = None

    def run(
        self,
        *,
        market_data_bundle: MarketDataBundleV3,
        engine_request: Dict[str, Any],
        config_file_path: Optional[str] = None,
        export_config: Optional[Dict[str, Any]] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, Any]:
        validate_engine_request(engine_request)
        if not isinstance(market_data_bundle, MarketDataBundleV3):
            raise TypeError("UnifiedBacktestRunner requires a MarketDataBundleV3")
        manifest = market_data_bundle.read_manifest()
        self._validate_cash_v3_sidecar(engine_request, manifest)
        market_data_bundle.validate_against_engine_request(engine_request)
        timeline = market_data_bundle.load_execution_timeline()
        supported_effective_context_route = _supports_rust_effective_context_route(
            engine_request, manifest
        )
        validate_sealed_v3_execution_route(engine_request, manifest)
        if _requested_asof_feature_ids(engine_request) and not supported_effective_context_route:
            raise ExecutionCapabilityPreflightError(
                "execution_capability_unsupported_route",
                "asof request is not admitted by the canonical Rust sealed route",
                details={"route": "supported_rust_v3_sealed_route"},
            )
        interval: Optional[Dict[str, Any]] = None
        if not supported_effective_context_route:
            requirements = engine_request.get("data_requirements") or {}
            reference_labels: Dict[str, List[str]] = {}
            for feature_id in _required_reference_ids(requirements):
                rows = market_data_bundle.load_reference_rows(feature_id)
                if "source_session_label" in rows.columns:
                    reference_labels[feature_id] = rows["source_session_label"].astype(str).tolist()
                del rows
            interval = resolve_evaluation_interval(
                engine_request=engine_request,
                manifest=manifest,
                execution_session_labels=timeline["session_label"].astype(str).drop_duplicates().tolist(),
                reference_session_labels=reference_labels,
            )
            engine_request = apply_evaluation_interval(engine_request, interval)
            validate_engine_request(engine_request)
            del reference_labels
        del timeline
        preflight_execution_capability(engine_request)
        if "perpetual_execution_spec" in engine_request.get("simulation", {}):
            return self._run_perpetual_v3(market_data_bundle=market_data_bundle,
                engine_request=engine_request, strategy_config=strategy_run_from_engine_request(engine_request),
                export_config=export_config or {}, progress_callback=progress_callback)
        frame_capability = (engine_request.get("simulation") or {}).get("cash_quantity_capability") or {}
        frame_requirements = engine_request.get("data_requirements") or {}
        financial_window = (str(frame_requirements["start_date"]), str(frame_requirements["end_date"])) if frame_capability.get("schema_version") == "cash_quantity_execution.v5" else None
        market_data = market_data_bundle.load_frames(financial_window=financial_window)
        strategy_config = strategy_run_from_engine_request(engine_request)
        cash_capability = _dict_or_empty(
            _dict_or_empty(engine_request.get("simulation")).get(
                "cash_quantity_capability"
            )
        )
        if (
            cash_capability.get("schema_version") in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}
            and _dict_or_empty(engine_request.get("workflow")).get("run_scope")
            == "single"
        ):
            return self._run_cash_ledger_only_v3(
                market_data_bundle=market_data_bundle,
                engine_request=engine_request,
                strategy_config=strategy_config,
                export_config=export_config or {},
                progress_callback=progress_callback,
            )
        if cash_capability.get("schema_version") in {"cash_quantity_execution.v3","cash_quantity_execution.v4","cash_quantity_execution.v5"}:
            return self._run_cash_matrix_v3(market_data_bundle=market_data_bundle,engine_request=engine_request,
                strategy_config=strategy_config,export_config=export_config or {},progress_callback=progress_callback)
        return self._run_engine_request(
            market_data=market_data,
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            strategy_config=strategy_config,
            config_file_path=config_file_path,
            export_config=export_config or {},
            progress_callback=progress_callback,
            evaluation_interval=interval,
        )

    @staticmethod
    def _persist_replay_inputs(requests, market_data_bundle, result_root, *, allow_existing=False):
        """Persist actual canonical requests once per native batch, with owned sealed bytes."""
        from backtester.EngineRequest_backtester import validate_engine_request
        from runtime_transport import rust_core_bridge as bridge
        from runtime_contracts.windows_path_io import read_bytes, is_symlink

        requests = copy.deepcopy(requests)
        seen = set()
        for request in requests:
            validate_engine_request(request)
            candidate = request["strategy"]["strategy_id"]
            if candidate in seen:
                raise ValueError("replay request collection has duplicate candidate")
            seen.add(candidate)
        request_path = Path(result_root) / "resolved_engine_requests.json"
        serialized_requests = json.dumps(requests, ensure_ascii=False, sort_keys=True)
        if is_symlink(request_path):
            raise ValueError("replay request collection is a symlink")
        if allow_existing and io_is_file(request_path):
            if read_bytes(request_path) != serialized_requests.encode("utf-8"):
                raise ValueError("replay request collection differs")
        else:
            with open(io_path(request_path), "x", encoding="utf-8") as stream:
                stream.write(serialized_requests)
        manifest_path = Path(market_data_bundle.manifest_path)
        source_root = manifest_path.parent.resolve()
        inputs = [request_path, manifest_path]

        def collect(value):
            if value is None:
                return
            if isinstance(value, list):
                for child in value:
                    collect(child)
                return
            if not isinstance(value, dict):
                raise ValueError("replay sealed source table descriptor invalid")
            if "path" in value:
                relative = Path(value["path"])
                if relative.is_absolute() or ".." in relative.parts:
                    raise ValueError("replay sealed source path escapes bundle")
                path = source_root / relative
                path.resolve().relative_to(source_root)
                inputs.append(path)
            else:
                for child in value.values():
                    collect(child)

        collect(market_data_bundle.read_manifest()["tables"])
        records = []
        for path in inputs:
            if is_symlink(path):
                raise ValueError("replay immutable input is a symlink")
            digest = hashlib.sha256()
            with open(io_path(path), "rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(block)
            records.append(
                {"path": str(path), "content_hash": "sha256:" + digest.hexdigest()}
            )
        process = bridge._ENGINE_SERVICE_CLIENT.process
        command = process.args if process is not None else None
        if not isinstance(command, (list, tuple)) or not command:
            raise ValueError(
                "replay requires the active native process executable identity"
            )
        executable = bridge.active_engine_executable(command)
        if is_symlink(executable) or not executable.is_file():
            raise ValueError("replay native executable identity is invalid")
        return {
            "request_collection_path": str(request_path),
            "immutable_inputs": records,
            "native_sha256": hashlib.sha256(read_bytes(executable)).hexdigest(),
            "native_executable": str(executable),
            "native_command": list(command),
            "source_bundle_id": market_data_bundle.bundle_id,
            "source_content_hash": market_data_bundle.content_hash,
        }

    def _run_perpetual_v3(
        self, *, market_data_bundle: MarketDataBundleV3, engine_request: Dict[str, Any],
        strategy_config: Dict[str, Any], export_config: Dict[str, Any],
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, Any]:
        from backtester.PerpetualResult_backtester import validated_response, validated_batch_response, preserve_locator, matrix_row
        from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
        candidate_id = validate_canonical_candidate_id(engine_request["strategy"]["strategy_id"])
        storage_run_id = artifact_run_id_from_canonical_id(candidate_id)
        enabled, output = self._direct_artifacts_request(export_config)
        if not enabled:
            raise ValueError("perpetual_result: managed direct artifacts required")
        output_root = Path(str(output)).resolve()
        output_root.mkdir(parents=True, exist_ok=True)
        manifest = market_data_bundle.read_manifest()
        # Bounded silence allowance for source-derived preparation/account checks.
        # Source replay still reports real progress; cancellation and hard limits remain.
        rows = int(manifest["tables"]["execution_rows"]["row_count"])
        if rows < 1:
            raise ValueError("perpetual source execution row count must be positive")
        idle_allowance = max(120, min(1800, math.ceil(rows / 100000) * 40))
        matrix = engine_request["workflow"]["workflow_id"] == "parameter_matrix"
        if matrix:
            variants = self._portfolio_variants_for_workflow(
                portfolio_config=self._portfolio_config_from_normalized(strategy_config), raw_config=strategy_config)
            requests = self._resolved_engine_requests_for_variants(engine_request=engine_request, variants=variants)
            materialization = self._select_result_materialization(engine_request=engine_request,
                market_data_bundle=market_data_bundle, candidate_count=len(requests), direct_artifacts_enabled=True)
            envelope = _ENGINE_SERVICE_CLIENT.execute_engine_request_batch(requests, manifest,
                market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
                timeout=None, idle_heartbeat_timeout=idle_allowance, progress_callback=progress_callback,
                artifact_output_dir=str(output_root), artifact_run_id=storage_run_id, result_materialization=materialization)
            native_results, reports, result_root = validated_batch_response(envelope, requests, manifest, output_root, storage_run_id)
        else:
            requests = [engine_request]
            envelope = _ENGINE_SERVICE_CLIENT.execute_engine_request(engine_request, manifest,
                market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
                timeout=None, idle_heartbeat_timeout=idle_allowance, progress_callback=progress_callback,
                artifact_output_dir=str(output_root), artifact_run_id=storage_run_id)
            result, report, result_root = validated_response(envelope, engine_request, manifest, output_root, storage_run_id)
            native_results, reports = [result], [report]
        replay_inputs = self._persist_replay_inputs(requests, market_data_bundle, result_root)
        artifact_bundle = dict(envelope["artifact_bundle"])
        recovery = preserve_locator(artifact_bundle["locator_path"], managed_root=output_root)
        metadata = self._capture_shared_artifact_metadata(artifact_bundle=artifact_bundle,
            managed_root=output_root, expected_candidate_ids={result["candidate_id"] for result in native_results})
        with open(io_path(result_root / "locator_recovery.json"), "x", encoding="utf-8") as stream:
            json.dump(recovery, stream, ensure_ascii=False, indent=2)
        matrix_rows, candidates, result_rows, exported = [], [], [], [metadata["index_path"]]
        for request, result, report in zip(requests, native_results, reports, strict=True):
            owner = result["candidate_id"]
            paths = {role:ref["path"] for role,ref in result["artifacts"].items()}
            row = matrix_row(result, report, strategy_config)
            row["semantic_combo"] = dict(request["workflow"].get("resolved_parameters") or {})
            matrix_rows.append(row)
            validation = {"status":"valid","result_validation":report,"accounting_backend":"rust_perpetual_account"}
            candidates.append({"strategy_id":owner,"run_validation":validation,"table_paths":paths})
            owner_root = Path(result['locator_path']).parent
            exported.extend([*paths.values(), str(owner_root / 'perpetual_backtest_result.v1.json')])
            if result.get('result_materialization') == 'summary_only':
                exported.append(str(owner_root / 'normal_execution_result.json'))
            else:
                exported.append(result['journal_path'])
            result_rows.append({"Backtest_id":owner,"strategy_id":owner,"result_type":"usdt_perpetual",
                "params":{"execution_backend":"rust_perpetual_account", **row["semantic_combo"]}})
        canonical = build_canonical_result_bundle(run_id=storage_run_id, candidates=candidates,
            table_paths=candidates[0]["table_paths"] if not matrix else {}, artifact_paths=exported,
            artifact_type="perpetual_backtest_bundle", result_table_kernel="rust_arrow_parquet_bundle.v1")
        canonical_path = result_root / "canonical_result_bundle.json"
        with open(io_path(canonical_path), "x", encoding="utf-8") as stream:
            json.dump(canonical, stream, ensure_ascii=False, indent=2)
        exported.append(str(canonical_path))
        payload = {"success":True,"strategy_mode":"perpetual_account","result_type":"usdt_perpetual",
            "portfolio_matrix_summary":{"schema_version":"portfolio_matrix_summary.v1","rows":matrix_rows,
                "row_count":len(matrix_rows),"variant_count":len(matrix_rows),"retained_result_count":0,"compact_result_count":len(matrix_rows),
                "shared_artifact_metadata":metadata},
            "shared_artifact_metadata":metadata,"validated_canonical_bundle_path":str(canonical_path),
            "results":result_rows,"portfolio_results":[],"config":strategy_config,"export_config":export_config,
            "replay_inputs":replay_inputs,
            "Backtest_id":candidate_id,"engine_request_id":engine_request["request_id"],
            "engine_request_hash":engine_request["request_hash"],"market_data_bundle_id":native_results[0]["source_bundle_id"],
            "exported_files":exported,"execution_stream_id":engine_request["strategy"]["stream_binding"]["execution_stream_id"]}
        if matrix:
            payload.update(perpetual_backtest_results=native_results, perpetual_result_validations=reports, perpetual_batch_run_id=storage_run_id)
        else:
            payload.update(perpetual_backtest_result=native_results[0], perpetual_result_validation=reports[0])
        return payload

    def _run_cash_matrix_v3(
        self,
        *,
        market_data_bundle,
        engine_request,
        strategy_config,
        export_config,
        progress_callback=None
    ):
        enabled, output = self._direct_artifacts_request(export_config)
        if not enabled:
            raise ValueError("cash matrix requires managed direct artifacts")
        variants = self._portfolio_variants_for_workflow(
            portfolio_config=self._portfolio_config_from_normalized(strategy_config),
            raw_config=strategy_config,
        )
        requests = self._resolved_engine_requests_for_variants(
            engine_request=engine_request, variants=variants
        )
        storage = {
            request["strategy"]["strategy_id"]: artifact_run_id_from_canonical_id(
                request["strategy"]["strategy_id"]
            )
            for request in requests
        }
        output_root = Path(output).resolve()
        output_root.mkdir(parents=True, exist_ok=True)
        replay = self._persist_replay_inputs(requests, market_data_bundle, output_root, allow_existing=True)
        timeout = self._positive_int(
            engine_request["simulation"]["fill_model"].get("rust_timeout_seconds")
        )
        expected_count = engine_request["workflow"]["combo_guard"].get("selected_count")
        if expected_count is not None and expected_count != len(requests):
            raise ValueError("cash checkpoint candidate count differs from selected set")
        summaries = self._execute_cash_matrix_checkpointed(
            requests=requests, market_data_bundle=market_data_bundle, output_root=output_root,
            storage=storage, timeout=timeout, replay=replay, progress_callback=progress_callback,
        )
        return self._cash_matrix_result_projection(
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            strategy_config=strategy_config,
            requests=requests,
            summaries=summaries,
            export_config=export_config,
            replay=replay,
        )

    def _cash_checkpoint_validate_summary(self, *, summary, request, market_data_bundle, output_root, storage_id):
        """Use the original typed and artifact guards without running financial execution."""
        candidate = request["strategy"]["strategy_id"]
        ledger = CashLedgerOnlyResult.from_rust_result(summary.get("cash_ledger_result") or {}, expected_candidate_id=candidate)
        self._verify_cash_ledger_artifacts(result=ledger, output_root=output_root, expected_run_id=storage_id)
        valuation = CashValuationResult.from_rust_result(
            summary.get("cash_valuation_result") or {}, expected_candidate_id=candidate,
            expected_request_id=str(request.get("request_id") or ""), expected_request_hash=request["request_hash"],
            expected_source_bundle_id=market_data_bundle.bundle_id, expected_source_content_hash=market_data_bundle.content_hash,
        )
        self._verify_cash_valuation_artifacts(result=valuation, output_root=output_root, expected_run_id=storage_id)
        if (ledger.request_id != valuation.request_id or ledger.request_hash != valuation.request_hash
                or ledger.source_bundle_id != valuation.source_bundle_id or ledger.source_content_hash != valuation.source_content_hash):
            raise ValueError("cash checkpoint typed ledger/valuation identity differs")

    def _execute_cash_matrix_checkpointed(self, *, requests, market_data_bundle, output_root, storage, timeout, replay, progress_callback):
        """Persist each original native response before validation, projection or the next candidate."""
        import os
        import uuid
        from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
        from runtime_contracts.windows_path_io import is_symlink

        manifest = market_data_bundle.read_manifest()
        source_id, source_hash = market_data_bundle.bundle_id, market_data_bundle.content_hash
        ids = [request["strategy"]["strategy_id"] for request in requests]
        if not ids or len(ids) != len(set(ids)) or set(storage) != set(ids) or len(set(storage.values())) != len(ids):
            raise ValueError("cash checkpoint candidate/storage exact set differs")
        first = requests[0]
        for request in requests:
            validate_engine_request(request)
            if request["workflow"]["run_scope"] != "single":
                raise ValueError("cash checkpoint requires resolved single requests")
            if (request.get("data_requirements") != first.get("data_requirements")
                    or request["workflow"].get("window") != first["workflow"].get("window")
                    or request["strategy"].get("stream_binding") != first["strategy"].get("stream_binding")):
                raise ValueError("cash checkpoint requests do not share source/window binding")
        replay_hash = hashlib.sha256(json.dumps(replay["immutable_inputs"], sort_keys=True, separators=(",", ":")).encode("utf-8")).hexdigest()
        checkpoint_root = output_root / "cash_matrix_checkpoints"
        if is_symlink(checkpoint_root):
            raise ValueError("cash checkpoint root is a symlink")
        checkpoint_root.mkdir(parents=True, exist_ok=True)

        def atomic_create(path, value):
            temporary = checkpoint_root / (path.name + "." + uuid.uuid4().hex + ".tmp")
            payload = json.dumps(value, ensure_ascii=False, sort_keys=True).encode("utf-8")
            with open(io_path(temporary), "xb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            # Windows rename fails if the destination exists. On other systems a hard link
            # creates the final name exclusively; the temporary name remains recoverable.
            if os.name == "nt":
                os.rename(io_path(temporary), io_path(path))
            else:
                os.link(io_path(temporary), io_path(path))
            return hashlib.sha256(payload).hexdigest()

        def file_hash(path):
            raw_path = Path(str(path)).absolute()
            raw_path.relative_to(output_root)
            current = raw_path
            while current != output_root:
                if is_symlink(current):
                    raise ValueError("cash checkpoint artifact symlink")
                current = current.parent
            managed_io_root = Path(io_path(output_root)).resolve(strict=True)
            target = Path(io_path(raw_path)).resolve(strict=True)
            target.relative_to(managed_io_root)
            with target.open("rb") as stream:
                return hashlib.file_digest(stream, "sha256").hexdigest()

        def artifact_hashes(value):
            found = {}
            def visit(node):
                if isinstance(node, list):
                    for item in node:
                        visit(item)
                elif isinstance(node, dict):
                    for path_key, digest_key in (("path", "sha256"), ("manifest_path", "manifest_sha256")):
                        path = node.get(path_key)
                        if isinstance(path, str) and path:
                            digest = file_hash(path)
                            expected = node.get(digest_key)
                            if expected and digest != str(expected).removeprefix("sha256:"):
                                raise ValueError("cash checkpoint native artifact hash differs")
                            found[str(Path(path).absolute())] = digest
                    for item in node.values():
                        visit(item)
            visit(value.get("cash_ledger_result", {}).get("artifacts", {}))
            visit(value.get("cash_valuation_result", {}).get("artifacts", {}))
            visit(value.get("cash_performance", {}).get("equity_curve", {}))
            native_path = value.get("cash_performance", {}).get("metrics", {}).get("Native_result_path")
            if native_path:
                found[str(Path(native_path).absolute())] = file_hash(native_path)
            return found

        identities = {
            cid: {"schema_version": "cash_matrix_raw_checkpoint.v1", "candidate_id": cid,
                  "request_hash": request["request_hash"], "source_bundle_id": source_id,
                  "source_content_hash": source_hash, "native_sha256": replay["native_sha256"],
                  "replay_inputs_sha256": replay_hash}
            for cid, request in zip(ids, requests, strict=True)
        }
        batch_path = checkpoint_root / "native_batch.v1.json"
        if is_symlink(batch_path):
            raise ValueError("cash matrix batch checkpoint is a symlink")
        pending = []
        for cid in ids:
            raw = checkpoint_root / (storage[cid] + ".raw.json")
            verified = checkpoint_root / (storage[cid] + ".verified.json")
            if is_symlink(raw) or is_symlink(verified):
                raise ValueError("cash checkpoint is a symlink")
            if raw.exists():
                document = json.loads(io_read_bytes(raw))
                if any(document.get(key) != value for key, value in identities[cid].items()):
                    raise ValueError("cash checkpoint identity differs")
            else:
                pending.append(cid)
                if verified.exists() or (
                    not batch_path.exists()
                    and (output_root / "cash-runtime-v230" / storage[cid]).exists()
                ):
                    raise ValueError("cash checkpoint missing for existing candidate artifacts")

        def index_native_batch(response, candidate_ids):
            rows = response.get("cash_results") if isinstance(response, dict) else None
            if (not isinstance(rows, list) or len(rows) != len(candidate_ids)
                    or response.get("schema_version") != "cash_engine_batch.v1"
                    or response.get("executed_count") != len(candidate_ids)
                    or response.get("source_content_hash") != source_hash):
                raise ValueError("cash checkpoint native response differs")
            for cid, row in zip(candidate_ids, rows, strict=True):
                performance = row.get("cash_performance") if isinstance(row, dict) else None
                if (not isinstance(performance, dict) or performance.get("candidate_id") != cid
                        or performance.get("request_hash") != identities[cid]["request_hash"]):
                    raise ValueError("cash checkpoint native batch identity differs")
            return dict(zip(candidate_ids, rows, strict=True))

        received = {}
        if batch_path.exists():
            record = json.loads(io_read_bytes(batch_path))
            candidate_ids = record.get("candidate_ids", [])
            if (not isinstance(candidate_ids, list) or not candidate_ids
                    or candidate_ids != [cid for cid in ids if cid in candidate_ids]
                    or record.get("schema_version") != "cash_matrix_native_batch.v1"
                    or record.get("identities") != [identities[cid] for cid in candidate_ids]
                    or record.get("storage") != {cid: storage[cid] for cid in candidate_ids}
                    or not set(pending).issubset(candidate_ids)):
                raise ValueError("cash matrix batch checkpoint identity differs")
            received = index_native_batch(record.get("native_batch"), candidate_ids)
        elif pending:
            pending_set = set(pending)
            def mapped_progress(event):
                if progress_callback:
                    progress_callback({**event, "candidate_total": len(ids),
                                       "candidate_completed": len(ids) - len(pending) + event.get("candidate_completed", 0)})

            response = _ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
                [request for cid, request in zip(ids, requests, strict=True) if cid in pending_set],
                manifest, market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
                artifact_output_dir=str(output_root), candidate_artifact_run_ids={cid: storage[cid] for cid in pending},
                result_materialization="full", timeout=timeout,
                idle_heartbeat_timeout=max(STALL_HEARTBEAT_TIMEOUT_SECONDS, timeout or STALL_HEARTBEAT_TIMEOUT_SECONDS),
                progress_callback=mapped_progress,
            )
            received = index_native_batch(response, pending)
            # Persist the original envelope before splitting or validating any candidate.
            atomic_create(batch_path, {"schema_version": "cash_matrix_native_batch.v1",
                                        "candidate_ids": pending, "identities": [identities[cid] for cid in pending],
                                        "storage": {cid: storage[cid] for cid in pending}, "native_batch": response})

        results = []
        for index, request in enumerate(requests):
            cid = ids[index]
            raw_path = checkpoint_root / (storage[cid] + ".raw.json")
            receipt_path = checkpoint_root / (storage[cid] + ".verified.json")
            identity = identities[cid]
            if is_symlink(raw_path) or is_symlink(receipt_path):
                raise ValueError("cash checkpoint is a symlink")
            if raw_path.exists():
                raw_bytes = io_read_bytes(raw_path)
                raw = json.loads(raw_bytes)
                if any(raw.get(k) != v for k, v in identity.items()):
                    raise ValueError("cash checkpoint identity differs")
                batch = raw.get("native_batch")
                raw_hash = hashlib.sha256(raw_bytes).hexdigest()
            else:
                batch = {"schema_version": "cash_engine_batch.v1", "executed_count": 1,
                         "source_content_hash": source_hash, "cash_results": [received[cid]]}
                raw_hash = atomic_create(raw_path, {**identity, "native_batch": batch})
            if cid in received and index_native_batch(batch, [cid])[cid] != received[cid]:
                raise ValueError("cash checkpoint candidate differs from original native batch")
            if not isinstance(batch, dict):
                raise ValueError("cash checkpoint native response missing")
            summaries = batch.get("cash_results")
            if (batch.get("schema_version") != "cash_engine_batch.v1" or batch.get("executed_count") != 1
                    or batch.get("source_content_hash") != source_hash or not isinstance(summaries, list) or len(summaries) != 1):
                raise ValueError("cash checkpoint native response differs")
            summary = summaries[0]
            if not isinstance(summary, dict):
                raise ValueError("cash checkpoint native summary missing")
            native_validation, performance = summary.get("cash_native_validation"), summary.get("cash_performance")
            if (not isinstance(native_validation, dict) or native_validation.get("status") != "valid"
                    or not isinstance(performance, dict) or performance.get("candidate_id") != cid
                    or performance.get("request_hash") != request["request_hash"]
                    or performance.get("source_bundle_id") != source_id or performance.get("source_content_hash") != source_hash
                    or performance.get("result_hash") != native_validation.get("result_hash")):
                raise ValueError("cash checkpoint native validation identity differs")
            hashes = artifact_hashes(summary)
            if receipt_path.exists():
                receipt = json.loads(io_read_bytes(receipt_path))
                if receipt != {**identity, "raw_sha256": raw_hash, "artifact_hashes": hashes}:
                    raise ValueError("cash checkpoint verification receipt differs")
            else:
                self._cash_checkpoint_validate_summary(summary=summary, request=request, market_data_bundle=market_data_bundle,
                                                       output_root=output_root, storage_id=storage[cid])
                atomic_create(receipt_path, {**identity, "raw_sha256": raw_hash, "artifact_hashes": hashes})
            results.append(summary)
            if progress_callback:
                progress_callback({"phase": "cash_checkpoint_verified", "candidate_completed": len(ids),
                                   "checkpoint_completed": index + 1, "candidate_total": len(ids), "candidate_id": cid})
        return results

    def _cash_matrix_result_projection(
        self,
        *,
        market_data_bundle,
        engine_request,
        strategy_config,
        requests,
        summaries,
        export_config,
        replay
    ):
        """Project saved validated native summaries without invoking finance."""
        if len(requests) != len(summaries) or not requests:
            raise ValueError(
                "cash projection requires an exact nonempty native candidate set"
            )
        children = [
            self._run_cash_ledger_only_v3(
                market_data_bundle=market_data_bundle,
                engine_request=request,
                strategy_config=strategy_run_from_engine_request(request),
                export_config=export_config,
                native_summary=summary,
            )
            for request, summary in zip(requests, summaries, strict=True)
        ]
        guard = engine_request["workflow"]["combo_guard"]
        counts = {
            "domain_count": guard["domain_count"],
            "selected_count": len(requests),
            "executed_count": len(children),
        }
        rows = [
            dict(
                child["cash_performance"]["metrics"],
                strategy_id=child["Backtest_id"],
                backtest_id=child["Backtest_id"],
                result_type="cash_spot",
                label=child["Backtest_id"],
                detail_available=True,
                result_materialization="full",
                semantic_combo=request["workflow"]["resolved_parameters"],
            )
            for child, request in zip(children, requests, strict=True)
        ]
        payload = (
            dict(children[0])
            if len(children) == 1
            else {
                "success": True,
                "result_type": "cash_spot_matrix",
                "strategy_mode": "cash_ledger_only",
                "exported_files": [
                    path for child in children for path in child.get("exported_files", [])
                ],
                "config": strategy_config,
                "export_config": export_config,
                "Backtest_id": engine_request["strategy"]["strategy_id"],
                "resolved_engine_mode": "rust_cash_ledger_v230",
                "results": [],
                "portfolio_results": [],
            }
        )
        payload.update(
            cash_matrix_results=children,
            cash_engine_requests=requests,
            execution_counts=counts,
            portfolio_matrix_summary={
                "schema_version": "portfolio_matrix_summary.v1",
                "rows": rows,
                "row_count": len(rows),
                "variant_count": len(rows),
                **counts,
            },
        )
        payload["replay_inputs"] = replay
        payload["exported_files"] = list(
            dict.fromkeys(
                [*payload.get("exported_files", []), replay["request_collection_path"]]
            )
        )
        return payload

    def _run_cash_ledger_only_v3(
        self,
        *,
        market_data_bundle: MarketDataBundleV3,
        engine_request: Dict[str, Any],
        strategy_config: Dict[str, Any],
        export_config: Dict[str, Any],
        native_summary: Optional[Dict[str, Any]] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Dict[str, Any]:
        strategy = _dict_or_empty(engine_request.get("strategy"))
        data_requirements = _dict_or_empty(engine_request.get("data_requirements"))
        candidate_id = validate_canonical_candidate_id(strategy.get("strategy_id"))
        storage_run_id = artifact_run_id_from_canonical_id(candidate_id)
        direct_artifacts_enabled, output_dir_raw = self._direct_artifacts_request(
            export_config
        )
        temporary_output = ""
        if not direct_artifacts_enabled:
            temporary_output = tempfile.mkdtemp(prefix="lo2cin4bt-cash-ledger-")
            output_dir_raw = temporary_output
        output_root = Path(str(output_dir_raw)).resolve()
        from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

        try:
            single_native_started = time.perf_counter() if os.environ.get("LO2CIN4BT_WFA_TASK_TIMING") == "1" and native_summary is None else None
            summary = native_summary if native_summary is not None else _ENGINE_SERVICE_CLIENT.execute_engine_request(
                engine_request,
                market_data_bundle.read_manifest(),
                market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
                timeout=self._positive_int(
                    _dict_or_empty(engine_request["simulation"].get("fill_model")).get("rust_timeout_seconds")
                ),
                idle_heartbeat_timeout=max(
                    STALL_HEARTBEAT_TIMEOUT_SECONDS,
                    self._positive_int(
                        _dict_or_empty(engine_request["simulation"].get("fill_model")).get("rust_timeout_seconds")
                    ) or STALL_HEARTBEAT_TIMEOUT_SECONDS,
                ),
                artifact_output_dir=str(output_root),
                artifact_run_id=storage_run_id,
                progress_callback=progress_callback,
            )
            if single_native_started is not None:
                self.logger.info("WFA_TASK_TIMING phase=cash_native_single scope=%s seconds=%.6f", _dict_or_empty(engine_request.get("workflow")).get("run_scope"), time.perf_counter() - single_native_started)
            raw_result = _dict_or_empty(summary.get("cash_ledger_result"))
            if not raw_result:
                raise RuntimeError(
                    "cash_ledger_result_missing: Rust did not return cash_ledger_result.v1"
                )
            result = CashLedgerOnlyResult.from_rust_result(
                raw_result, expected_candidate_id=candidate_id
            )
            self._verify_cash_ledger_artifacts(
                result=result,
                output_root=output_root,
                expected_run_id=storage_run_id,
            )
            raw_valuation = _dict_or_empty(summary.get("cash_valuation_result"))
            capability = _dict_or_empty(
                _dict_or_empty(engine_request.get("simulation")).get(
                    "cash_quantity_capability"
                )
            )
            valuation_result: Optional[CashValuationResult] = None
            if (
                capability.get("schema_version") in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}
                and (result.status == "filled" or (result.status == "no_trade" and result.schema_version == "cash_ledger_result.v2"))
            ):
                if not raw_valuation:
                    raise RuntimeError(
                        "cash_valuation_result_missing: Rust did not return cash_valuation_result.v1"
                    )
                valuation_result = CashValuationResult.from_rust_result(
                    raw_valuation,
                    expected_candidate_id=candidate_id,
                    expected_request_id=str(engine_request.get("request_id") or ""),
                    expected_request_hash=str(engine_request.get("request_hash") or ""),
                    expected_source_bundle_id=market_data_bundle.bundle_id,
                    expected_source_content_hash=str(
                        market_data_bundle.read_manifest().get("seal", {}).get("content_hash")
                        or ""
                    ),
                )
                self._verify_cash_valuation_artifacts(
                    result=valuation_result,
                    output_root=output_root,
                    expected_run_id=storage_run_id,
                )
            elif (
                capability.get("schema_version") in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}
                and result.status == "no_trade"
                and _dict_or_empty(summary.get("cash_runtime")).get("status")
                == "no_trade"
                and _dict_or_empty(summary.get("cash_runtime")).get("reason")
                == "no_entry_signal"
                and self._cash_v3_nonzero_target(engine_request)
            ):
                if not raw_valuation:
                    raise RuntimeError(
                        "cash_valuation_result_missing: supported no-entry result lacks cash_valuation_result.v1"
                    )
                valuation_result = CashValuationResult.from_rust_result(
                    raw_valuation,
                    expected_candidate_id=candidate_id,
                    expected_request_id=str(engine_request.get("request_id") or ""),
                    expected_request_hash=str(engine_request.get("request_hash") or ""),
                    expected_source_bundle_id=market_data_bundle.bundle_id,
                    expected_source_content_hash=str(
                        market_data_bundle.read_manifest().get("seal", {}).get("content_hash")
                        or ""
                    ),
                )
                window = _dict_or_empty(
                    _dict_or_empty(engine_request.get("workflow")).get("window")
                )
                score_start = str(window.get("start") or "")
                score_end = str(window.get("end") or "")
                if (
                    not score_start
                    or not score_end
                    or valuation_result.window_start != score_start
                    or valuation_result.window_end != score_end
                ):
                    raise RuntimeError(
                        "cash_valuation_result_invalid: no-entry valuation window differs from the score window"
                    )
                sessions = market_data_bundle.load_execution_timeline()[
                    "session_label"
                ].astype(str)
                expected_marks = int(
                    sessions.loc[sessions.between(score_start, score_end, inclusive="both")]
                    .drop_duplicates()
                    .shape[0]
                )
                if (
                    valuation_result.nav_status != "available"
                    or not valuation_result.series_complete
                    or valuation_result.terminal_position_open
                    or result.cash_atoms != result.starting_cash_atoms
                    or result.position_quantity_atoms != "0"
                    or result.position_basis_atoms != "0"
                    or valuation_result.final_nav_atoms != result.starting_cash_atoms
                    or int(valuation_result.expected_mark_count) != expected_marks
                    or int(valuation_result.observed_mark_count) != expected_marks
                ):
                    raise RuntimeError(
                        "cash_valuation_result_invalid: no-entry flat NAV series is incomplete or unsupported"
                    )
                self._verify_cash_valuation_artifacts(
                    result=valuation_result,
                    output_root=output_root,
                    expected_run_id=storage_run_id,
                )
            elif raw_valuation:
                raise RuntimeError(
                    "cash_valuation_result_invalid: NAV series is unsupported for this cash result"
                )
            if result.request_id != str(engine_request.get("request_id") or ""):
                raise RuntimeError("cash_ledger_identity_mismatch: request ID differs")
            if result.request_hash != str(engine_request.get("request_hash") or ""):
                raise RuntimeError("cash_ledger_identity_mismatch: request hash differs")
            if result.source_bundle_id != market_data_bundle.bundle_id:
                raise RuntimeError("cash_ledger_identity_mismatch: bundle ID differs")
            if result.source_content_hash != str(
                market_data_bundle.read_manifest().get("seal", {}).get("content_hash")
                or ""
            ):
                raise RuntimeError("cash_ledger_identity_mismatch: bundle seal differs")
            backtest_result = {
                "success": True,
                "strategy_mode": "cash_ledger_only",
                "result_type": "cash_ledger_only",
                "cash_ledger_result": result,
                "results": [],
                "portfolio_result": None,
                "portfolio_results": [],
                "data_shape": (0, 0),
                "config": strategy_config,
                "trading_params": {},
                "predictor_column": None,
                "symbol": str((data_requirements.get("symbols") or [""])[0]),
                "predictor_file_name": None,
                "execution_stream_id": _dict_or_empty(strategy.get("stream_binding")).get(
                    "execution_stream_id"
                ),
                "export_config": export_config,
                "Backtest_id": candidate_id,
                "requested_engine_mode": str(engine_request.get("schema_version") or ""),
                "resolved_engine_mode": "rust_cash_ledger_v230",
                "sequential_requirements": ["cash_ledger_only"],
                "engine_capabilities": self._capabilities(
                    symbol_count=len(data_requirements.get("symbols") or [])
                ),
                "execution_plan": self._execution_plan(strategy_config),
                "engine_request_id": result.request_id,
                "engine_request_hash": result.request_hash,
                "market_data_bundle_id": result.source_bundle_id,
                "exported_files": [],
            }
            for field in ("execution_identity", "effective_scoring_context.v1", "projection_admission", "score_grid"):
                if field in summary:
                    backtest_result[field] = summary[field]
            if valuation_result is not None:
                backtest_result["cash_valuation_result"] = valuation_result
                backtest_result["_market_data_bundle_hash"] = result.source_content_hash
                terminal_decision = _dict_or_empty(summary.get("cash_runtime")).get("terminal_decision")
                if isinstance(terminal_decision, dict):
                    backtest_result["_cash_terminal_decision"] = copy.deepcopy(terminal_decision)
                if result.status == "no_trade":
                    backtest_result["_cash_runtime_reason"] = _dict_or_empty(
                        summary.get("cash_runtime")
                    ).get("reason")
            if isinstance(summary.get("cash_performance"), dict):
                backtest_result["cash_performance"] = summary["cash_performance"]
                backtest_result["cash_native_validation"] = summary.get("cash_native_validation")
                backtest_result["exported_files"].extend([
                    summary["cash_performance"]["metrics"]["Native_result_path"],
                    summary["cash_performance"]["equity_curve"]["path"],
                ])
            return backtest_result
        except BaseException:
            if temporary_output:
                shutil.rmtree(temporary_output, ignore_errors=True)
            raise

    @staticmethod
    def _cash_v3_nonzero_target(engine_request: Dict[str, Any]) -> bool:
        strategy = _dict_or_empty(engine_request.get("strategy"))
        decision_plan = _dict_or_empty(strategy.get("decision_plan"))
        signals = _dict_or_empty(decision_plan.get("signals"))
        target = signals.get("target_weight")
        position = _dict_or_empty(signals.get("position_decision"))
        if position.get("kind") == "long_flat":
            target = _dict_or_empty(decision_plan.get("allocation")).get("long_weight")
        return isinstance(target, (int, float)) and not isinstance(target, bool) and target == 1

    @staticmethod
    def _verify_cash_ledger_artifacts(
        *,
        result: CashLedgerOnlyResult,
        output_root: Path,
        expected_run_id: str,
    ) -> None:
        if result.status == "no_trade" and result.schema_version != "cash_ledger_result.v2":
            if not result.artifacts:
                return
            if not {"financial_events", "fill_lineage", "execution_projection"}.issubset(result.artifacts):
                raise RuntimeError("cash_ledger_artifact_invalid: no-trade full evidence is incomplete")
        required = {
            "financial_events": "cash_financial_events.v1",
            "fill_lineage": "cash_fill_lineage.v1",
        }
        if "execution_projection" in result.artifacts:
            required["execution_projection"] = "cash_execution_projection.v1"
        for key, schema in required.items():
            artifact = result.artifacts.get(key)
            if not isinstance(artifact, dict) or artifact.get("schema_version") != schema:
                raise RuntimeError(f"cash_ledger_artifact_invalid: {key} schema differs")
            raw_path = str(artifact.get("path") or "").strip()
            path = Path(raw_path).resolve()
            if not path.is_relative_to(output_root) or not io_is_file(path):
                raise RuntimeError(f"cash_ledger_artifact_invalid: {key} path is unavailable")
            digest = hashlib.sha256(io_read_bytes(path)).hexdigest()
            if digest != str(artifact.get("sha256") or ""):
                raise RuntimeError(f"cash_ledger_artifact_invalid: {key} hash differs")
            if key in {"fill_lineage", "execution_projection"}:
                manifest_path = Path(str(artifact.get("manifest_path") or "")).resolve()
                if not manifest_path.is_relative_to(output_root) or not io_is_file(manifest_path):
                    raise RuntimeError("cash_ledger_artifact_invalid: lineage manifest is unavailable")
                manifest_bytes = io_read_bytes(manifest_path)
                if hashlib.sha256(manifest_bytes).hexdigest() != str(
                    artifact.get("manifest_sha256") or ""
                ):
                    raise RuntimeError("cash_ledger_artifact_invalid: lineage manifest hash differs")
                manifest = json.loads(manifest_bytes)
                if key == "execution_projection" and getattr(result, "trade_summary", None) is not None and manifest.get("trade_summary") != result.trade_summary:
                    raise RuntimeError("cash_ledger_artifact_invalid: trade summary differs from projection manifest")
                if (
                    manifest.get("schema_version") != schema
                    or manifest.get("run_id") != expected_run_id
                    or manifest.get("candidate_id") != result.strategy_id
                    or manifest.get("input_key") != result.source_content_hash
                    or manifest.get("financial_artifact_sha256")
                    != result.artifacts["financial_events"].get("sha256")
                ):
                    raise RuntimeError("cash_ledger_artifact_invalid: lineage provenance differs")
        if result.status == "no_trade":
            lineage = result.artifacts["fill_lineage"]
            projection = result.artifacts["execution_projection"]
            if int(lineage.get("row_count", -1)) != 0 or len(pd.read_parquet(io_path(lineage["path"]))) != 0:
                raise RuntimeError("cash_ledger_artifact_invalid: no-trade lineage is not empty")
            frame = pd.read_parquet(io_path(projection["path"]), columns=["record_kind"])
            forbidden = ["order", "fill"] if result.schema_version != "cash_ledger_result.v2" else ["fill"]
            if frame["record_kind"].isin(forbidden).any():
                message = "orders or fills" if result.schema_version != "cash_ledger_result.v2" else "fills"
                raise RuntimeError(f"cash_ledger_artifact_invalid: no-trade projection contains {message}")

    @staticmethod
    def _verify_cash_valuation_artifacts(
        *,
        result: CashValuationResult,
        output_root: Path,
        expected_run_id: str,
    ) -> None:
        artifact = result.artifacts["valuation_series"]
        path = Path(str(artifact["path"])).resolve()
        manifest_path = Path(str(artifact["manifest_path"])).resolve()
        if (
            not path.is_relative_to(output_root)
            or not io_is_file(path)
            or not manifest_path.is_relative_to(output_root)
            or not io_is_file(manifest_path)
        ):
            raise RuntimeError("cash_valuation_artifact_invalid: series path is unavailable")
        digest = hashlib.sha256(io_read_bytes(path)).hexdigest()
        if digest != artifact["sha256"]:
            raise RuntimeError("cash_valuation_artifact_invalid: series hash differs")
        manifest_bytes = io_read_bytes(manifest_path)
        manifest_digest = hashlib.sha256(manifest_bytes).hexdigest()
        if manifest_digest != artifact["manifest_sha256"]:
            raise RuntimeError("cash_valuation_artifact_invalid: manifest hash differs")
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
            "observed_mark_count": int(result.observed_mark_count),
            "row_count": int(result.observed_mark_count),
            "artifact_file_sha256": digest,
        }
        if any(manifest.get(key) != value for key, value in expected_manifest.items()):
            raise RuntimeError("cash_valuation_artifact_invalid: manifest provenance differs")

        try:
            frame = pd.read_parquet(io_path(path))
        except Exception as exc:
            raise RuntimeError("cash_valuation_artifact_invalid: series cannot be read") from exc
        if len(frame.index) != int(result.observed_mark_count):
            raise RuntimeError("cash_valuation_artifact_invalid: series row count differs")
        required_columns = {
            "stable_mark_event_id",
            "source_row_id",
            "source_identity",
            "event_time_ns",
            "available_time_ns",
            "sequence_decimal",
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
        if not required_columns.issubset(frame.columns):
            raise RuntimeError("cash_valuation_artifact_invalid: series columns differ")
        if frame["stable_mark_event_id"].duplicated().any():
            raise RuntimeError("cash_valuation_artifact_invalid: duplicate mark event identity")
        if frame[["source_row_id", "source_identity"]].isna().any().any():
            raise RuntimeError("cash_valuation_artifact_invalid: sealed source identity is missing")

        def integer_atom(row: Any, key: str) -> int:
            value = row[key]
            if not isinstance(value, str) or not value.lstrip("-").isdigit():
                raise RuntimeError(
                    f"cash_valuation_artifact_invalid: {key} is not an exact integer string"
                )
            return int(value)

        for row in frame.to_dict(orient="records"):
            if row.get("account_scope") == "shared_candidate_wallet":
                from runtime_contracts.cash_portfolio_projection import validate_portfolio_row
                validate_portfolio_row(row, result.currency,signed=result.valuation_model_id=="sealed_raw_common_close_shared_stock_margin_r2")
                continue
            if not row["stable_mark_event_id"] or not row["source_row_id"] or not row["source_identity"]:
                raise RuntimeError("cash_valuation_artifact_invalid: source identity is empty")
            mark = integer_atom(row, "mark_price_atoms")
            cash = integer_atom(row, "cash_atoms")
            quantity = integer_atom(row, "position_quantity_atoms")
            basis = integer_atom(row, "position_basis_atoms")
            entry_fee_pool = integer_atom(row, "entry_fee_pool_atoms")
            market_value = integer_atom(row, "market_value_atoms")
            unrealized = integer_atom(row, "unrealized_atoms")
            nav = integer_atom(row, "nav_atoms")
            receivable = integer_atom(row, "receivable_atoms") if "receivable_atoms" in row else 0
            if receivable < 0:
                raise RuntimeError("cash_valuation_artifact_invalid: negative receivable")
            flat_identity = (
                quantity == 0
                and basis == 0
                and entry_fee_pool == 0
                and market_value == 0
                and unrealized == 0
                and nav == cash + receivable
            )
            invested_identity = (
                quantity > 0
                and quantity * mark == market_value
                and market_value - (basis + entry_fee_pool) == unrealized
                and cash + market_value + receivable == nav
            )
            if (
                mark <= 0
                or not (flat_identity or invested_identity)
                or row["currency"] != result.currency
            ):
                raise RuntimeError("cash_valuation_artifact_invalid: exact accounting identity differs")
        if result.nav_status == "available":
            if not frame.index.size or integer_atom(frame.iloc[-1], "nav_atoms") != int(result.final_nav_atoms):
                raise RuntimeError("cash_valuation_artifact_invalid: final NAV differs from final series row")

    def _run_engine_request(
        self,
        *,
        market_data: Dict[str, pd.DataFrame],
        market_data_bundle: MarketDataBundleV3,
        engine_request: Dict[str, Any],
        strategy_config: Dict[str, Any],
        config_file_path: Optional[str],
        export_config: Dict[str, Any],
        progress_callback: Optional[Callable[[Dict[str, Any]], None]],
        evaluation_interval: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        strategy = _dict_or_empty(engine_request.get("strategy"))
        workflow = _dict_or_empty(engine_request.get("workflow"))
        data_requirements = _dict_or_empty(engine_request.get("data_requirements"))
        strategy_id = validate_canonical_candidate_id(strategy.get("strategy_id"))
        execution_plan = self._execution_plan(strategy_config)
        portfolio_config = self._portfolio_config_from_normalized(strategy_config)
        portfolio_config["execution_plan"] = copy.deepcopy(execution_plan)

        cache_dir = None
        if self.path_resolver is not None:
            cache_config = (
                portfolio_config.get("indicator_cache")
                or portfolio_config.get("feature_cache")
                or {}
            )
            cache_dir = self.path_resolver(
                (cache_config.get("path") if isinstance(cache_config, dict) else None),
                config_file_path if isinstance(config_file_path, str) else None,
            )

        variants = self._portfolio_variants_for_workflow(
            portfolio_config=portfolio_config,
            raw_config=strategy_config,
        )
        portfolio_config["workload_plan"] = self._build_workload_plan(
            variants=variants,
            market_data=market_data,
            engine_request=engine_request,
            portfolio_config=portfolio_config,
            result_materialization="full",
        )
        # run() owns this projected frame dictionary. Native execution consumes
        # the sealed bundle; all later routes receive the complete workload plan.
        market_data.clear()
        portfolio_results, exported_files, portfolio_matrix_summary = (
            self._run_portfolio_variant_batch(
                variants=variants,
                market_data=market_data,
                market_data_bundle=market_data_bundle,
                engine_request=engine_request,
                export_config=export_config,
                run_id_base=strategy_id,
                cache_dir=cache_dir,
                portfolio_config=portfolio_config,
                progress_callback=progress_callback,
            )
        )
        if not portfolio_results and not int(
            portfolio_matrix_summary.get("row_count") or 0
        ):
            raise ValueError("multi_asset_portfolio produced no portfolio variants")
        result = portfolio_results[0] if portfolio_results else None

        return {
            "success": True,
            "strategy_mode": "multi_asset_portfolio",
            "results": [],
            "portfolio_result": result,
            "portfolio_results": portfolio_results,
            "data_shape": result.equity_curve.shape if result is not None else (0, 0),
            "config": portfolio_config,
            "trading_params": {},
            "predictor_column": None,
            "symbol": "PORTFOLIO",
            "predictor_file_name": None,
            "execution_stream_id": _dict_or_empty(engine_request.get("strategy"))
            .get("stream_binding", {})
            .get("execution_stream_id"),
            "export_config": export_config,
            "Backtest_id": strategy_id,
            "requested_engine_mode": str(engine_request.get("schema_version") or ""),
            "resolved_engine_mode": "unified_vector_hybrid",
            "sequential_requirements": ["portfolio_accounting"],
            "engine_capabilities": self._capabilities(
                symbol_count=len(data_requirements.get("symbols") or [])
            ),
            "execution_plan": execution_plan,
            "engine_request_id": str(engine_request.get("request_id") or ""),
            "engine_request_hash": str(engine_request.get("request_hash") or ""),
            "market_data_bundle_id": market_data_bundle.bundle_id,
            "market_data_bundle_hash": market_data_bundle.content_hash,
            "market_data_bundle_manifest": str(market_data_bundle.manifest_path),
            "run_scope": str(workflow.get("run_scope") or ""),
            "exported_files": exported_files,
            "portfolio_matrix_summary": portfolio_matrix_summary,
            "evaluation_interval": dict(evaluation_interval or {}),
            # Preserve the exact configs used for execution outside the bounded
            # UI summary. The app publishes them once in its canonical bundle.
            "resolved_candidate_configs": {
                self._required_config_candidate_id(variant["config"]): copy.deepcopy(
                    variant["config"]
                )
                for variant in variants
            },
        }


    def _export_portfolio_result_bundle(
        self,
        *,
        results: List[MultiAssetBacktestResult],
        export_config: Dict[str, Any],
        run_id: str,
    ) -> List[str]:
        output_dir = (
            export_config.get("output_dir") if isinstance(export_config, dict) else None
        )
        return MultiAssetPortfolioBundleExporterBacktester(
            results=results,
            output_dir=output_dir,
            run_id=run_id,
        ).export()

    def _run_portfolio_variant_batch(
        self,
        *,
        variants: List[Dict[str, Any]],
        market_data: Dict[str, pd.DataFrame],
        export_config: Dict[str, Any],
        run_id_base: str,
        cache_dir: Optional[Path],
        portfolio_config: Dict[str, Any],
        market_data_bundle: Optional[MarketDataBundleV3] = None,
        engine_request: Optional[Dict[str, Any]] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> tuple[List[MultiAssetBacktestResult], List[str], Dict[str, Any]]:
        if not variants:
            return [], [], self._empty_portfolio_matrix_summary()
        self._last_shared_artifact_metadata = None
        retention_limit = self._matrix_result_retention_limit(
            variants=variants,
            portfolio_config=portfolio_config,
        )
        rust_export_config = dict(export_config)
        direct_artifacts_enabled, _ = self._direct_artifacts_request(
            rust_export_config
        )
        matrix_result_materialization = self._select_result_materialization(
            engine_request=engine_request,
            market_data_bundle=market_data_bundle,
            candidate_count=len(variants),
            direct_artifacts_enabled=direct_artifacts_enabled,
        )
        if matrix_result_materialization != "summary_only":
            # Without managed, indexed artifacts, every full result is source
            # evidence. A UI retention preference must not discard it.
            retention_limit = None
        # Summary-only matrix runs still retain every candidate's complete Rust
        # artifact.  Retention controls the in-memory replay set; it must not
        # remove the managed artifact root required by the lazy detail API.

        chunk_size = self._matrix_rust_batch_chunk_size(
            variants=variants,
            portfolio_config=portfolio_config,
        )
        rust_full_batch: (
            tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]]]
            | tuple[
                List[MultiAssetBacktestResult],
                List[Dict[str, Any]],
                List[str],
            ]
            | None
        )
        if (
            retention_limit is not None
            and retention_limit < len(variants)
            and chunk_size < len(variants)
            and not bool(str(rust_export_config.get("output_dir") or "").strip())
        ):
            workload_plan = _dict_or_empty(portfolio_config.get("workload_plan"))
            rust_full_batch = self._try_run_retained_portfolio_rust_batches(
                variants=variants,
                market_data=market_data,
                market_data_bundle=market_data_bundle,
                engine_request=engine_request,
                portfolio_config=portfolio_config,
                cache_dir=cache_dir,
                export_config=rust_export_config,
                run_id_base=run_id_base,
                retention_limit=retention_limit,
                chunk_size=chunk_size,
                workload_plan=workload_plan,
                progress_callback=progress_callback,
            )
        else:
            workload_plan = _dict_or_empty(portfolio_config.get("workload_plan"))
            rust_full_batch = self._try_run_portfolio_rust_batch(
                variants=variants,
                market_data=market_data,
                market_data_bundle=market_data_bundle,
                engine_request=engine_request,
                portfolio_config=portfolio_config,
                cache_dir=cache_dir,
                export_config=rust_export_config,
                run_id_base=run_id_base,
                workload_plan=workload_plan,
                progress_callback=progress_callback,
                result_materialization=matrix_result_materialization,
            )
        if rust_full_batch is not None:
            rust_portfolio_results, rust_matrix_rows, direct_exported_files = (
                self._normalize_rust_batch_result(rust_full_batch)
            )
            rust_portfolio_results, rust_matrix_rows = (
                self._apply_matrix_result_retention(
                    results=rust_portfolio_results,
                    rows=rust_matrix_rows,
                    retention_limit=retention_limit,
                )
            )
            if direct_exported_files:
                rust_exported_files = direct_exported_files
            elif rust_portfolio_results:
                rust_exported_files = self._export_portfolio_result_bundle(
                    results=rust_portfolio_results,
                    export_config=export_config,
                    run_id=str(run_id_base or "portfolio_matrix"),
                )
            else:
                rust_exported_files = []
            self.logger.info(
                "Rust full portfolio matrix bundle exported: %s variants, %s files",
                len(rust_portfolio_results),
                len(rust_exported_files),
            )
            matrix_summary = self._portfolio_matrix_summary(
                rows=rust_matrix_rows,
                variant_count=len(variants),
                retained_result_count=len(rust_portfolio_results),
                compact_result_count=max(
                    0, len(rust_matrix_rows) - len(rust_portfolio_results)
                ),
                workload_plan=workload_plan,
            )
            if self._last_shared_artifact_metadata is not None:
                matrix_summary["shared_artifact_metadata"] = copy.deepcopy(
                    self._last_shared_artifact_metadata
                )
            return rust_portfolio_results, rust_exported_files, matrix_summary

        mode = str(
            portfolio_config.get("strategy_mode_id")
            or portfolio_config.get("mode")
            or "portfolio"
        )
        raise RuntimeError(
            "unsupported_engine_request_shape: "
            f"Rust did not return an artifact bundle for {mode}. "
            "The production runner has no Python engine fallback."
        )

    def _try_run_retained_portfolio_rust_batches(
        self,
        *,
        variants: List[Dict[str, Any]],
        market_data: Dict[str, pd.DataFrame],
        market_data_bundle: Optional[MarketDataBundleV3],
        engine_request: Optional[Dict[str, Any]],
        portfolio_config: Dict[str, Any],
        cache_dir: Optional[Path],
        export_config: Dict[str, Any],
        run_id_base: str,
        retention_limit: int,
        chunk_size: int,
        workload_plan: Optional[Dict[str, Any]] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        """Evaluate every candidate in bounded Rust batches, then replay retained winners.

        The first pass keeps compact rows for the complete matrix and releases each
        chunk's full timelines before the next chunk.  The second pass materializes
        only the globally retained candidates.  Both passes use the same mandatory
        Rust EngineRequest route.
        """

        rows: List[Dict[str, Any]] = []
        for chunk_index, start in enumerate(range(0, len(variants), chunk_size)):
            chunk = variants[start : start + chunk_size]
            batch = self._try_run_portfolio_rust_batch(
                variants=chunk,
                market_data=market_data,
                market_data_bundle=market_data_bundle,
                engine_request=engine_request,
                portfolio_config=portfolio_config,
                cache_dir=cache_dir,
                export_config=export_config,
                run_id_base=f"{run_id_base}_summary_{chunk_index + 1:03d}",
                result_materialization="summary_only",
                workload_plan=workload_plan,
                progress_callback=progress_callback,
            )
            if batch is None:
                return None
            chunk_results, chunk_rows, _ = self._normalize_rust_batch_result(batch)
            if chunk_results or len(chunk_rows) != len(chunk):
                raise RuntimeError(
                    "Rust retained matrix summary batch returned incomplete candidate coverage"
                )
            rows.extend(chunk_rows)
            del chunk_results

        retained_ids = self._retained_matrix_strategy_ids(
            rows=rows,
            retention_limit=retention_limit,
        )
        retained_variants = [
            variant
            for variant in variants
            if self._required_config_candidate_id(_dict_or_empty(variant.get("config")))
            in retained_ids
        ]
        if not retained_variants:
            return [], rows, []
        retained_batch = self._try_run_portfolio_rust_batch(
            variants=retained_variants,
            market_data=market_data,
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            portfolio_config=portfolio_config,
            cache_dir=cache_dir,
            export_config=export_config,
            run_id_base=f"{run_id_base}_retained",
            result_materialization="full",
            workload_plan=workload_plan,
            progress_callback=progress_callback,
        )
        if retained_batch is None:
            return None
        retained_results, _, _ = self._normalize_rust_batch_result(retained_batch)
        if len(retained_results) != len(retained_variants):
            raise RuntimeError(
                "Rust retained matrix replay returned incomplete candidate coverage"
            )
        return retained_results, rows, []

    @staticmethod
    def _validate_cash_v3_sidecar(
        engine_request: Dict[str, Any], manifest: Dict[str, Any]
    ) -> None:
        simulation = _dict_or_empty(engine_request.get("simulation"))
        capability = _dict_or_empty(simulation.get("cash_quantity_capability"))
        if capability.get("schema_version") not in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}:
            return
        tables = _dict_or_empty(manifest.get("tables"))
        evidence = _dict_or_empty(tables.get("cash_execution_evidence"))
        if evidence.get("role") not in {
            "cash_execution_evidence_v2",
            "cash_execution_evidence_v3",
        }:
            raise ExecutionCapabilityPreflightError(
                "cash_v3_sidecar_required",
                "cash_quantity_execution.v3 requires cash_execution_evidence with a sealed v2 dual-price role",
                details={
                    "required_table": "cash_execution_evidence",
                    "required_role": [
                        "cash_execution_evidence_v2",
                        "cash_execution_evidence_v3",
                    ],
                    "actual_role": evidence.get("role"),
                },
            )

    @staticmethod
    def _normalize_rust_batch_result(
        batch: Any,
    ) -> tuple[
        List[MultiAssetBacktestResult],
        List[Dict[str, Any]],
        List[str],
    ]:
        if isinstance(batch, tuple) and len(batch) == 3:
            results, rows, exported_files = batch
            return list(results), list(rows), list(exported_files or [])
        results, rows = batch
        return list(results), list(rows), []

    def try_run_rust_matrix_batch(
        self,
        *,
        variants: List[Dict[str, Any]],
        market_data: Dict[str, pd.DataFrame],
        market_data_bundle: Optional[MarketDataBundleV3] = None,
        engine_request: Optional[Dict[str, Any]] = None,
        portfolio_config: Dict[str, Any],
        cache_dir: Optional[Path],
        export_config: Optional[Dict[str, Any]] = None,
        run_id_base: str = "portfolio_matrix",
        result_materialization: str = "full",
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        if (engine_request is not None and "perpetual_execution_spec" in engine_request.get("simulation", {})
                and engine_request.get("workflow", {}).get("workflow_id") in {"walk_forward_analysis", "rolling_validation"}):
            return self._try_run_perpetual_validation_batch(
                variants=variants, market_data_bundle=market_data_bundle,
                engine_request=engine_request, export_config=export_config,
                run_id_base=run_id_base, result_materialization=result_materialization,
                **({"progress_callback": progress_callback} if progress_callback else {}))
        if (engine_request is not None
                and "cash_quantity_capability" in engine_request.get("simulation", {})
                and engine_request.get("workflow", {}).get("workflow_id") in {"walk_forward_analysis", "rolling_validation"}):
            return self._try_run_cash_validation_batch(
                variants=variants, market_data_bundle=market_data_bundle,
                engine_request=engine_request, export_config=export_config,
                result_materialization=result_materialization)
        batch = self._try_run_portfolio_rust_batch(
            variants=variants,
            market_data=market_data,
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            portfolio_config=portfolio_config,
            cache_dir=cache_dir,
            export_config=export_config,
            run_id_base=run_id_base,
            result_materialization=result_materialization,
        )
        if batch is None:
            return None
        return self._normalize_rust_batch_result(batch)

    def _try_run_cash_validation_batch(
        self, *, variants, market_data_bundle, engine_request, export_config,
        result_materialization,
    ):
        """Persist and verify full native cash results for one validation chunk."""
        from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
        from metricstracker.MetricConfig_metricstracker import resolve_metric_config
        from metricstracker.MetricsArtifactWriter_metricstracker import export_cash_metrics_artifacts

        timing = os.environ.get("LO2CIN4BT_WFA_TASK_TIMING") == "1"
        prepare_started = time.perf_counter() if timing else 0.0
        workflow = engine_request.get("workflow", {})
        enabled, output = self._direct_artifacts_request(export_config)
        if (not variants or market_data_bundle is None or not enabled
                or workflow.get("workflow_id") not in {"walk_forward_analysis", "rolling_validation"}
                or workflow.get("run_scope") not in {"validation_train_window", "validation_test_window"}
                or result_materialization not in {"full", "summary_only"}):
            raise ValueError("cash validation requires canonical scope and managed artifacts")
        requests = self._resolved_engine_requests_for_variants(engine_request=engine_request, variants=variants)
        ids = [request["strategy"]["strategy_id"] for request in requests]
        if len(requests) != len(variants) or len(set(ids)) != len(ids):
            raise ValueError("cash validation candidate identity differs")
        root = Path(str(output)).resolve()
        root.mkdir(parents=True, exist_ok=True)
        replay = self._persist_replay_inputs(requests, market_data_bundle, root)
        storage = {candidate: artifact_run_id_from_canonical_id(candidate) for candidate in ids}
        if timing:
            self.logger.info("WFA_TASK_TIMING phase=cash_batch_preparation scope=%s candidates=%s seconds=%.6f", workflow.get("run_scope"), len(requests), time.perf_counter() - prepare_started)
        native_started = time.perf_counter() if timing else 0.0
        batch = _ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
            requests, market_data_bundle.read_manifest(),
            market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
            artifact_output_dir=str(root), candidate_artifact_run_ids=storage,
            result_materialization="full", timeout=None,
            idle_heartbeat_timeout=STALL_HEARTBEAT_TIMEOUT_SECONDS,
        )
        if timing:
            self.logger.info("WFA_TASK_TIMING phase=cash_native_batch scope=%s candidates=%s seconds=%.6f", workflow.get("run_scope"), len(requests), time.perf_counter() - native_started)
        projection_started = time.perf_counter() if timing else 0.0
        summaries = batch.get("cash_results")
        if (batch.get("schema_version") != "cash_engine_batch.v1"
                or not isinstance(summaries, list) or len(summaries) != len(requests)
                or batch.get("executed_count") != len(requests)
                or batch.get("source_content_hash") != market_data_bundle.content_hash):
            raise ValueError("cash validation native candidate count or source differs")
        strategy_config = strategy_run_from_engine_request(engine_request)
        projected = self._cash_matrix_result_projection(
            market_data_bundle=market_data_bundle, engine_request=engine_request,
            strategy_config=strategy_config, requests=requests, summaries=summaries,
            export_config=export_config, replay=replay,
        )
        if timing:
            self.logger.info("WFA_TASK_TIMING phase=cash_projection scope=%s candidates=%s seconds=%.6f", workflow.get("run_scope"), len(requests), time.perf_counter() - projection_started)
        metrics_started = time.perf_counter() if timing else 0.0
        children = projected["cash_matrix_results"]
        rows = projected["portfolio_matrix_summary"]["rows"]
        if len(children) != len(requests) or len(rows) != len(requests):
            raise ValueError("cash validation projection count differs")
        metric_config = resolve_metric_config(strategy_config.get("metricstracker"), source_config=strategy_config)
        exported = list(projected.get("exported_files") or [])
        for request, child, row in zip(requests, children, rows, strict=True):
            performance = child["cash_performance"]
            report = child["cash_native_validation"]
            if (child.get("Backtest_id") != request["strategy"]["strategy_id"]
                    or performance.get("candidate_id") != child["Backtest_id"]
                    or performance.get("request_hash") != request["request_hash"]
                    or performance.get("source_bundle_id") != market_data_bundle.bundle_id
                    or performance.get("source_content_hash") != market_data_bundle.content_hash
                    or report.get("status") != "valid" or report.get("errors")):
                raise ValueError("cash validation native performance identity differs")
            paths = export_cash_metrics_artifacts(
                performance, report, child["cash_valuation_result"],
                time_unit=metric_config["time_unit"], risk_free_rate=metric_config["risk_free_rate"],
            )
            child["metrics_artifacts"] = [paths["parquet_path"], paths["metadata_path"]]
            child["replay_inputs"] = copy.deepcopy(replay)
            candidate_root = Path(io_path(performance["equity_curve"]["path"])).resolve(strict=True).parent
            managed_io_root = Path(io_path(root)).resolve(strict=True)
            if not candidate_root.is_relative_to(managed_io_root):
                raise ValueError("cash WFA context candidate root escaped managed owner")
            ledger = child["cash_ledger_result"]
            valuation = child["cash_valuation_result"]
            context = {
                "schema_version": "cash_wfa_result_context.v1",
                "native_request": request,
                "cash_native_validation": report,
                "cash_ledger_result": asdict(ledger) if is_dataclass(ledger) else ledger,
                "cash_valuation_result": asdict(valuation) if is_dataclass(valuation) else valuation,
                "cash_performance": performance,
                "exported_files": list(child.get("exported_files") or []),
                "metrics_artifacts": child["metrics_artifacts"],
                "replay_inputs": child["replay_inputs"],
                "cash_runtime_reason": child.get("_cash_runtime_reason"),
                "cash_terminal_decision": child.get("_cash_terminal_decision"),
                "market_data_bundle_hash": child.get("_market_data_bundle_hash"),
            }
            context_path = root / candidate_root.relative_to(managed_io_root) / "cash_wfa_result_context.v1.json"
            with open(io_path(context_path), "x", encoding="utf-8") as stream:
                json.dump(context, stream, ensure_ascii=False, indent=2)
            child["exported_files"] = list(child.get("exported_files") or []) + [str(context_path)]
            exported.append(str(context_path))
            exported.extend(child["metrics_artifacts"])
            row["result_materialization"] = "full"
            row["_cash_native_performance"] = copy.deepcopy(performance)
            row["_cash_native_validation"] = copy.deepcopy(report)
            row["_cash_metrics_artifacts"] = list(child["metrics_artifacts"])
        if timing:
            self.logger.info("WFA_TASK_TIMING phase=cash_metrics_context scope=%s candidates=%s seconds=%.6f", workflow.get("run_scope"), len(requests), time.perf_counter() - metrics_started)
        return children, rows, list(dict.fromkeys(exported))

    def _try_run_perpetual_validation_batch(
        self, *, variants, market_data_bundle, engine_request, export_config,
        run_id_base, result_materialization, progress_callback=None,
    ):
        """Read verified native retention without manufacturing Full result objects."""
        from types import SimpleNamespace
        import pyarrow.parquet as pq  # type: ignore[import-untyped]  # Upstream lacks stubs/py.typed.
        from backtester.PerpetualResult_backtester import validated_batch_response, preserve_locator, matrix_row, publication_artifacts
        from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
        workflow = engine_request["workflow"]
        if (workflow["workflow_id"] not in {"walk_forward_analysis", "rolling_validation"}
                or workflow["run_scope"] not in {"validation_train_window", "validation_test_window"}
                or result_materialization not in {"full", "summary_only"} or market_data_bundle is None):
            raise ValueError("perpetual validation requires its canonical workflow/scope/retention")
        enabled, output = self._direct_artifacts_request(export_config)
        if not enabled:
            raise ValueError("perpetual validation requires persistent managed artifacts")
        root = Path(str(output)).resolve()
        Path(io_path(root)).mkdir(parents=True, exist_ok=True)
        requests = self._resolved_engine_requests_for_variants(engine_request=engine_request, variants=variants)
        run_id = artifact_run_id_from_canonical_id(run_id_base)
        manifest = market_data_bundle.read_manifest()
        envelope = _ENGINE_SERVICE_CLIENT.execute_engine_request_batch(requests, manifest,
            market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
            timeout=None, idle_heartbeat_timeout=STALL_HEARTBEAT_TIMEOUT_SECONDS,
            artifact_output_dir=str(root), artifact_run_id=run_id, result_materialization=result_materialization,
            progress_callback=progress_callback)
        native, reports, result_root = validated_batch_response(envelope, requests, manifest, root, run_id)
        replay_inputs = self._persist_replay_inputs(requests, market_data_bundle, result_root)
        replay_path = result_root / 'replay_inputs.json'
        with open(io_path(replay_path), 'x', encoding='utf-8') as stream:
            json.dump(replay_inputs, stream, ensure_ascii=False)
        bundle = dict(envelope["artifact_bundle"])
        recovery = preserve_locator(bundle["locator_path"], managed_root=root)
        metadata = self._capture_shared_artifact_metadata(artifact_bundle=bundle, managed_root=root,
            expected_candidate_ids={item["candidate_id"] for item in native})
        with open(io_path(result_root / "locator_recovery.json"), "x", encoding="utf-8") as stream:
            json.dump(recovery, stream, ensure_ascii=False, indent=2)
        results, rows, candidates, exported = [], [], [], [metadata["index_path"]]
        for variant, request, item, report in zip(variants, requests, native, reports, strict=True):
            paths = {role: ref["path"] for role, ref in item["artifacts"].items()}
            config = copy.deepcopy(variant["config"])
            config["strategy_id"] = item["candidate_id"]
            validation = {"accounting_fast_path": "rust_perpetual_account", "result_validation": report}
            if result_materialization == "full":
                equity = pq.read_table(io_path(Path(paths["execution_equity_curve"]))).to_pandas()
                fills = pq.read_table(io_path(Path(paths["perpetual_fills"]))).to_pandas()
                results.append(SimpleNamespace(strategy_id=item["candidate_id"], config=config,
                    account_model="usdt_perpetual", equity_curve=equity, fills=fills,
                    native_result=item, native_request=request, validation_report=validation,
                    artifact_paths=paths, shared_artifact_metadata=metadata))
            rows.append(matrix_row(item, report, config))
            rows[-1].update(accounting_fast_path='rust_perpetual_account',
                _native_performance=item['summary']['performance'], _native_summary=copy.deepcopy(item['summary']))
            candidates.append({"strategy_id":item["candidate_id"],
                "run_validation":{"status":"valid","result_validation":report,"accounting_backend":"rust_perpetual_account"},
                "table_paths":paths})
            _, artifacts = publication_artifacts(item,report,result_root)
            exported.extend(str(path) for path in artifacts)
        canonical = build_canonical_result_bundle(run_id=run_id, candidates=candidates,
            table_paths={}, artifact_paths=exported, artifact_type="perpetual_backtest_bundle",
            result_table_kernel="rust_arrow_parquet_bundle.v1")
        canonical_path = result_root / "canonical_result_bundle.json"
        with open(io_path(canonical_path), "x", encoding="utf-8") as stream:
            json.dump(canonical, stream, ensure_ascii=False, indent=2)
        exported.append(str(canonical_path))
        if result_materialization == 'summary_only':
            rows[0]['_native_replay_batch'] = {'canonical_path':str(canonical_path),
                'replay_inputs_path':str(replay_path), 'shared_artifact_metadata':metadata}
        return results, rows, exported

    def _try_run_portfolio_rust_batch(
        self,
        *,
        variants: List[Dict[str, Any]],
        market_data: Dict[str, pd.DataFrame],
        market_data_bundle: Optional[MarketDataBundleV3],
        engine_request: Optional[Dict[str, Any]],
        portfolio_config: Dict[str, Any],
        cache_dir: Optional[Path],
        export_config: Optional[Dict[str, Any]] = None,
        run_id_base: str = "portfolio_matrix",
        result_materialization: str = "full",
        workload_plan: Optional[Dict[str, Any]] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]]]
        | tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        workload_plan = workload_plan or self._build_workload_plan(
            variants=variants,
            market_data=market_data,
            engine_request=engine_request or {},
            portfolio_config=portfolio_config,
            result_materialization=result_materialization,
        )
        if progress_callback is not None:
            progress_callback(
                {
                    "phase": "workload_estimate",
                    "candidate_total": len(variants),
                    "estimated_budget_seconds": workload_plan.get(
                        "admission_budget_seconds"
                    ),
                    "explicit_timeout_seconds": workload_plan.get(
                        "explicit_timeout_seconds"
                    ),
                    "estimate_only": bool(
                        workload_plan.get("policy", {}).get("estimate_only", True)
                    ),
                }
            )
        grouped = self._try_run_grouped_engine_request_batch(
            variants=variants,
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            cache_dir=cache_dir,
            export_config=export_config,
            run_id_base=run_id_base,
            progress_callback=progress_callback,
            result_materialization=result_materialization,
            workload_plan=workload_plan,
        )
        if grouped is not None:
            return grouped
        single = self._try_run_single_engine_request_bundle(
            variants=variants,
            market_data_bundle=market_data_bundle,
            engine_request=engine_request,
            export_config=export_config,
            run_id_base=run_id_base,
        )
        if single is not None:
            return single
        if market_data_bundle is None or engine_request is None:
            raise RuntimeError(
                "engine_request_batch_boundary_required: portfolio execution requires "
                "the canonical EngineRequest and MarketDataBundle"
            )
        raise RuntimeError(
            "unsupported_engine_request_shape: Rust could not compile this DecisionPlan; "
            "no Python producer fallback is available"
        )

    def _try_run_single_engine_request_bundle(
        self,
        *,
        variants: List[Dict[str, Any]],
        market_data_bundle: Optional[MarketDataBundleV3],
        engine_request: Optional[Dict[str, Any]],
        export_config: Optional[Dict[str, Any]],
        run_id_base: str,
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        if len(variants) != 1 or market_data_bundle is None or engine_request is None:
            return None
        variant = variants[0]
        variant_config = _dict_or_empty(variant.get("config"))
        resolved_engine_request = self._resolved_engine_requests_for_variants(
            engine_request=engine_request,
            variants=variants,
        )[0]
        direct_artifacts_enabled, output_dir_raw = self._direct_artifacts_request(
            export_config
        )
        temporary_output = ""
        if not direct_artifacts_enabled:
            temporary_output = tempfile.mkdtemp(prefix="lo2cin4bt-engine-request-")
            output_dir_raw = temporary_output
        simulation = _dict_or_empty(resolved_engine_request.get("simulation"))
        fill_model = _dict_or_empty(simulation.get("fill_model"))
        cost_cfg = _dict_or_empty(fill_model.get("cost"))
        cost_rate = self._required_finite_float(
            cost_cfg.get("transaction_cost"),
            field="simulation.fill_model.cost.transaction_cost",
            minimum=0.0,
        ) + self._required_finite_float(
            cost_cfg.get("slippage"),
            field="simulation.fill_model.cost.slippage",
            minimum=0.0,
        )
        symbols = [
            str(item)
            for item in _list_or_empty(
                _dict_or_empty(resolved_engine_request.get("data_requirements")).get(
                    "symbols"
                )
            )
        ]
        from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

        candidate_id = self._required_config_candidate_id(variant_config)
        storage_run_id = artifact_run_id_from_canonical_id(candidate_id)

        try:
            summary = _ENGINE_SERVICE_CLIENT.execute_engine_request(
                resolved_engine_request,
                market_data_bundle.read_manifest(),
                market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
                timeout=None,
                idle_heartbeat_timeout=STALL_HEARTBEAT_TIMEOUT_SECONDS,
                artifact_output_dir=(
                    None if output_dir_raw is None else str(output_dir_raw)
                ),
                artifact_run_id=storage_run_id,
            )
            artifact_bundle = _dict_or_empty(summary.get("artifact_bundle"))
            if not artifact_bundle:
                return None
            is_accounting_summary = not isinstance(summary.get("results"), list)
            if not is_accounting_summary:
                items = _list_or_empty(summary.get("results"))
            else:
                items = [
                    {
                        "candidate_id": self._required_config_candidate_id(
                            variant_config
                        ),
                        "resolved_params": _dict_or_empty(
                            variant_config.get("resolved_params")
                        ),
                        "final_equity": summary.get("final_equity"),
                        "total_return": summary.get("total_return"),
                        "days": summary.get("checkpoints"),
                        "active_rebalances": summary.get("active_rebalances"),
                        "average_turnover": summary.get("average_turnover"),
                        "average_gross_exposure": summary.get("average_gross_exposure"),
                        "result_validation": summary.get("result_validation"),
                    }
                ]
            if len(items) != 1:
                return None
            per_candidate_validation_fields: Dict[str, Dict[str, Any]] = {}
            if _supports_rust_effective_context_route(
                resolved_engine_request, market_data_bundle.read_manifest()
            ):
                effective_context = validate_effective_scoring_context(
                    _dict_or_empty(items[0]),
                    expected_request_hash=str(
                        resolved_engine_request.get("request_hash") or ""
                    ),
                    expected_candidate_id=candidate_id,
                )
                per_candidate_validation_fields[candidate_id] = {
                    EFFECTIVE_CONTEXT_KEY: copy.deepcopy(effective_context),
                    "execution_identity": copy.deepcopy(
                        _dict_or_empty(items[0]).get("execution_identity")
                    ),
                    "effective_scoring_context_verified": True,
                }
            strategy = _dict_or_empty(resolved_engine_request.get("strategy"))
            decision = _dict_or_empty(strategy.get("decision_plan"))
            allocation_method = str(
                _dict_or_empty(decision.get("allocation")).get("method") or ""
            )
            signals = _dict_or_empty(decision.get("signals"))
            is_signal_timing = (
                allocation_method == "position_state"
                and isinstance(signals.get("entry"), dict)
                and isinstance(signals.get("exit"), dict)
            )
            position_policy = _dict_or_empty(fill_model.get("position_policy"))
            is_reset_timer = (
                position_policy.get("on_entry_signal_while_holding") == "reset_timer"
            )
            producer_fields: Dict[str, Any] = {
                "engine_request_producer": "rust_engine_request_v1",
            }
            if allocation_method == "equal_weight":
                fast_path = "daily_rank_rust_engine_request_bundle"
                backend = "rust_daily_rank"
                kernel = "rust_daily_rank_v1"
                producer_fields.update(
                    {
                        "selection_producer": "rust_engine_request_daily_rank_v1",
                        "feature_producer": "rust_engine_request_daily_rank_v1",
                    }
                )
            elif is_accounting_summary:
                fast_path = "fixed_allocation_rust_engine_request_bundle"
                backend = "rust_accounting"
                kernel = "rust_accounting_v1"
            elif is_reset_timer:
                fast_path = "reset_timer_rust_engine_request_bundle"
                backend = "rust_timeline"
                kernel = "rust_timeline_v1"
                producer_fields.update(
                    {
                        "signal_producer": "rust_engine_request_reset_timer_v1",
                        "feature_producer": (
                            "rust_engine_request_calendar_signal_v1"
                            if _dict_or_empty(signals.get("entry")).get("op")
                            == "calendar.session_offset_from_month_end"
                            else "rust_engine_request_external_feature_v1"
                        ),
                    }
                )
            elif is_signal_timing:
                fast_path = "signal_rust_engine_request_bundle"
                backend = "rust_timeline"
                kernel = "rust_timeline_v1"
                producer_fields.update(
                    {
                        "signal_producer": "rust_engine_request_signal_timeline_v1",
                        "feature_producer": "rust_engine_request_decision_fields_v1",
                    }
                )
            else:
                fast_path = "timeline_rust_engine_request_bundle"
                backend = "rust_timeline"
                kernel = "rust_timeline_v1"
                producer_fields["timeline_producer"] = (
                    "rust_engine_request_calendar_timeline_v1"
                )
            if not temporary_output and str(
                artifact_bundle.get("locator_path") or ""
            ).strip():
                self._capture_shared_artifact_metadata(
                    artifact_bundle=artifact_bundle,
                    managed_root=Path(str(output_dir_raw)).resolve(),
                    expected_candidate_ids={candidate_id},
                )
            outputs = self._build_multi_asset_rust_direct_bundle_outputs(
                artifact_bundle=artifact_bundle,
                variants=variants,
                items=items,
                assets=symbols,
                cost_rate=cost_rate,
                accounting_fast_path=fast_path,
                accounting_backend=backend,
                accounting_kernel=kernel,
                metric_source="rust_engine_request_artifact_bundle",
                extra_validation_fields=producer_fields,
                per_candidate_validation_fields=per_candidate_validation_fields,
                log_message="Rust EngineRequest bundle covered",
            )
            if outputs is None:
                raise RuntimeError(
                    "Rust EngineRequest bundle could not be materialized"
                )
            if temporary_output:
                return outputs[0], outputs[1], []
            return outputs
        finally:
            if temporary_output:
                shutil.rmtree(temporary_output, ignore_errors=True)

    def _try_run_grouped_engine_request_batch(
        self,
        *,
        variants: List[Dict[str, Any]],
        market_data_bundle: Optional[MarketDataBundleV3],
        engine_request: Optional[Dict[str, Any]],
        cache_dir: Optional[Path],
        export_config: Optional[Dict[str, Any]],
        run_id_base: str,
        result_materialization: str = "full",
        workload_plan: Optional[Dict[str, Any]] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        if len(variants) <= 1 or market_data_bundle is None or engine_request is None:
            return None
        strategy = _dict_or_empty(engine_request.get("strategy"))
        decision = _dict_or_empty(strategy.get("decision_plan"))
        operations = {
            str(item) for item in _list_or_empty(decision.get("required_operations"))
        }
        allocation_method = str(
            _dict_or_empty(decision.get("allocation")).get("method") or ""
        )
        signals = _dict_or_empty(decision.get("signals"))
        is_signal_timing = (
            allocation_method == "position_state"
            and isinstance(signals.get("entry"), dict)
            and isinstance(signals.get("exit"), dict)
        )
        entry_signal = _dict_or_empty(signals.get("entry"))
        simulation = _dict_or_empty(engine_request.get("simulation"))
        fill_model = _dict_or_empty(simulation.get("fill_model"))
        actions = [
            item
            for item in _list_or_empty(fill_model.get("actions"))
            if isinstance(item, dict)
        ]
        position_policy = _dict_or_empty(fill_model.get("position_policy"))
        is_reset_timer = (
            position_policy.get("on_entry_signal_while_holding") == "reset_timer"
        )
        symbols = [
            str(item)
            for item in _list_or_empty(
                _dict_or_empty(engine_request.get("data_requirements")).get("symbols")
            )
        ]
        is_calendar_overlay = (
            len(symbols) >= 2
            and str(entry_signal.get("op") or "").startswith("calendar.")
            and any(
                str(action.get("signal") or "") == "entry"
                and (
                    isinstance(action.get("weights"), dict)
                    or str(action.get("action") or "") == "flatten"
                )
                for action in actions
            )
        )
        groupable = (
            is_reset_timer
            or is_calendar_overlay
            or allocation_method == "equal_weight"
            or (len(symbols) == 1 and is_signal_timing)
            or (len(symbols) == 1 and allocation_method == "position_state" and isinstance(signals.get("position_decision"), dict))
            or (len(symbols) == 1 and "session.same_session_close" in operations)
        )
        if not groupable:
            return None

        workload_plan = workload_plan or self._build_workload_plan(
            variants=variants,
            market_data={},
            engine_request=engine_request,
            portfolio_config={},
            result_materialization=result_materialization,
        )

        if result_materialization not in {"full", "summary_only"}:
            raise ValueError("result_materialization must be full or summary_only")
        summary_only = result_materialization == "summary_only"
        direct_artifacts_enabled, output_dir_raw = self._direct_artifacts_request(
            export_config
        )
        temporary_output = ""
        if summary_only:
            if not direct_artifacts_enabled or not str(output_dir_raw or "").strip():
                raise RuntimeError(
                    "Rust summary-only matrix requires a managed output_dir so every "
                    "candidate detail artifact remains available without rerun"
                )
        elif not direct_artifacts_enabled:
            parent = Path(cache_dir) if isinstance(cache_dir, Path) else None
            if parent is not None:
                parent.mkdir(parents=True, exist_ok=True)
            temporary_output = tempfile.mkdtemp(
                prefix="lo2cin4bt-engine-request-batch-",
                dir=str(parent) if parent is not None else None,
            )
            output_dir_raw = temporary_output
        requests = self._resolved_engine_requests_for_variants(
            engine_request=engine_request,
            variants=variants,
        )
        cost_cfg = _dict_or_empty(fill_model.get("cost"))
        cost_rate = self._required_finite_float(
            cost_cfg.get("transaction_cost"),
            field="simulation.fill_model.cost.transaction_cost",
            minimum=0.0,
        ) + self._required_finite_float(
            cost_cfg.get("slippage"),
            field="simulation.fill_model.cost.slippage",
            minimum=0.0,
        )
        from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
        storage_run_id = artifact_run_id_from_canonical_id(
            str(run_id_base or "engine_request_batch")
        )

        try:
            batch = _ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
                requests,
                market_data_bundle.read_manifest(),
                market_data_bundle_root=str(market_data_bundle.manifest_path.parent),
                artifact_output_dir=(
                    None if output_dir_raw is None else str(output_dir_raw)
                ),
                artifact_run_id=storage_run_id,
                result_materialization=result_materialization,
                timeout=None,
                idle_heartbeat_timeout=max(
                    STALL_HEARTBEAT_TIMEOUT_SECONDS,
                    self._positive_int(fill_model.get("rust_timeout_seconds"))
                    or STALL_HEARTBEAT_TIMEOUT_SECONDS,
                ),
                workload_plan=workload_plan or None,
                progress_callback=progress_callback,
            )
            execution_mode = str(batch.get("execution_mode") or "")
            if execution_mode == "sequential":
                # A sealed as-of batch may need one source-domain plan per
                # candidate. Rust still executes the complete candidate set in
                # one batch request and attaches batch effective-context
                # evidence to each sequential wrapper. Materialize those
                # wrappers here instead of treating the valid batch response
                # as an unsupported shape or issuing caller-side single runs.
                if summary_only:
                    raise RuntimeError(
                        "Rust sequential source-domain batch does not expose the "
                        "summary-only candidate artifact index"
                    )
                return self._materialize_sequential_engine_request_batch(
                    batch=batch,
                    variants=variants,
                    requests=requests,
                    engine_request=engine_request,
                    market_data_bundle=market_data_bundle,
                    symbols=symbols,
                    cost_rate=cost_rate,
                    run_id_base=run_id_base,
                    storage_run_id=storage_run_id,
                    output_dir_raw=output_dir_raw,
                    temporary_output=bool(temporary_output),
                )
            if execution_mode != "grouped":
                return None
            shape = str(batch.get("shape") or "")
            summary = _dict_or_empty(batch.get("result"))
            items = _list_or_empty(summary.get("results"))
            artifact_bundle = _dict_or_empty(summary.get("artifact_bundle"))
            if len(items) != len(variants):
                return None
            per_candidate_validation_fields: Dict[str, Dict[str, Any]] = {}
            if _supports_rust_effective_context_route(
                engine_request, market_data_bundle.read_manifest()
            ):
                for item, variant, request in zip(items, variants, requests):
                    candidate_id = self._required_config_candidate_id(
                        _dict_or_empty(variant.get("config"))
                    )
                    effective_context = validate_effective_scoring_context(
                        _dict_or_empty(item),
                        expected_request_hash=str(request.get("request_hash") or ""),
                        expected_candidate_id=candidate_id,
                        require_batch_plan=True,
                    )
                    per_candidate_validation_fields[candidate_id] = {
                        EFFECTIVE_CONTEXT_KEY: copy.deepcopy(effective_context),
                        "execution_identity": copy.deepcopy(
                            _dict_or_empty(item).get("execution_identity")
                        ),
                        "effective_scoring_context_verified": True,
                    }
            producer_fields: Dict[str, Any] = {}
            if not summary_only:
                if not artifact_bundle:
                    return None
                if shape == "daily_rank":
                    fast_path = "daily_rank_rust_engine_request_batch"
                    backend = "rust_daily_rank"
                    kernel = "rust_daily_rank_v1"
                    producer_fields = {
                        "selection_producer": "rust_engine_request_daily_rank_batch_v1",
                        "feature_producer": "rust_engine_request_daily_rank_batch_v1",
                    }
                elif shape == "signal_timeline":
                    fast_path = "signal_rust_engine_request_batch"
                    backend = "rust_timeline"
                    kernel = "rust_timeline_v1"
                    derived_bar_cache = _dict_or_empty(batch.get("derived_bar_cache"))
                    required_cache = {
                        "schema_version",
                        "enabled",
                        "build_count",
                        "candidate_count",
                        "market_data_bundle_hash",
                        "stream_graph_hash",
                    }
                    if (
                        not required_cache.issubset(derived_bar_cache)
                        or derived_bar_cache.get("schema_version") != "derived_bar_cache.v1"
                        or int(derived_bar_cache.get("build_count") or 0) != 1
                        or int(derived_bar_cache.get("candidate_count") or 0)
                        != len(variants)
                        or str(derived_bar_cache.get("market_data_bundle_hash") or "")
                        != str(market_data_bundle.content_hash or "")
                        or len(str(derived_bar_cache.get("stream_graph_hash") or "")) != 64
                    ):
                        raise RuntimeError(
                            "Rust grouped signal batch returned invalid derived-bar cache evidence"
                        )
                    expects_derived = _dict_or_empty(
                        _dict_or_empty(engine_request.get("strategy")).get("stream_binding")
                    ).get("decision_stream_id") != _dict_or_empty(
                        _dict_or_empty(engine_request.get("strategy")).get("stream_binding")
                    ).get("execution_stream_id")
                    if bool(derived_bar_cache.get("enabled")) != expects_derived:
                        raise RuntimeError(
                            "Rust grouped signal cache evidence disagrees with stream binding"
                        )
                    producer_fields = {
                        "signal_producer": "rust_engine_request_signal_batch_v1",
                        "feature_producer": "rust_engine_request_decision_fields_v1",
                        "derived_bar_cache": copy.deepcopy(derived_bar_cache),
                    }
                elif shape == "position_decision_next_open":
                    fast_path = "position_decision_rust_engine_request_batch"
                    backend = "rust_timeline"
                    kernel = "rust_timeline_v1"
                    producer_fields = {
                        "timeline_producer": "rust_engine_request_position_decision_next_open_batch_v1",
                    }
                elif shape == "calendar_same_session":
                    fast_path = "calendar_rust_engine_request_batch"
                    backend = "rust_timeline"
                    kernel = "rust_timeline_v1"
                    producer_fields = {
                        "timeline_producer": "rust_engine_request_calendar_batch_v1",
                    }
                elif shape == "calendar_overlay":
                    fast_path = "calendar_overlay_rust_engine_request_batch"
                    backend = "rust_timeline"
                    kernel = "rust_timeline_v1"
                    producer_fields = {
                        "timeline_producer": "rust_engine_request_calendar_overlay_batch_v1",
                    }
                elif shape == "reset_timer":
                    fast_path = "reset_timer_rust_engine_request_batch"
                    backend = "rust_timeline"
                    kernel = "rust_timeline_v1"
                    producer_fields = {
                        "signal_producer": "rust_engine_request_reset_timer_batch_v1",
                        "feature_producer": (
                            "rust_engine_request_calendar_signal_batch_v1"
                            if str(entry_signal.get("op") or "")
                            == "calendar.session_offset_from_month_end"
                            else "rust_engine_request_external_feature_v1"
                        ),
                    }
                else:
                    return None
            managed_full_matrix = (
                not summary_only
                and not temporary_output
                and direct_artifacts_enabled
                and _dict_or_empty(engine_request.get("workflow")).get("workflow_id")
                == "parameter_matrix"
                and artifact_bundle.get("schema_version") == "rust_portfolio_result_bundle.v1"
                and artifact_bundle.get("artifact_type") == "rust_single_asset_signal_matrix_bundle"
                and bool(str(artifact_bundle.get("locator_path") or "").strip())
            )
            if summary_only or managed_full_matrix:
                descriptors = _list_or_empty(summary.get("candidate_artifact_index"))
                if managed_full_matrix:
                    # Full financial tables are already sealed by Rust. Reuse
                    # their existing shared-detail contract without dense copies.
                    descriptors = [
                        {
                            "schema_version": "candidate_artifact_descriptor.v1",
                            "candidate_id": _dict_or_empty(item).get("candidate_id"),
                            "request_id": request.get("request_id"),
                            "request_hash": request.get("request_hash"),
                            "storage_mode": "shared_columnar",
                            "locator_schema": "candidate_detail_locator_manifest.v1",
                            "locator_path": artifact_bundle["locator_path"],
                        }
                        for item, request in zip(items, requests)
                    ]
                self._validate_summary_only_artifact_bundle(
                    artifact_bundle=artifact_bundle,
                    descriptors=descriptors,
                    variants=variants,
                    run_id_base=str(run_id_base or "engine_request_batch"),
                    storage_run_id=storage_run_id,
                    output_root=Path(str(output_dir_raw)).resolve(),
                )
                if len(descriptors) != len(variants):
                    raise RuntimeError(
                        "Rust summary-only batch returned incomplete candidate artifact index"
                    )
                rows: List[Dict[str, Any]] = []
                if shape == "daily_rank":
                    compact_backend = "daily_rank_rust_engine_request_batch"
                elif shape == "signal_timeline":
                    compact_backend = "signal_rust_engine_request_batch"
                elif shape == "reset_timer":
                    compact_backend = "reset_timer_rust_engine_request_batch"
                elif managed_full_matrix and shape == "position_decision_next_open":
                    compact_backend = "position_decision_rust_engine_request_batch"
                elif managed_full_matrix and shape in {"calendar_same_session", "calendar_overlay"}:
                    compact_backend = (
                        "calendar_rust_engine_request_batch" if shape == "calendar_same_session"
                        else "calendar_overlay_rust_engine_request_batch"
                    )
                else:
                    raise RuntimeError(
                        f"unsupported Rust compact batch shape: {shape or '<missing>'}"
                    )
                exported_files: List[str] = []
                output_root = Path(str(output_dir_raw)).resolve()
                shared_locator_context: Optional[Dict[str, Any]] = None
                approved_shared_paths: frozenset[Path] = frozenset()
                shared_descriptors = [
                    descriptor
                    for descriptor in descriptors
                    if isinstance(descriptor, dict)
                    and str(descriptor.get("storage_mode") or "")
                    == "shared_columnar"
                ]
                if shared_descriptors:
                    first_locator_path = Path(
                        str(shared_descriptors[0].get("locator_path") or "")
                    )
                    shared_locator_context = load_validated_shared_locator(
                        first_locator_path,
                        managed_root=output_root,
                        expected_run_id=storage_run_id,
                        expected_candidate_count=len(variants),
                    )
                    expected_candidate_ids = {
                        str(
                            variant.get("candidate_id")
                            or _dict_or_empty(variant.get("config")).get(
                                "candidate_id"
                            )
                            or _dict_or_empty(variant.get("config")).get(
                                "strategy_id"
                            )
                            or ""
                        ).strip()
                        for variant in variants
                    }
                    if set(shared_locator_context["candidate_refs"]) != expected_candidate_ids:
                        raise CandidateDetailLocatorError(
                            "artifact_identity_mismatch",
                            "Rust shared result locator candidate identity is invalid",
                            details={"identity_field": "candidate_id"},
                        )
                    compact_index = write_candidate_detail_index(
                        shared_locator_context, managed_root=output_root
                    )
                    self._last_shared_artifact_metadata = copy.deepcopy(compact_index)
                    if managed_full_matrix:
                        artifact_bundle.pop("locator_path", None)
                        artifact_bundle["candidate_index_schema"] = compact_index["index_schema"]
                        artifact_bundle["candidate_index_path"] = compact_index["index_path"]
                        artifact_bundle["candidate_index_content_hash"] = compact_index["index_content_hash"]
                    exported_files.extend(shared_locator_context["approved_paths"])
                    exported_files.append(compact_index["index_path"])
                    approved_shared_paths = self._build_shared_approved_path_set(
                        shared_locator_context
                    )
                for item, variant, request, descriptor in zip(
                    items, variants, requests, descriptors
                ):
                    config = _dict_or_empty(variant.get("config"))
                    if not isinstance(descriptor, dict):
                        raise CandidateDetailLocatorError(
                            "artifact_locator_invalid",
                            "Rust candidate artifact descriptor must be an object",
                        )
                    candidate_id = str(_dict_or_empty(item).get("candidate_id") or "")
                    if str(descriptor.get("schema_version") or "") != (
                        "candidate_artifact_descriptor.v1"
                    ):
                        raise CandidateDetailLocatorError(
                            "artifact_locator_invalid",
                            "Rust candidate artifact descriptor schema is invalid",
                        )
                    if str(descriptor.get("candidate_id") or "") != candidate_id:
                        raise CandidateDetailLocatorError(
                            "artifact_identity_mismatch",
                            "Rust candidate artifact candidate identity mismatch",
                            details={"identity_field": "candidate_id"},
                        )
                    if str(descriptor.get("request_id") or "") != str(
                        request.get("request_id") or ""
                    ) or str(descriptor.get("request_hash") or "") != str(
                        request.get("request_hash") or ""
                    ):
                        raise CandidateDetailLocatorError(
                            "artifact_identity_mismatch",
                            "Rust candidate artifact request identity mismatch",
                            details={"identity_field": "request_id_or_hash"},
                        )
                    shared_columnar = str(descriptor.get("storage_mode") or "") == (
                        "shared_columnar"
                    )
                    if shared_columnar:
                        if shared_locator_context is None or str(
                            descriptor.get("locator_schema") or ""
                        ) != "candidate_detail_locator_manifest.v1":
                            raise CandidateDetailLocatorError(
                                "artifact_locator_invalid",
                                "Rust shared result locator schema is invalid",
                            )
                        candidate_ref = shared_locator_context["candidate_refs"].get(
                            candidate_id
                        )
                        self._validate_shared_candidate_table_refs(
                            candidate_ref, approved_shared_paths
                        )
                        candidate_index = int(
                            _dict_or_empty(candidate_ref).get("candidate_index") or 0
                        )
                    else:
                        artifact_path = Path(str(descriptor.get("path") or ""))
                        try:
                            artifact_path.resolve().relative_to(output_root)
                        except ValueError as exc:
                            raise CandidateDetailLocatorError(
                                "artifact_path_escape",
                                "Rust candidate artifact path escapes managed output root",
                            ) from exc
                        if not artifact_path.is_file():
                            raise CandidateDetailLocatorError(
                                "artifact_unavailable",
                                f"Rust candidate artifact does not exist: {artifact_path}",
                            )
                    row = self._portfolio_matrix_row_from_rust_compact(
                        item=_dict_or_empty(item),
                        config=config,
                        metric_source="rust_engine_request_compact_batch",
                    )
                    row["result_materialization"] = result_materialization
                    row["artifact_available"] = True
                    if shared_columnar:
                        sanitized_descriptor = {
                            "schema_version": "candidate_artifact_descriptor.v1",
                            "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                            "artifact_type": "backtest_candidate_detail",
                            "storage_mode": "shared_columnar",
                            "run_id": str(run_id_base or ""),
                            "storage_run_id": storage_run_id,
                            "candidate_id": candidate_id,
                            "candidate_index": candidate_index,
                            "request_id": str(request.get("request_id") or ""),
                            "request_hash": str(request.get("request_hash") or ""),
                            "index_schema": "candidate_detail_index.v1",
                            "index_ref": {
                                "candidate_id": candidate_id,
                                "candidate_index": candidate_index,
                            },
                            "result_table_kernel": "rust_arrow_parquet_bundle.v1",
                        }
                        row["candidate_detail_artifact"] = sanitized_descriptor
                    else:
                        row["candidate_detail_artifact"] = copy.deepcopy(descriptor)
                    row["accounting_fast_path"] = compact_backend
                    if managed_full_matrix:
                        row.update(copy.deepcopy(producer_fields))
                    row.update(
                        copy.deepcopy(per_candidate_validation_fields.get(candidate_id, {}))
                    )
                    derived_bar_cache = _dict_or_empty(batch.get("derived_bar_cache"))
                    if derived_bar_cache:
                        row["derived_bar_cache"] = derived_bar_cache
                    rows.append(row)
                    if not shared_columnar:
                        exported_files.append(str(artifact_path))
                if managed_full_matrix:
                    exported_files.extend(self._export_rust_direct_signal_bundle_metadata(
                        artifact_bundle=artifact_bundle,
                        items=items,
                        variants=variants,
                        cost_rate=cost_rate,
                        accounting_fast_path=compact_backend,
                        accounting_backend="rust_daily_rank" if shape == "daily_rank" else "rust_timeline",
                        accounting_kernel="rust_daily_rank_v1" if shape == "daily_rank" else "rust_timeline_v1",
                    ))
                exported_files = list(dict.fromkeys(exported_files))
                return [], rows, exported_files
            if not temporary_output:
                self._capture_shared_artifact_metadata(
                    artifact_bundle=artifact_bundle,
                    managed_root=Path(str(output_dir_raw)).resolve(),
                    expected_candidate_ids={
                        self._required_config_candidate_id(
                            _dict_or_empty(variant.get("config"))
                        )
                        for variant in variants
                    },
                )
            outputs = self._build_multi_asset_rust_direct_bundle_outputs(
                artifact_bundle=artifact_bundle,
                variants=variants,
                items=items,
                assets=symbols,
                cost_rate=cost_rate,
                accounting_fast_path=fast_path,
                accounting_backend=backend,
                accounting_kernel=kernel,
                metric_source="rust_engine_request_grouped_batch_bundle",
                extra_validation_fields=producer_fields,
                per_candidate_validation_fields=per_candidate_validation_fields,
                log_message=f"Rust grouped EngineRequest {shape} batch covered",
            )
            if outputs is None:
                raise RuntimeError(
                    "Rust grouped EngineRequest bundle could not be materialized"
                )
            if temporary_output:
                return outputs[0], outputs[1], []
            return outputs
        finally:
            if temporary_output:
                shutil.rmtree(temporary_output, ignore_errors=True)

    def _materialize_sequential_engine_request_batch(
        self,
        *,
        batch: Dict[str, Any],
        variants: List[Dict[str, Any]],
        requests: List[Dict[str, Any]],
        engine_request: Dict[str, Any],
        market_data_bundle: MarketDataBundleV3,
        symbols: List[str],
        cost_rate: float,
        run_id_base: str,
        storage_run_id: str,
        output_dir_raw: Any,
        temporary_output: bool,
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        wrappers = _list_or_empty(batch.get("results"))
        if len(wrappers) != len(variants) or len(requests) != len(variants):
            return None
        results: List[MultiAssetBacktestResult] = []
        rows: List[Dict[str, Any]] = []
        exported_files: List[str] = []
        singleton_parts = []
        manifest = market_data_bundle.read_manifest()
        supports_effective_context = _supports_rust_effective_context_route(
            engine_request, manifest
        )
        strategy = _dict_or_empty(engine_request.get("strategy"))
        decision = _dict_or_empty(strategy.get("decision_plan"))
        allocation_method = str(
            _dict_or_empty(decision.get("allocation")).get("method") or ""
        )
        signals = _dict_or_empty(decision.get("signals"))
        is_signal_timing = (
            allocation_method == "position_state"
            and isinstance(signals.get("entry"), dict)
            and isinstance(signals.get("exit"), dict)
        )
        if is_signal_timing:
            accounting_fast_path = "signal_rust_engine_request_batch"
            accounting_backend = "rust_timeline"
            accounting_kernel = "rust_timeline_v1"
            producer_fields = {
                "signal_producer": "rust_engine_request_signal_batch_v1",
                "feature_producer": "rust_engine_request_decision_fields_v1",
                "batch_execution_mode": "sequential_source_domain",
            }
        else:
            accounting_fast_path = "timeline_rust_engine_request_batch"
            accounting_backend = "rust_timeline"
            accounting_kernel = "rust_timeline_v1"
            producer_fields = {
                "timeline_producer": "rust_engine_request_batch_v1",
                "batch_execution_mode": "sequential_source_domain",
            }
        for index, (wrapper, variant, request) in enumerate(
            zip(wrappers, variants, requests)
        ):
            wrapper = _dict_or_empty(wrapper)
            expected_request_id = str(request.get("request_id") or "")
            expected_candidate_id = self._required_config_candidate_id(
                _dict_or_empty(variant.get("config"))
            )
            if (
                str(wrapper.get("request_id") or "") != expected_request_id
                or str(wrapper.get("strategy_id") or "") != expected_candidate_id
            ):
                return None
            nested = _dict_or_empty(wrapper.get("result"))
            artifact_bundle = _dict_or_empty(nested.get("artifact_bundle"))
            if not artifact_bundle:
                return None
            nested_items = nested.get("results")
            if isinstance(nested_items, list):
                if len(nested_items) != 1 or not isinstance(nested_items[0], dict):
                    return None
                item = copy.deepcopy(nested_items[0])
                # Rust attaches sequential batch identities and effective
                # context to the wrapper result, while the ordinary result
                # descriptor remains nested under `results`.
                for field in ("execution_identity", EFFECTIVE_CONTEXT_KEY):
                    if field not in item and field in nested:
                        item[field] = copy.deepcopy(nested[field])
            else:
                item = {
                    "candidate_id": expected_candidate_id,
                    "resolved_params": _dict_or_empty(
                        _dict_or_empty(variant.get("config")).get("resolved_params")
                    ),
                    "final_equity": nested.get("final_equity"),
                    "total_return": nested.get("total_return"),
                    "days": nested.get("checkpoints"),
                    "active_rebalances": nested.get("active_rebalances"),
                    "average_turnover": nested.get("average_turnover"),
                    "average_gross_exposure": nested.get(
                        "average_gross_exposure"
                    ),
                    "result_validation": nested.get("result_validation"),
                }
                for field in ("execution_identity", EFFECTIVE_CONTEXT_KEY):
                    if field in nested:
                        item[field] = copy.deepcopy(nested[field])
            if str(item.get("candidate_id") or "") != expected_candidate_id:
                return None
            per_candidate_validation_fields: Dict[str, Dict[str, Any]] = {}
            if supports_effective_context:
                effective_context = validate_effective_scoring_context(
                    item,
                    expected_request_hash=str(request.get("request_hash") or ""),
                    expected_candidate_id=expected_candidate_id,
                    require_batch_plan=True,
                )
                per_candidate_validation_fields[expected_candidate_id] = {
                    EFFECTIVE_CONTEXT_KEY: copy.deepcopy(effective_context),
                    "execution_identity": copy.deepcopy(
                        _dict_or_empty(item).get("execution_identity")
                    ),
                    "effective_scoring_context_verified": True,
                }
            if not temporary_output:
                part_metadata = self._capture_shared_artifact_metadata(
                    artifact_bundle=artifact_bundle,
                    managed_root=Path(str(output_dir_raw)).resolve(),
                    expected_candidate_ids={expected_candidate_id},
                )
            output = self._build_multi_asset_rust_direct_bundle_outputs(
                artifact_bundle=artifact_bundle,
                variants=[variant],
                items=[item],
                assets=symbols,
                cost_rate=cost_rate,
                accounting_fast_path=accounting_fast_path,
                accounting_backend=accounting_backend,
                accounting_kernel=accounting_kernel,
                metric_source="rust_engine_request_sequential_batch_bundle",
                extra_validation_fields=producer_fields,
                per_candidate_validation_fields=per_candidate_validation_fields,
                log_message=(
                    "Rust EngineRequest sequential source-domain batch candidate covered "
                    f"({index + 1}/{len(variants)})"
                ),
            )
            if output is None:
                return None
            candidate_results, candidate_rows, candidate_files = output
            if not temporary_output:
                if len(candidate_rows) != 1:
                    raise ValueError("sequential candidate result row is not unique")
                singleton_parts.append((expected_candidate_id, part_metadata, candidate_rows[0].get("result_validation") or {},
                    candidate_rows[0].get("execution_identity") or {}, str(request.get("request_hash") or ""),
                    candidate_rows[0].get("effective_scoring_context.v1") or {}))
            results.extend(candidate_results)
            rows.extend(candidate_rows)
            for path in candidate_files:
                if not temporary_output and str(path).lower().endswith(".json"):
                    try:
                        with open(io_path(path), "r", encoding="utf-8") as source:
                            body = json.load(source)
                        if (isinstance(body, dict) and body.get("schema_version") == "canonical_result_bundle.v1"
                                and [item.get("strategy_id") for item in body.get("candidates", [])] == [expected_candidate_id]):
                            continue
                    except (OSError, ValueError, TypeError):
                        pass
                exported_files.append(path)
        if len(results) != len(variants) or len(rows) != len(variants):
            return None
        if not temporary_output:
            from backtester.SequentialMatrixAssembly_backtester import assemble_sequential_full_indexes
            metadata = assemble_sequential_full_indexes(singleton_parts, managed_root=Path(str(output_dir_raw)).resolve(), storage_run_id=storage_run_id,
                source_content_hash=market_data_bundle.content_hash)
            self._last_shared_artifact_metadata = metadata
            combined = load_candidate_detail_index(metadata, managed_root=Path(str(output_dir_raw)).resolve())
            exported_files.append(metadata["index_path"])
            exported_files.extend(path for paths in combined["table_paths"].values() for path in paths)
        return results, rows, list(dict.fromkeys(exported_files))

    def _resolved_engine_requests_for_variants(
        self,
        *,
        engine_request: Dict[str, Any],
        variants: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        perpetual_model = _dict_or_empty(engine_request.get("simulation")).get(
            "perpetual_execution_spec"
        )
        if perpetual_model is not None:
            from backtester.PerpetualConfig_backtester import (
                authoring_model, bind_model, validate_request_binding,
            )
            validate_request_binding(engine_request)
            perpetual_authoring = authoring_model(perpetual_model)
        requests: List[Dict[str, Any]] = []
        base_strategy = _dict_or_empty(engine_request.get("strategy"))
        base_workflow = _dict_or_empty(engine_request.get("workflow"))
        base_strategy_id = str(base_strategy.get("base_strategy_id") or "").strip()
        workflow_id = str(base_workflow.get("workflow_id") or "").strip()
        exact_flags = ["_allocation_search_request" in _dict_or_empty(v.get("config")) for v in variants]
        if any(exact_flags) and not all(exact_flags):
            raise ValueError("allocation search variants require exact requests")
        search_target = None
        for variant in variants:
            variant_config = _dict_or_empty(variant.get("config"))
            resolved = _dict_or_empty(variant_config.get("resolved_params"))
            exact = variant_config.get("_allocation_search_request")
            if "_allocation_search_request" in variant_config:
                target = variant_config.get("_allocation_search_target")
                if (not isinstance(exact, dict) or not isinstance(target, dict)
                    or (target.get("target") == "allocation" and set(target) != {"target"})
                    or (target.get("target") == "action" and set(target) != {"target", "action_index"})
                    or target.get("target") not in {"allocation", "action"}):
                    raise ValueError("allocation search exact request or target is invalid")
                if search_target is None:
                    search_target = copy.deepcopy(target)
                if target != search_target:
                    raise ValueError("allocation search target differs across variants")
                validate_engine_request(exact)
                suffix = canonical_parameter_suffix(resolved)
                candidate_id = validate_canonical_candidate_id(
                    variant.get("candidate_id"), base_strategy_id=base_strategy_id,
                    workflow_id=workflow_id, parameter_suffix=suffix,
                )
                if (exact.get("strategy", {}).get("strategy_id") != candidate_id
                    or exact.get("workflow", {}).get("resolved_parameters") != resolved
                    or exact.get("request_id") != variant_config.get("engine_request_id")
                    or exact.get("request_hash") != variant_config.get("engine_request_hash")):
                    raise ValueError("allocation search candidate request identity differs")
                expected_config = self._portfolio_config_from_normalized(strategy_run_from_engine_request(exact))
                if any(variant_config.get(key) != value for key, value in expected_config.items()
                       if key not in {"strategy_id", "resolved_params"}):
                    raise ValueError("allocation search candidate request differs beyond weights")
                before, after = copy.deepcopy(engine_request), copy.deepcopy(exact)
                for item in (before, after):
                    item.pop("request_id", None)
                    item.pop("request_hash", None)
                    item["strategy"].pop("strategy_id", None)
                    item["lineage"].pop("source_config_hash", None)
                    item["workflow"].pop("resolved_parameters", None)
                if target["target"] == "allocation":
                    expected = exact["strategy"]["decision_plan"]["allocation"]["weights"]
                    actual = variant_config.get("allocation", {}).get("weights")
                    before["strategy"]["decision_plan"]["allocation"]["weights"] = None
                    after["strategy"]["decision_plan"]["allocation"]["weights"] = None
                else:
                    index = target.get("action_index")
                    if isinstance(index, bool) or not isinstance(index, int) or index < 0:
                        raise ValueError("allocation search action index is invalid")
                    try:
                        expected = exact["simulation"]["fill_model"]["actions"][index]["weights"]
                        actual = variant_config["execution"]["actions"][index]["weights"]
                        before["simulation"]["fill_model"]["actions"][index]["weights"] = None
                        after["simulation"]["fill_model"]["actions"][index]["weights"] = None
                        actions = exact["simulation"]["fill_model"]["actions"]
                        first_rebalance = next((i for i, action in enumerate(actions) if str(action.get("signal") or "").lower() == "rebalance"), None)
                        if first_rebalance == index:
                            if exact["simulation"]["fill_model"].get("baseline_weights") != expected:
                                raise ValueError("allocation search baseline weights differ")
                            before["simulation"]["fill_model"]["baseline_weights"] = None
                            after["simulation"]["fill_model"]["baseline_weights"] = None
                    except (KeyError, IndexError, TypeError) as exc:
                        raise ValueError("allocation search action target differs") from exc
                if expected != actual or before != after:
                    raise ValueError("allocation search candidate request differs beyond weights")
                requests.append(copy.deepcopy(exact))
                continue
            if search_target is not None:
                raise ValueError("allocation search variants require exact requests")
            request = copy.deepcopy(engine_request)
            workflow = _dict_or_empty(request.get("workflow"))
            workflow["resolved_parameters"] = copy.deepcopy(resolved)
            if _dict_or_empty(request.get("simulation")).get("cash_quantity_capability") is not None:
                scope = str(workflow.get("run_scope") or "")
                if workflow_id == "single_backtest" and scope == "single":
                    workflow["run_scope"] = "single"
                elif workflow_id == "parameter_matrix" and scope in {"single", "matrix_batch"}:
                    workflow["run_scope"] = "single"
                elif workflow_id in {"walk_forward_analysis", "rolling_validation"} and scope in {
                    "validation_train_window", "validation_test_window"
                }:
                    pass
                else:
                    raise ValueError("cash variant workflow and run_scope are incompatible")
            request["workflow"] = workflow
            suffix = canonical_parameter_suffix(resolved)
            candidate_id = str(variant.get("candidate_id") or "").strip()
            if candidate_id:
                validate_canonical_candidate_id(
                    candidate_id,
                    base_strategy_id=base_strategy_id,
                    workflow_id=workflow_id,
                    parameter_suffix=suffix,
                )
            else:
                candidate_id = canonical_candidate_id(
                    base_strategy_id,
                    workflow_id,
                    suffix,
                )
            variant_config["strategy_id"] = candidate_id
            request_strategy = _dict_or_empty(request.get("strategy"))
            request_strategy["strategy_id"] = candidate_id
            request["strategy"] = request_strategy
            request["request_id"] = str(
                variant_config.get("engine_request_id") or candidate_id
            )
            if perpetual_model is not None:
                account = request["simulation"]["account"]
                request["simulation"]["perpetual_execution_spec"] = bind_model(
                    perpetual_authoring, request["request_id"], candidate_id,
                    account["base_currency"], request["data_requirements"]["symbols"][0],
                    account["starting_balance_atoms"],
                )
            request["request_hash"] = engine_request_hash(request)
            validate_engine_request(request)
            requests.append(request)
        return requests

    def _build_multi_asset_rust_direct_bundle_outputs(
        self,
        *,
        artifact_bundle: Dict[str, Any],
        variants: List[Dict[str, Any]],
        items: List[Any],
        assets: List[str],
        cost_rate: float,
        accounting_fast_path: str,
        accounting_backend: str,
        accounting_kernel: str,
        metric_source: str,
        extra_validation_fields: Optional[Dict[str, Any]] = None,
        per_candidate_validation_fields: Optional[Dict[str, Dict[str, Any]]] = None,
        log_message: str = "Rust direct bundle covered",
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        return self._build_rust_direct_bundle_outputs(
            artifact_bundle=artifact_bundle,
            variants=variants,
            items=items,
            cost_rate=cost_rate,
            accounting_fast_path=accounting_fast_path,
            accounting_backend=accounting_backend,
            accounting_kernel=accounting_kernel,
            metric_source=metric_source,
            extra_validation_fields=extra_validation_fields,
            per_candidate_validation_fields=per_candidate_validation_fields,
            log_message=log_message,
            result_builder=lambda item,
            variant_config: self._multi_asset_result_from_rust_compact(
                item=item,
                assets=assets,
                config=variant_config,
                cost_rate=cost_rate,
                artifact_bundle=artifact_bundle,
                accounting_fast_path=accounting_fast_path,
                accounting_backend=accounting_backend,
                accounting_kernel=accounting_kernel,
            ),
        )

    def _build_rust_direct_bundle_outputs(
        self,
        *,
        artifact_bundle: Dict[str, Any],
        variants: List[Dict[str, Any]],
        items: List[Any],
        cost_rate: float,
        result_builder: Callable[
            [Dict[str, Any], Dict[str, Any]], MultiAssetBacktestResult
        ],
        accounting_fast_path: str = "single_asset_next_open_timeline_rust_direct_bundle",
        accounting_backend: str = "rust_timeline",
        accounting_kernel: str = "rust_timeline_v1",
        metric_source: str = "rust_direct_artifact_bundle",
        extra_validation_fields: Optional[Dict[str, Any]] = None,
        per_candidate_validation_fields: Optional[Dict[str, Dict[str, Any]]] = None,
        log_message: str = "Rust direct bundle covered",
    ) -> Optional[
        tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]], List[str]]
    ]:
        if len(items) != len(variants):
            return None
        results: List[MultiAssetBacktestResult] = []
        rows: List[Dict[str, Any]] = []
        extra_validation_fields = dict(extra_validation_fields or {})
        per_candidate_validation_fields = dict(per_candidate_validation_fields or {})
        exported_files = self._export_rust_direct_signal_bundle_metadata(
            artifact_bundle=artifact_bundle,
            items=items,
            variants=variants,
            cost_rate=cost_rate,
            accounting_fast_path=accounting_fast_path,
            accounting_backend=accounting_backend,
            accounting_kernel=accounting_kernel,
        )
        for variant, item in zip(variants, items):
            if not isinstance(item, dict):
                return None
            variant_config = dict(variant.get("config") or {})
            result = result_builder(item, variant_config)
            result.validation_report.update(extra_validation_fields)
            row = self._portfolio_matrix_row_from_rust_compact(
                item=item,
                config=variant_config,
                metric_source=metric_source,
            )
            canonical_strategy_id = self._row_strategy_id(row)
            candidate_fields = per_candidate_validation_fields.get(
                canonical_strategy_id, {}
            )
            result.validation_report.update(candidate_fields)
            row.update(copy.deepcopy(candidate_fields))
            result.strategy_id = canonical_strategy_id
            if isinstance(result.config, dict):
                result.config["strategy_id"] = canonical_strategy_id
            results.append(result)
            rows.append(row)
        self.logger.info(
            "%s %s variants with %s files",
            log_message,
            len(results),
            len(exported_files),
        )
        return results, rows, exported_files


    def _multi_asset_result_from_rust_compact(
        self,
        *,
        item: Dict[str, Any],
        assets: List[str],
        config: Dict[str, Any],
        cost_rate: float,
        artifact_bundle: Dict[str, Any],
        accounting_fast_path: str,
        accounting_backend: str = "rust_timeline",
        accounting_kernel: str = "rust_timeline_v1",
        result_table_kernel: str = "rust_arrow_parquet_bundle.v1",
    ) -> MultiAssetBacktestResult:
        strategy_id = self._required_matching_candidate_id(item=item, config=config)
        validation_report = self._single_asset_rust_direct_validation_report(
            item=item,
            cost_rate=cost_rate,
            artifact_bundle=artifact_bundle,
            accounting_fast_path=accounting_fast_path,
            accounting_backend=accounting_backend,
            accounting_kernel=accounting_kernel,
            result_table_kernel=result_table_kernel,
            config=config,
        )
        result_config = dict(config)
        result_config["strategy_id"] = strategy_id
        asset_ledger = load_asset_ledger_frames(
            candidate_id=strategy_id,
            row_counts=validation_report["result_validation"].get("table_row_counts", {}),
            read_table=lambda name: self._artifact_bundle_frame(
                artifact_bundle, name, candidate_id=strategy_id, predicate_filter=True
            ),
        )
        artifact_equity_curve = self._artifact_bundle_frame(
            artifact_bundle, "equity_curve", candidate_id=strategy_id
        )
        if artifact_equity_curve.empty:
            raise RuntimeError(
                f"Rust artifact bundle has no equity_curve rows for candidate {strategy_id}"
            )
        return MultiAssetBacktestResult(
            strategy_id=strategy_id,
            equity_curve=artifact_equity_curve,
            holdings=self._artifact_bundle_frame(
                artifact_bundle, "holdings", candidate_id=strategy_id
            ),
            rebalance_audit=self._artifact_bundle_frame(
                artifact_bundle, "rebalance_audit", candidate_id=strategy_id
            ),
            rebalance_trades=self._artifact_bundle_frame(
                artifact_bundle, "rebalance_trades", candidate_id=strategy_id
            ),
            feature_cache={
                "computed": self._computed_field_count(result_config),
                "rust_full_batch": 1,
                "rust_direct_artifacts": 1,
            },
            config=result_config,
            asset_ledger=asset_ledger,
            validation_report=validation_report,
            risk_gate_events=self._artifact_bundle_frame(
                artifact_bundle, "risk_gate_events", candidate_id=strategy_id
            ),
            execution_equity_curve=self._artifact_bundle_frame(
                artifact_bundle,
                "execution_equity_curve",
                candidate_id=strategy_id,
            ),
        )

    def _single_asset_rust_direct_validation_report(
        self,
        *,
        item: Dict[str, Any],
        cost_rate: float,
        artifact_bundle: Dict[str, Any],
        config: Optional[Dict[str, Any]] = None,
        accounting_fast_path: str = "single_asset_next_open_timeline_rust_direct_bundle",
        accounting_backend: str = "rust_timeline",
        accounting_kernel: str = "rust_timeline_v1",
        result_table_kernel: str = "rust_arrow_parquet_bundle.v1",
    ) -> Dict[str, Any]:
        active_rebalances = self._required_nonnegative_int(
            item.get("active_rebalances"),
            field="Rust compact result active_rebalances",
        )
        average_turnover = self._required_finite_float(
            item.get("average_turnover"),
            field="Rust compact result average_turnover",
            minimum=0.0,
        )
        active_turnover = max(0.0, active_rebalances * average_turnover)
        risk_gate_events = self._artifact_bundle_frame(
            artifact_bundle, "risk_gate_events"
        )
        risk_gate_column = None
        for candidate in ("gate", "Gate"):
            if (
                isinstance(risk_gate_events, pd.DataFrame)
                and candidate in risk_gate_events.columns
            ):
                risk_gate_column = candidate
                break
        gates_triggered = []
        if risk_gate_column is not None:
            gates_triggered = [
                str(value)
                for value in risk_gate_events[risk_gate_column]
                .dropna()
                .astype(str)
                .tolist()
                if str(value).strip()
            ]
        configured_gates = sorted(set(gates_triggered))
        cost_status = "not_configured"
        if cost_rate > 0.0 and active_turnover > 1e-12:
            cost_status = "accounted_in_rust_artifact_bundle"
        elif cost_rate > 0.0:
            cost_status = "no_turnover"
        result_validation = self._required_result_validation(
            item.get("result_validation")
        )
        bounded_artifact_reference = {
            key: artifact_bundle.get(key)
            for key in (
                "schema_version",
                "artifact_type",
                "run_id",
                "candidate_count",
                "candidate_index_schema",
                "candidate_index_path",
                "candidate_index_content_hash",
                "candidate_index_hash_algorithm",
            )
            if artifact_bundle.get(key) is not None
        }
        validation_report = {
            "schema_version": "multi_asset_run_validation.v1",
            "status": "valid",
            "execution_model": "unified_timeline_v1",
            "accounting_backend": accounting_backend,
            "accounting_fast_path": accounting_fast_path,
            "accounting_kernel": accounting_kernel,
            "result_table_kernel": result_table_kernel,
            # Keep validation reports bounded.  Candidate table paths are resolved
            # server-side through the canonical Parquet index, never copied into
            # every candidate's JSON report.
            "rust_artifact_bundle": bounded_artifact_reference,
            "result_validation": result_validation,
            "rust_timeline_accounting_summary": {
                "schema_version": "rust_timeline_accounting_summary.v1",
                "status": "executed",
                "final_equity": item.get("final_equity"),
                "total_return": item.get("total_return"),
                "active_rebalances": item.get("active_rebalances"),
                "average_turnover": item.get("average_turnover"),
                "intraday_max_drawdown": item.get("intraday_max_drawdown"),
                "result_table_kernel": result_table_kernel,
            },
            "cost_accounting": {
                "schema_version": "cost_accounting_validation.v1",
                "status": cost_status,
                "configured_cost_rate": max(0.0, float(cost_rate)),
                "active_turnover_estimate": active_turnover,
            },
            "risk_gate_summary": {
                "schema_version": "risk_gate_summary.v1",
                "event_count": int(len(risk_gate_events))
                if isinstance(risk_gate_events, pd.DataFrame)
                else 0,
                "gates_triggered": configured_gates,
                "enabled": bool(configured_gates),
                "configured_gates": configured_gates,
            },
        }
        validation_report.update(self._planner_runtime_report_metadata(config=config))
        return validation_report

    @staticmethod
    def _required_result_validation(payload: Any) -> Dict[str, Any]:
        report = _dict_or_empty(payload)
        result_hash = str(report.get("result_hash") or "")
        if (
            report.get("schema_version") != "result_validation_report.v1"
            or report.get("status") != "valid"
            or len(result_hash) != 64
            or any(character not in "0123456789abcdef" for character in result_hash)
        ):
            raise ValueError("Rust result is missing a valid ResultValidationReport.v1")
        return report

    def _portfolio_matrix_row_from_rust_compact(
        self,
        *,
        item: Dict[str, Any],
        config: Dict[str, Any],
        metric_source: str = "rust_direct_artifact_bundle",
    ) -> Dict[str, Any]:
        params = _dict_or_empty(config.get("resolved_params"))
        if not params:
            params = _dict_or_empty(item.get("resolved_params"))
        strategy_id = self._required_matching_candidate_id(item=item, config=config)
        active_rebalances = self._required_nonnegative_int(
            item.get("active_rebalances"),
            field="Rust compact result active_rebalances",
        )
        return {
            "backtest_id": strategy_id,
            "strategy_id": strategy_id,
            "label": strategy_id,
            "semantic_combo": {str(key): value for key, value in params.items()},
            "semantic_fields": [str(key) for key in params.keys()],
            "result_type": "portfolio",
            "result_materialization": "full",
            "artifact_available": True,
            "metric_source": metric_source,
            "final_equity": self._required_finite_float(
                item.get("final_equity"),
                field="Rust compact result final_equity",
                minimum=0.0,
                minimum_inclusive=False,
            ),
            "total_return": self._required_finite_float(
                item.get("total_return"),
                field="Rust compact result total_return",
            ),
            "cagr": self._finite_or_none(item.get("cagr")),
            "sharpe": self._finite_or_none(item.get("sharpe")),
            "max_drawdown": self._finite_or_none(item.get("max_drawdown")),
            "intraday_max_drawdown": self._finite_or_none(
                item.get("intraday_max_drawdown")
            ),
            "rebalance_count": active_rebalances,
            "trade_count": active_rebalances,
            "avg_turnover": self._required_finite_float(
                item.get("average_turnover"),
                field="Rust compact result average_turnover",
                minimum=0.0,
            ),
            "avg_gross_exposure": self._required_finite_float(
                item.get("average_gross_exposure"),
                field="Rust compact result average_gross_exposure",
                minimum=0.0,
            ),
            "exposure_ratio": self._finite_or_none(item.get("exposure_ratio")),
            "nonzero_return_days": (
                self._required_nonnegative_int(
                    item.get("nonzero_return_days"),
                    field="Rust compact result nonzero_return_days",
                )
                if item.get("nonzero_return_days") is not None
                else None
            ),
            "days": self._required_nonnegative_int(
                item.get("days"),
                field="Rust compact result days",
                minimum=1,
            ),
            "result_validation": self._required_result_validation(
                item.get("result_validation")
            ),
        }

    def _export_rust_direct_signal_bundle_metadata(
        self,
        *,
        artifact_bundle: Dict[str, Any],
        items: List[Any],
        variants: List[Dict[str, Any]],
        cost_rate: float,
        accounting_fast_path: str = "single_asset_next_open_timeline_rust_direct_bundle",
        accounting_backend: str = "rust_timeline",
        accounting_kernel: str = "rust_timeline_v1",
        result_table_kernel: str = "rust_arrow_parquet_bundle.v1",
    ) -> List[str]:
        bundle_parts = _dict_or_empty(artifact_bundle.get("bundle_parts"))
        bundle_paths: Dict[str, Any] = {}
        for key, value in _dict_or_empty(artifact_bundle.get("bundle_paths")).items():
            parts = bundle_parts.get(key)
            if isinstance(parts, list) and parts:
                bundle_paths[str(key)] = [str(item) for item in parts if str(item).strip()]
            elif str(value).strip():
                bundle_paths[str(key)] = str(value)
        output_dir = self._rust_bundle_output_dir(bundle_paths)
        run_id = str(artifact_bundle.get("run_id") or "portfolio_matrix")
        # Shared tables already have a unique per-run directory. Repeating
        # a long strategy identity here exceeds Windows absolute path limits.
        output_stem = (
            "shared" if output_dir.name.endswith("_shared_parts")
            else bounded_filename_stem(run_id, max_length=96, fallback="portfolio_matrix")
        )
        candidates = []
        for variant, item in zip(variants, items):
            if not isinstance(item, dict):
                continue
            config = dict(variant.get("config") or {})
            candidate_id = self._required_matching_candidate_id(
                item=item, config=config
            )
            validation_report = self._single_asset_rust_direct_validation_report(
                item=item,
                cost_rate=cost_rate,
                artifact_bundle=artifact_bundle,
                config=config,
                accounting_fast_path=accounting_fast_path,
                accounting_backend=accounting_backend,
                accounting_kernel=accounting_kernel,
                result_table_kernel=result_table_kernel,
            )
            candidates.append(
                {
                    "schema_version": "multi_asset_portfolio_export.v1",
                    "artifact_type": "multi_asset_portfolio_backtest",
                    "strategy_id": candidate_id,
                    "run_id": candidate_id,
                    "row_counts": {},
                    "summary": {
                        "start_equity": 100.0,
                        "end_equity": item.get("final_equity"),
                        "total_return": item.get("total_return"),
                        "rebalance_count": item.get("active_rebalances"),
                    },
                    "feature_cache": {
                        "computed": self._computed_field_count(config),
                        "rust_full_batch": 1,
                        "rust_direct_artifacts": 1,
                    },
                    "run_validation": validation_report,
                    "universe_provenance": {},
                    "factor_feature_audit": {},
                    "config": config,
                }
            )
        table_paths = {
            key: value
            for key, value in bundle_paths.items()
            if key
            in {
                "equity_curve",
                "execution_equity_curve",
                "holdings",
                "rebalance_audit",
                "rebalance_trades",
                "risk_gate_events",
                "asset_trade_ledger",
                "asset_fill_ledger",
                "asset_ledger_summary",
                "asset_pnl_ledger",
            }
        }
        artifact_paths = [
            str(path)
            for value in table_paths.values()
            for path in (value if isinstance(value, list) else [value])
        ]
        candidate_index_path = str(
            artifact_bundle.get("candidate_index_path") or ""
        ).strip()
        if candidate_index_path:
            # The compact index is the sole shared-detail reference in JSON.
            # Avoid repeating every candidate table path in metadata and
            # validation reports.
            table_paths = {}
            artifact_paths = [candidate_index_path]
        metadata_path = output_dir / f"{output_stem}_portfolio_matrix_metadata.json"
        metadata_payload = build_canonical_result_bundle(
            run_id=run_id,
            candidates=candidates,
            table_paths=table_paths,
            artifact_paths=artifact_paths,
            artifact_type="multi_asset_portfolio_matrix_bundle",
            result_table_kernel="rust_arrow_parquet_bundle.v1",
        )
        Path(io_path(metadata_path)).write_text(
            json.dumps(metadata_payload, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8",
        )
        artifact_paths.append(str(metadata_path))

        validation_path = (
            output_dir / f"{output_stem}_portfolio_matrix_run_validation_report.json"
        )
        validation_payload = {
            "schema_version": "multi_asset_portfolio_bundle_validation.v1",
            "contract_id": "lo2cin4bt-multi-asset-portfolio-bundle-validation-v1",
            "run_id": run_id,
            "candidate_count": len(candidates),
            "bundle_paths": table_paths,
            "artifact_paths": list(artifact_paths),
            "result_table_kernel": "rust_arrow_parquet_bundle.v1",
            "candidates": [
                {
                    "strategy_id": validate_canonical_candidate_id(
                        candidate.get("strategy_id")
                    ),
                    "run_validation": candidate.get("run_validation"),
                    "artifact_consistency": {},
                }
                for candidate in candidates
            ],
        }
        Path(io_path(validation_path)).write_text(
            json.dumps(validation_payload, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8",
        )
        artifact_paths.append(str(validation_path))
        return artifact_paths

    @staticmethod
    def _direct_artifacts_request(
        export_config: Optional[Dict[str, Any]],
    ) -> tuple[bool, Any]:
        output_dir_raw = (
            export_config.get("output_dir") if isinstance(export_config, dict) else None
        )
        enabled = bool(str(output_dir_raw or "").strip()) and bool(
            _dict_or_empty(export_config).get("rust_direct_artifacts", True)
        )
        return enabled, output_dir_raw

    @staticmethod
    def _build_shared_approved_path_set(
        shared_locator_context: Dict[str, Any],
    ) -> frozenset[Path]:
        """Resolve the run-wide approved table set once per grouped batch."""

        return frozenset(
            Path(str(path)).resolve()
            for path in shared_locator_context.get("approved_paths", [])
            if str(path).strip()
        )

    def _capture_shared_artifact_metadata(
        self,
        *,
        artifact_bundle: Dict[str, Any],
        managed_root: Path,
        expected_candidate_ids: set[str],
    ) -> Dict[str, Any]:
        """Capture one validated, bounded reference to Rust-owned detail tables."""

        raw_locator_path = str(artifact_bundle.get("locator_path") or "").strip()
        expected_run_id = str(artifact_bundle.get("run_id") or "").strip()
        if not raw_locator_path or not expected_run_id:
            raise CandidateDetailLocatorError(
                "artifact_locator_missing",
                "Rust result bundle is missing its shared artifact locator",
            )
        locator_path = Path(raw_locator_path)
        context = load_validated_shared_locator(
            locator_path,
            managed_root=managed_root,
            expected_run_id=expected_run_id,
            expected_candidate_count=len(expected_candidate_ids),
        )
        if set(context["candidate_refs"]) != expected_candidate_ids:
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch",
                "Rust shared result locator candidate identity is invalid",
            )
        metadata = write_candidate_detail_index(context, managed_root=managed_root)
        artifact_bundle.pop("locator_path", None)
        artifact_bundle["candidate_index_schema"] = metadata["index_schema"]
        artifact_bundle["candidate_index_path"] = metadata["index_path"]
        artifact_bundle["candidate_index_content_hash"] = metadata[
            "index_content_hash"
        ]
        self._last_shared_artifact_metadata = metadata
        return copy.deepcopy(metadata)

    @staticmethod
    def _validate_shared_candidate_table_refs(
        candidate_ref: Any,
        approved_paths: frozenset[Path],
    ) -> set[Path]:
        """Resolve and validate only one candidate's table references."""

        candidate_tables = (
            _dict_or_empty(candidate_ref).get("tables")
            if isinstance(candidate_ref, dict)
            else {}
        )
        candidate_paths = {
            Path(str(ref.get("path"))).resolve()
            for ref in _dict_or_empty(candidate_tables).values()
            if isinstance(ref, dict) and str(ref.get("path") or "").strip()
        }
        if not candidate_paths:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "Rust shared result locator candidate has no table refs",
            )
        if not candidate_paths.issubset(approved_paths):
            raise CandidateDetailLocatorError(
                "artifact_path_escape",
                "Rust shared result descriptor table is not declared by locator",
            )
        return candidate_paths

    @staticmethod
    def _validate_summary_only_artifact_bundle(
        *,
        artifact_bundle: Dict[str, Any],
        descriptors: List[Any],
        variants: List[Dict[str, Any]],
        run_id_base: str,
        storage_run_id: str,
        output_root: Path,
    ) -> None:
        """Validate durable detail metadata without loading detail tables.

        ``summary_only`` describes the transport payload, not the persistence
        policy.  Rust therefore returns compact rows plus the bundle metadata
        and per-candidate locator descriptors for the already-written tables.
        """

        if not artifact_bundle:
            raise CandidateDetailLocatorError(
                "artifact_locator_missing",
                "Rust summary-only batch did not return durable artifact metadata",
            )
        if artifact_bundle.get("schema_version") != "rust_portfolio_result_bundle.v1":
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "Rust summary-only artifact bundle schema is invalid",
            )
        if artifact_bundle.get("artifact_type") != "rust_single_asset_signal_matrix_bundle":
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "Rust summary-only artifact bundle type is invalid",
            )
        known_canonical_ids: List[str] = []
        for variant in variants:
            if not isinstance(variant, dict):
                continue
            candidate_id = variant.get("candidate_id")
            config = variant.get("config")
            if not candidate_id and isinstance(config, dict):
                candidate_id = config.get("candidate_id") or config.get("strategy_id")
            if str(candidate_id or "").strip():
                known_canonical_ids.append(str(candidate_id).strip())
        try:
            validate_artifact_run_identity(
                run_id_base,
                artifact_bundle.get("run_id"),
                expected_storage_run_id=storage_run_id,
                known_canonical_ids=known_canonical_ids,
            )
        except ValueError as exc:
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch", str(exc)
            ) from exc
        if artifact_bundle.get("candidate_count") != len(variants):
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch",
                "Rust summary-only artifact bundle candidate count is invalid",
            )
        if len(descriptors) != len(variants):
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "Rust summary-only batch returned incomplete candidate artifact index",
            )

        bundle_paths = _dict_or_empty(artifact_bundle.get("bundle_paths"))
        bundle_parts = _dict_or_empty(artifact_bundle.get("bundle_parts"))
        listed_paths: List[str] = [str(path) for path in bundle_paths.values()]
        for raw_paths in bundle_parts.values():
            if not isinstance(raw_paths, list):
                raise CandidateDetailLocatorError(
                    "artifact_locator_invalid",
                    "Rust summary-only artifact bundle parts are invalid",
                )
            listed_paths.extend(str(path) for path in raw_paths)
        if not listed_paths:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "Rust summary-only artifact bundle has no table paths",
            )
        if any(
            isinstance(descriptor, dict)
            and str(descriptor.get("storage_mode") or "") == "shared_columnar"
            for descriptor in descriptors
        ):
            # The shared locator is the single source of truth for table path
            # containment and existence.  Do not walk the same run-wide list
            # here and then walk it again while loading the locator.
            return
        for raw_path in listed_paths:
            path = Path(raw_path)
            try:
                path.resolve().relative_to(output_root)
            except ValueError as exc:
                raise CandidateDetailLocatorError(
                    "artifact_path_escape",
                    "Rust summary-only artifact bundle path escapes managed output root",
                ) from exc
            if not path.is_file():
                raise CandidateDetailLocatorError(
                    "artifact_unavailable",
                    f"Rust summary-only artifact bundle path does not exist: {path}",
                )

    @staticmethod
    def _rust_bundle_output_dir(bundle_paths: Dict[str, Any]) -> Path:
        for raw_value in bundle_paths.values():
            raw_paths = raw_value if isinstance(raw_value, list) else [raw_value]
            raw_path = next((item for item in raw_paths if str(item).strip()), None)
            if raw_path is None:
                continue
            path = Path(str(raw_path))
            if path.parent:
                Path(io_path(path.parent)).mkdir(parents=True, exist_ok=True)
                return path.parent
        output_dir = Path(__file__).resolve().parent.parent / "outputs" / "portfolio"
        output_dir.mkdir(parents=True, exist_ok=True)
        return output_dir


    def _planner_runtime_report_metadata(
        self, *, config: Optional[Dict[str, Any]]
    ) -> Dict[str, Any]:
        if not isinstance(config, dict):
            return {}
        execution_plan = _dict_or_empty(config.get("execution_plan"))
        canonical = _dict_or_empty(execution_plan.get("canonical_runtime_plan"))
        profile_contract = _dict_or_empty(canonical.get("profile_contract"))
        platform = _dict_or_empty(config.get("platform"))
        parameter_domains = _dict_or_empty(config.get("parameter_domains"))
        metadata = {
            "strategy_profile_id": str(
                canonical.get("profile_id")
                or execution_plan.get("strategy_profile_id")
                or platform.get("strategy_profile_id")
                or ""
            ).strip(),
            "profile_contract_kind": str(
                profile_contract.get("contract_kind") or ""
            ).strip(),
            "workflow_id": str(
                canonical.get("workflow_id")
                or execution_plan.get("workflow_id")
                or platform.get("workflow_id")
                or ("parameter_matrix" if parameter_domains else "single_backtest")
                or ""
            ).strip(),
            "strategy_mode_id": str(
                canonical.get("strategy_mode_id")
                or execution_plan.get("strategy_mode_id")
                or platform.get("strategy_mode_id")
                or (
                    "multi_asset_portfolio"
                    if len(
                        list(
                            _dict_or_empty(config.get("universe")).get("symbols") or []
                        )
                    )
                    > 1
                    else ""
                )
                or ""
            ).strip(),
        }
        if not metadata["profile_contract_kind"]:
            inferred_contract_kind = self._infer_profile_contract_kind(config=config)
            if inferred_contract_kind:
                metadata["profile_contract_kind"] = inferred_contract_kind
        if not metadata["strategy_profile_id"]:
            metadata["strategy_profile_id"] = (
                self._strategy_profile_id_for_contract_kind(
                    metadata["profile_contract_kind"]
                )
            )
        timeline_compile_kind = self._planner_timeline_compile_kind(config=config)
        if timeline_compile_kind:
            metadata["timeline_compile_kind"] = timeline_compile_kind
        return metadata

    def _planner_timeline_compile_kind(self, *, config: Dict[str, Any]) -> str:
        execution_plan = _dict_or_empty(config.get("execution_plan"))
        canonical = _dict_or_empty(execution_plan.get("canonical_runtime_plan"))
        profile_contract = _dict_or_empty(canonical.get("profile_contract"))
        execution_shape = _dict_or_empty(canonical.get("execution_shape"))
        execution_cfg = _dict_or_empty(config.get("fill_model"))
        if not execution_cfg:
            execution_cfg = _dict_or_empty(config.get("execution"))
        actions = list(execution_cfg.get("actions") or [])
        timing = (
            str(execution_shape.get("timing") or execution_cfg.get("timing") or "")
            .strip()
            .lower()
        )
        contract_kind = str(
            profile_contract.get("contract_kind") or ""
        ).strip().lower() or self._infer_profile_contract_kind(config=config)

        if contract_kind in {"pair_spread", "multi_leg_event"}:
            return "explicit_actions"
        if self._supports_single_asset_calendar_same_session_full_batch(config):
            return "same_session"
        if self._calendar_overlay_spec(config) is not None:
            return "calendar_event_overlay"
        if timing != "timeline":
            return ""
        if self._is_next_bar_after_signal_timeline(actions):
            return "next_bar_after_signal"
        if actions:
            return "explicit_actions"
        return "rebalance_default"

    @staticmethod
    def _required_matching_candidate_id(
        *,
        item: Dict[str, Any],
        config: Dict[str, Any],
    ) -> str:
        candidate_id = str(item.get("candidate_id") or "").strip()
        if not candidate_id:
            raise ValueError("Rust compact result candidate_id is required")
        validate_canonical_candidate_id(candidate_id)
        strategy_id = str(config.get("strategy_id") or "").strip()
        if strategy_id != candidate_id:
            raise ValueError(
                "Rust compact result candidate_id does not match Python strategy_id"
            )
        return candidate_id

    @staticmethod
    def _required_config_candidate_id(config: Dict[str, Any]) -> str:
        candidate_id = str(config.get("strategy_id") or "").strip()
        if not candidate_id:
            raise ValueError("Python config strategy_id is required")
        return validate_canonical_candidate_id(candidate_id)

    def _infer_profile_contract_kind(self, *, config: Dict[str, Any]) -> str:
        execution_cfg = _dict_or_empty(config.get("fill_model"))
        if not execution_cfg:
            execution_cfg = _dict_or_empty(config.get("execution"))
        actions = [
            item
            for item in _list_or_empty(execution_cfg.get("actions"))
            if isinstance(item, dict)
        ]
        if not actions:
            return ""
        if self._calendar_overlay_spec(config) is not None:
            has_negative_weight = any(
                self._required_finite_float(
                    weight,
                    field="execution action weight",
                )
                < 0.0
                for action in actions
                for weight in _dict_or_empty(action.get("weights")).values()
            )
            if has_negative_weight:
                return "pair_spread"
        if len(actions) >= 3:
            signals = {
                str(action.get("signal") or "").strip().lower() for action in actions
            }
            if "rebalance" in signals and "entry" in signals:
                return "multi_leg_event"
        return ""

    @staticmethod
    def _strategy_profile_id_for_contract_kind(contract_kind: str) -> str:
        normalized = str(contract_kind or "").strip().lower()
        if normalized == "pair_spread":
            return "pair_spread_portfolio"
        if normalized == "multi_leg_event":
            return "multi_leg_event_portfolio"
        return ""

    @staticmethod
    def _is_next_bar_after_signal_timeline(actions: List[Any]) -> bool:
        normalized: List[tuple[str, int, str, str]] = []
        for item in actions:
            if not isinstance(item, dict):
                return False
            normalized.append(
                (
                    str(item.get("signal") or "").strip().lower(),
                    int(item.get("offset_bars") or 0),
                    str(item.get("price") or "").strip().lower(),
                    str(item.get("action") or "").strip().lower(),
                )
            )
        return normalized == [
            ("entry", 1, "open", "enter"),
            ("exit", 1, "open", "exit"),
        ]


    def _portfolio_matrix_summary(
        self,
        *,
        rows: List[Dict[str, Any]],
        variant_count: int,
        retained_result_count: int,
        compact_result_count: int,
        workload_plan: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        return {
            "schema_version": "portfolio_matrix_summary.v1",
            "execution_model": "unified_timeline_v1",
            "summary_source": "runner",
            "variant_count": int(variant_count),
            "candidate_count": int(variant_count),
            "row_count": len(rows),
            "retained_result_count": int(retained_result_count),
            "compact_result_count": int(compact_result_count),
            "coverage": "all_candidates"
            if len(rows) == variant_count
            else "partial_candidates",
            "rows": rows,
            "workload_plan": dict(workload_plan or {}),
        }

    def _build_workload_plan(
        self,
        *,
        variants: List[Dict[str, Any]],
        market_data: Dict[str, pd.DataFrame],
        engine_request: Dict[str, Any],
        portfolio_config: Dict[str, Any],
        result_materialization: str,
    ) -> Dict[str, Any]:
        data_requirements = _dict_or_empty(engine_request.get("data_requirements"))
        symbols = _list_or_empty(data_requirements.get("symbols"))
        symbol_count = len(symbols) or len(market_data) or 1
        row_count = max(
            (
                len(frame)
                for frame in market_data.values()
                if isinstance(frame, pd.DataFrame)
            ),
            default=0,
        )
        simulation = _dict_or_empty(engine_request.get("simulation"))
        fill_model = _dict_or_empty(simulation.get("fill_model"))
        explicit_timeout = self._positive_int(fill_model.get("rust_timeout_seconds"))
        return build_matrix_workload_plan(
            candidate_count=len(variants),
            row_count=row_count,
            symbol_count=symbol_count,
            route="rust_runtime_route_authority",
            result_materialization=result_materialization,
            artifact_retention=self._matrix_result_retention_limit(
                variants=variants,
                portfolio_config=portfolio_config,
            ),
            explicit_timeout_seconds=explicit_timeout,
        ).to_dict()

    @classmethod
    def _select_result_materialization(
        cls,
        *,
        engine_request: Optional[Dict[str, Any]],
        market_data_bundle: Optional[MarketDataBundleV3],
        candidate_count: int,
        direct_artifacts_enabled: bool,
    ) -> str:
        """Reuse the central admission gate; Rust still owns route selection."""

        if not isinstance(engine_request, dict):
            return "full"
        manifest: Optional[Dict[str, Any]] = None
        if market_data_bundle is not None:
            market_data_bundle.validate_against_engine_request(engine_request)
            manifest = market_data_bundle.read_manifest()
        validate_sealed_v3_execution_route(engine_request, manifest)
        if _requested_asof_feature_ids(engine_request) and not (
            manifest is not None
            and _supports_rust_effective_context_route(engine_request, manifest)
        ):
            raise ExecutionCapabilityPreflightError(
                "execution_capability_unsupported_route",
                "asof matrix request is not admitted by the canonical Rust sealed route",
                details={"route": "supported_rust_v3_sealed_route"},
            )
        return preflight_execution_capability(
            engine_request,
            candidate_count=candidate_count,
            direct_artifacts_enabled=direct_artifacts_enabled,
        ).result_materialization

    @staticmethod
    def _empty_portfolio_matrix_summary() -> Dict[str, Any]:
        return {
            "schema_version": "portfolio_matrix_summary.v1",
            "execution_model": "unified_timeline_v1",
            "summary_source": "runner",
            "variant_count": 0,
            "candidate_count": 0,
            "row_count": 0,
            "retained_result_count": 0,
            "compact_result_count": 0,
            "coverage": "empty",
            "rows": [],
        }

    def _matrix_result_retention_limit(
        self,
        *,
        variants: List[Dict[str, Any]],
        portfolio_config: Dict[str, Any],
    ) -> Optional[int]:
        if len(variants) <= 1:
            return None
        first_config = dict((variants[0] or {}).get("config") or {})
        execution_cfg = _dict_or_empty(first_config.get("execution"))
        if not execution_cfg:
            execution_cfg = _dict_or_empty(portfolio_config.get("execution"))
        raw_limit = execution_cfg.get("matrix_result_retention")
        if raw_limit is None:
            return None
        try:
            limit = int(raw_limit)
        except (TypeError, ValueError):
            return None
        return max(0, limit)

    def _matrix_rust_batch_chunk_size(
        self,
        *,
        variants: List[Dict[str, Any]],
        portfolio_config: Dict[str, Any],
    ) -> int:
        if len(variants) <= 1:
            return len(variants)
        first_config = dict((variants[0] or {}).get("config") or {})
        execution_cfg = _dict_or_empty(first_config.get("execution"))
        if not execution_cfg:
            execution_cfg = _dict_or_empty(portfolio_config.get("execution"))
        raw_size = execution_cfg.get("rust_batch_chunk_size")
        if raw_size is None:
            return min(len(variants), 16)
        try:
            size = int(raw_size)
        except (TypeError, ValueError):
            return min(len(variants), 16)
        return min(len(variants), max(1, size))

    def _apply_matrix_result_retention(
        self,
        *,
        results: List[MultiAssetBacktestResult],
        rows: List[Dict[str, Any]],
        retention_limit: Optional[int],
    ) -> tuple[List[MultiAssetBacktestResult], List[Dict[str, Any]]]:
        if retention_limit is None or (
            retention_limit >= len(results) and len(rows) <= len(results)
        ):
            return results, rows
        retained_ids = self._retained_matrix_strategy_ids(
            rows=rows, retention_limit=retention_limit
        )
        retained_results = [
            result
            for result in results
            if self._required_result_candidate_id(result) in retained_ids
        ]
        retained_results.sort(
            key=lambda result: self._matrix_row_sort_key(
                self._row_by_strategy_id(
                    rows, self._required_result_candidate_id(result)
                )
            )
        )
        updated_rows: List[Dict[str, Any]] = []
        for row in rows:
            updated = dict(row)
            strategy_id = self._row_strategy_id(row)
            updated["result_materialization"] = (
                "full" if strategy_id in retained_ids else "summary_only"
            )
            updated_rows.append(updated)
        return retained_results, updated_rows

    @classmethod
    def _required_result_candidate_id(
        cls,
        result: MultiAssetBacktestResult,
    ) -> str:
        candidate_id = validate_canonical_candidate_id(result.strategy_id)
        config = result.config if isinstance(result.config, dict) else {}
        if cls._required_config_candidate_id(config) != candidate_id:
            raise ValueError(
                "Portfolio result Python strategy_id does not match result config"
            )
        return candidate_id

    def _retained_matrix_strategy_ids(
        self,
        *,
        rows: List[Dict[str, Any]],
        retention_limit: int,
    ) -> set[str]:
        if retention_limit <= 0:
            return set()
        ranked = sorted(
            (row for row in rows if isinstance(row, dict)),
            key=self._matrix_row_sort_key,
        )
        return {
            self._row_strategy_id(row)
            for row in ranked[:retention_limit]
            if self._row_strategy_id(row)
        }

    @staticmethod
    def _row_by_strategy_id(
        rows: List[Dict[str, Any]], strategy_id: str
    ) -> Dict[str, Any]:
        for row in rows:
            if UnifiedBacktestRunnerBacktester._row_strategy_id(row) == strategy_id:
                return dict(row)
        return {}

    def _matrix_row_sort_key(self, row: Dict[str, Any]) -> tuple[Any, ...]:
        sharpe = self._sort_desc_metric(row.get("sharpe"))
        final_equity = self._sort_desc_metric(row.get("final_equity"))
        total_return = self._sort_desc_metric(row.get("total_return"))
        cagr = self._sort_desc_metric(row.get("cagr"))
        strategy_id = self._row_strategy_id(row)
        return (sharpe, final_equity, total_return, cagr, strategy_id)

    @staticmethod
    def _sort_desc_metric(value: Any) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return float("inf")
        if not math.isfinite(parsed):
            return float("inf")
        return -parsed

    @staticmethod
    def _row_strategy_id(row: Dict[str, Any]) -> str:
        strategy_id = validate_canonical_candidate_id(row.get("strategy_id"))
        backtest_id = validate_canonical_candidate_id(row.get("backtest_id"))
        if strategy_id != backtest_id:
            raise ValueError("Portfolio Matrix strategy_id does not match backtest_id")
        return strategy_id


    @staticmethod
    def _finite_or_none(value: Any) -> Optional[float]:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        return parsed if math.isfinite(parsed) else None

    @staticmethod
    def _required_finite_float(
        value: Any,
        *,
        field: str,
        minimum: Optional[float] = None,
        minimum_inclusive: bool = True,
    ) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{field} must be present and numeric") from exc
        if not math.isfinite(parsed):
            raise ValueError(f"{field} must be finite")
        if minimum is not None:
            invalid = parsed < minimum if minimum_inclusive else parsed <= minimum
            if invalid:
                operator = ">=" if minimum_inclusive else ">"
                raise ValueError(f"{field} must be {operator} {minimum}")
        return parsed

    @classmethod
    def _required_nonnegative_int(
        cls,
        value: Any,
        *,
        field: str,
        minimum: int = 0,
    ) -> int:
        parsed = cls._required_finite_float(
            value,
            field=field,
            minimum=float(minimum),
        )
        integer = int(parsed)
        if parsed != float(integer):
            raise ValueError(f"{field} must be an integer")
        return integer


    @staticmethod
    def _artifact_bundle_frame(
        artifact_bundle: Dict[str, Any],
        table_name: str,
        *,
        candidate_id: str = "",
        predicate_filter: bool = False,
    ) -> pd.DataFrame:
        bundle_parts = _dict_or_empty(artifact_bundle.get("bundle_parts"))
        raw_value = bundle_parts.get(table_name)
        if not raw_value:
            raw_value = _dict_or_empty(artifact_bundle.get("bundle_paths")).get(table_name)
        raw_paths = raw_value if isinstance(raw_value, list) else [raw_value]
        paths = [
            Path(str(item))
            for item in raw_paths
            if item is not None and str(item).strip()
        ]
        if not paths:
            raise RuntimeError(
                f"Rust artifact bundle is missing table path: {table_name}"
            )
        try:
            frames = []
            for path in paths:
                if not io_is_file(path):
                    raise FileNotFoundError(f"Rust artifact table does not exist: {path}")
                if path.suffix.lower() == ".parquet":
                    filters = [("Backtest_id", "==", candidate_id)] if predicate_filter and candidate_id else None
                    frame = pd.read_parquet(io_path(path), filters=filters)
                elif path.suffix.lower() == ".csv":
                    frame = pd.read_csv(io_path(path))
                else:
                    raise ValueError(
                        f"Rust artifact table has unsupported format: {path.suffix}"
                    )
                if candidate_id:
                    validate_canonical_candidate_id(candidate_id)
                    if "Backtest_id" not in frame.columns:
                        raise ValueError(
                            f"Rust artifact table {table_name} is missing Backtest_id"
                        )
                    for artifact_candidate_id in (
                        frame["Backtest_id"].dropna().astype(str).unique()
                    ):
                        validate_canonical_candidate_id(artifact_candidate_id)
                    frame = frame.loc[
                        frame["Backtest_id"].astype(str) == str(candidate_id)
                    ].copy()
                frames.append(frame)
            frame = pd.concat(frames, ignore_index=True, sort=False) if len(frames) > 1 else frames[0]
            return frame
        except Exception as exc:
            raise RuntimeError(
                f"Unable to read Rust artifact table {paths[0]}: {exc}"
            ) from exc

    def _supports_single_asset_calendar_same_session_full_batch(
        self, config: Dict[str, Any]
    ) -> bool:
        execution = _dict_or_empty(config.get("execution"))
        actions = _list_or_empty(execution.get("actions"))
        normalized_actions = {
            (
                str(action.get("signal") or "").strip().lower(),
                str(action.get("action") or "").strip().lower(),
                int(action.get("offset_bars") or 0),
                str(action.get("price") or "").strip().lower(),
            )
            for action in actions
            if isinstance(action, dict)
        }
        if normalized_actions != {
            ("entry", "enter", 0, "open"),
            ("entry", "exit", 0, "close"),
        }:
            return False
        signals = _dict_or_empty(config.get("signals"))
        entry = _dict_or_empty(signals.get("entry"))
        if (
            str(entry.get("op") or "").strip().lower()
            != "calendar.nth_weekday_of_month"
        ):
            return False
        allocation = _dict_or_empty(config.get("allocation"))
        if str(allocation.get("method") or "").strip().lower() not in {
            "position_state",
        }:
            return False
        risk = _dict_or_empty(config.get("risk"))
        if bool(risk.get("allow_short", False)):
            return False
        symbols = [
            str(item).strip()
            for item in ((_dict_or_empty(config.get("universe")).get("symbols")) or [])
            if str(item).strip()
        ]
        return len(symbols) == 1

    def _calendar_overlay_spec(
        self,
        config: Dict[str, Any],
    ) -> Optional[tuple[List[str], Dict[str, float], Dict[str, float]]]:
        execution = _dict_or_empty(config.get("execution"))
        actions = [
            action
            for action in _list_or_empty(execution.get("actions"))
            if isinstance(action, dict)
        ]
        signals = _dict_or_empty(config.get("signals"))
        entry = _dict_or_empty(signals.get("entry"))
        if (
            str(entry.get("op") or "").strip().lower()
            != "calendar.nth_weekday_of_month"
        ):
            return None
        risk = _dict_or_empty(config.get("risk"))
        symbols = [
            str(item).strip()
            for item in ((_dict_or_empty(config.get("universe")).get("symbols")) or [])
            if str(item).strip()
        ]
        if len(symbols) < 2:
            return None

        baseline_weights: Optional[Dict[str, float]] = None
        event_weights: Optional[Dict[str, float]] = None
        close_restore_weights: Optional[Dict[str, float]] = None
        for action in actions:
            key = (
                str(action.get("signal") or "").strip().lower(),
                str(action.get("action") or "").strip().lower(),
                int(action.get("offset_bars") or 0),
                str(action.get("price") or "").strip().lower(),
            )
            weights = self._normalized_weight_map(action.get("weights"))
            if key == ("rebalance", "set_target_weights", 0, "open"):
                baseline_weights = weights
            elif key == ("entry", "set_target_weights", 0, "open"):
                event_weights = weights
            elif key == ("entry", "set_target_weights", 0, "close"):
                close_restore_weights = weights
            elif key == ("entry", "flatten", 0, "close"):
                close_restore_weights = {}
        if baseline_weights is None:
            baseline_weights = {}
        if event_weights is None or close_restore_weights is None:
            return None
        if baseline_weights != close_restore_weights:
            return None
        gross = sum(abs(value) for value in event_weights.values())
        max_gross = self._required_finite_float(
            risk.get("max_gross_exposure", 1.0),
            field="risk.max_gross_exposure",
            minimum=0.0,
            minimum_inclusive=False,
        )
        if gross > max_gross + 1e-12:
            return None
        return symbols, baseline_weights, event_weights

    @staticmethod
    def _normalized_weight_map(value: Any) -> Dict[str, float]:
        weights = _dict_or_empty(value)
        result: Dict[str, float] = {}
        for key, raw in weights.items():
            try:
                parsed = float(raw)
            except (TypeError, ValueError) as exc:
                raise ValueError(
                    f"execution action weight for {key} must be numeric"
                ) from exc
            if not math.isfinite(parsed):
                raise ValueError(f"execution action weight for {key} must be finite")
            if abs(parsed) > 1e-12:
                result[str(key)] = parsed
        return result


    @staticmethod
    def _positive_int(value: Any) -> Optional[int]:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return None
        return parsed if parsed > 0 else None

    def _portfolio_variants_for_workflow(
        self,
        *,
        portfolio_config: Dict[str, Any],
        raw_config: Dict[str, Any],
    ) -> List[Dict[str, Any]]:
        """Expand parameters only when the workflow explicitly asks for a matrix.

        A selected single run, WFA OOS pass, or rolling validation may carry
        parameter_domains for auditability.  Those domains must not implicitly
        fan out into a full matrix unless workflow_id=parameter_matrix.
        """

        platform = _dict_or_empty(raw_config.get("platform"))
        workflow_id = str(platform.get("workflow_id") or "").strip().lower()
        resolved_params = portfolio_config.get("resolved_params")
        if isinstance(resolved_params, dict) and resolved_params:
            params = dict(resolved_params)
            variant_config = self._replace_param_refs(
                copy.deepcopy(portfolio_config), params
            )
            variant_config["resolved_params"] = params
            suffix = canonical_parameter_suffix(params)
            return [{"config": variant_config, "suffix": suffix}]

        if workflow_id != "parameter_matrix":
            return [
                {
                    "config": dict(portfolio_config),
                    "suffix": CANDIDATE_ID_FIXED_SUFFIX,
                }
            ]

        return self.portfolio_variant_expander(portfolio_config)

    def _replace_param_refs(self, value: Any, params: Dict[str, Any]) -> Any:
        if isinstance(value, dict):
            if set(value.keys()) == {"param_ref"}:
                ref = str(value.get("param_ref"))
                return params.get(ref, value)
            return {
                key: self._replace_param_refs(item, params)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [self._replace_param_refs(item, params) for item in value]
        return value

    @staticmethod
    def _execution_plan(strategy_config: Dict[str, Any]) -> Dict[str, Any]:
        # This is the plan displayed for an already-admitted request. Its runtime window
        # belongs to that request and need not exist in the projected authoring document.
        return plan_strategy_execution(strategy_config)

    @staticmethod
    def _portfolio_config_from_normalized(config: Dict[str, Any]) -> Dict[str, Any]:
        config = normalize_strategy_run_document(config)
        metadata = _dict_or_empty(config.get("metadata"))
        data = _dict_or_empty(config.get("data"))
        fill_model = _dict_or_empty(config.get("fill_model"))
        execution = dict(fill_model)
        computed_fields = list(config.get("computed_fields") or [])
        return {
            "schema_version": "multi_asset_portfolio.v1",
            "strategy_id": validate_base_strategy_id(metadata.get("strategy_id")),
            "universe": dict(config.get("universe") or {}),
            "benchmark": data.get("benchmark"),
            "data_context": {
                "bar_time": copy.deepcopy(data["bar_time"]),
                "stream_binding": copy.deepcopy(data["stream_binding"]),
            },
            "indicator_cache": dict(config.get("indicator_cache") or {}),
            "factor_pipeline": dict(config.get("factor_pipeline") or {}),
            "indicators": computed_fields,
            "signals": dict(config.get("signals") or {}),
            "selection": dict(config.get("selection") or {}),
            "allocation": dict(config.get("allocation") or {}),
            "rebalance": dict(config.get("rebalance") or {}),
            "simulation": copy.deepcopy(dict(config.get("simulation") or {})),
            "execution": execution,
            "risk": dict(config.get("risk") or {}),
            "parameter_domains": dict(config.get("parameter_domains") or {}),
            "combo_limits": copy.deepcopy(config.get("combo_limits") or {}),
            "resolved_params": dict(config.get("resolved_params") or {}),
            "outputs": dict(config.get("outputs") or {}),
        }

    @staticmethod
    def _capabilities(*, symbol_count: int) -> Dict[str, Any]:
        return {
            "single_asset_as_portfolio": symbol_count == 1,
            "multi_asset": True,
            "calendar_rebalance": True,
            "position_state": True,
            "top_n_selection": True,
            "computed_field_rank_by": True,
            "portfolio_accounting": True,
            "vector_hybrid": True,
        }

    def _default_variant_expander(
        self, portfolio_config: Dict[str, Any]
    ) -> List[Dict[str, Any]]:
        domains = _dict_or_empty(portfolio_config.get("parameter_domains"))
        selection = _dict_or_empty(portfolio_config.get("combo_limits")).get("execution_selection")
        combinations = copy.deepcopy(selection) if selection is not None else expand_parameter_combinations(domains)
        if not combinations:
            return [
                {
                    "config": dict(portfolio_config),
                    "suffix": CANDIDATE_ID_FIXED_SUFFIX,
                }
            ]

        variants: List[Dict[str, Any]] = []
        base_strategy_id = validate_base_strategy_id(
            portfolio_config.get("strategy_id")
        )
        for params in combinations:
            variant = self._replace_param_refs(copy.deepcopy(portfolio_config), params)
            variant["resolved_params"] = dict(params)
            suffix = canonical_parameter_suffix(params)
            variant["strategy_id"] = base_strategy_id
            variants.append({"config": variant, "suffix": suffix})
        return variants

    @staticmethod
    def _computed_field_count(config: Dict[str, Any]) -> int:
        fields = _list_or_empty(config.get("indicators"))
        return sum(1 for item in fields if isinstance(item, dict))
