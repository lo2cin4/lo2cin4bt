from __future__ import annotations

import hashlib
import json
import math
import os
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterator, NoReturn

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from runtime_contracts.windows_path_io import io_path, is_file as io_is_file, read_bytes as io_read_bytes
from runtime_contracts.candidate_detail_locator import (
    CandidateDetailLocatorError,
    load_candidate_detail_index,
    resolve_shared_locator_table_paths,
)
from app.runtime.registry import AppRegistry
from app.runtime.result_package import ResultPackageError


class CandidateDetailContractError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


class CandidateDetailContractService:
    """Serve one Rust-produced candidate detail artifact without recomputation."""

    _DESCRIPTOR_SCHEMA = "candidate_artifact_descriptor.v1"
    _ARTIFACT_SCHEMA = "candidate_detail_artifact.v1"
    _CONTRACT_ID = "lo2cin4bt.candidate_detail_artifact.v1"
    _AUDIT_ORDERING_CONTRACT = (
        "available_time,event_time,external_execution_sequence,"
        "lifecycle_stage,stream_id,source_sequence"
    )
    _TIMELINE_ACTIONS = frozenset(
        {"apply_position_decision", "enter", "exit", "flatten", "set_target_weights"}
    )
    _RISK_ACTIONS = frozenset(
        {
            "flatten",
            "permanent_stop",
            "shadow_until_recovery",
            "shadow_recovery_armed",
            "shadow_recovery_resumed",
            "block_new_orders",
            "reduce_exposure",
            "reduce_selected_positions",
            "clamp_order_delta",
            "margin_liquidation",
        }
    )

    def __init__(self, registry: AppRegistry):
        self.registry = registry

    def load(
        self,
        run_id: str,
        candidate_id: str,
        matrix_payload: Dict[str, Any],
        *,
        columnar_projection: bool = False,
    ) -> Dict[str, Any]:
        try:
            self.registry.result_packages.require_candidate(run_id, candidate_id)
        except ResultPackageError as exc:
            raise CandidateDetailContractError(exc.code, str(exc)) from exc
        row = self._find_candidate_row(matrix_payload, candidate_id)
        if row is None:
            raise CandidateDetailContractError(
                "candidate_not_found",
                f"candidate is not present in matrix: {candidate_id}",
            )
        descriptor = row.get("candidate_detail_artifact")
        if not isinstance(descriptor, dict):
            raise CandidateDetailContractError(
                "artifact_unavailable",
                "candidate detail artifact descriptor is missing",
            )
        row = self._validate_matrix_and_descriptor_identity(
            run_id, matrix_payload, row, descriptor, candidate_id
        )
        if str(descriptor.get("storage_mode") or "") == "shared_columnar":
            return self._load_shared_columnar(
                run_id, candidate_id, row, descriptor, matrix_payload,
                columnar_projection=columnar_projection,
            )
        paths = self.registry.resolve_run_paths(run_id)
        managed_root = (paths["snapshot_dir"] / "managed_artifacts").resolve()
        raw_path = str(descriptor.get("path") or "").strip()
        if not raw_path:
            raise CandidateDetailContractError(
                "artifact_unavailable", "candidate detail artifact path is missing"
            )
        artifact_path = Path(raw_path)
        try:
            artifact_path = artifact_path.resolve()
            artifact_path.relative_to(managed_root)
        except (OSError, ValueError) as exc:
            raise CandidateDetailContractError(
                "artifact_path_escape",
                "candidate detail artifact is outside managed artifacts",
            ) from exc
        try:
            self.registry.result_packages.require_artifact_path(run_id, artifact_path)
        except ResultPackageError as exc:
            raise CandidateDetailContractError(exc.code, str(exc)) from exc
        relative_raw = str(descriptor.get("relative_path") or "").strip()
        relative_path = Path(relative_raw)
        if (
            not relative_raw
            or relative_path.is_absolute()
            or ".." in relative_path.parts
        ):
            raise CandidateDetailContractError(
                "artifact_path_escape",
                "candidate detail artifact relative_path is invalid",
            )
        expected_path = (managed_root / relative_path).resolve()
        if expected_path != artifact_path:
            raise CandidateDetailContractError(
                "artifact_path_mismatch",
                "candidate detail artifact path disagrees with relative_path",
            )
        if not artifact_path.is_file():
            raise CandidateDetailContractError(
                "artifact_unavailable", "candidate detail artifact is missing or stale"
            )
        try:
            content = artifact_path.read_bytes()
            actual_hash = "sha256:" + hashlib.sha256(content).hexdigest()
        except OSError as exc:
            raise CandidateDetailContractError(
                "artifact_unavailable",
                f"candidate detail artifact cannot be read: {exc}",
            ) from exc
        declared_byte_count = self._declared_byte_count(descriptor)
        if declared_byte_count != len(content):
            raise CandidateDetailContractError(
                "artifact_metadata_mismatch",
                "candidate detail artifact byte_count does not match content",
            )
        if actual_hash != str(descriptor.get("content_hash") or ""):
            raise CandidateDetailContractError(
                "artifact_hash_mismatch",
                "candidate detail artifact hash does not match descriptor",
            )
        try:
            artifact = json.loads(content.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail artifact is not valid UTF-8 JSON"
            ) from exc
        if not isinstance(artifact, dict):
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail artifact root must be an object"
            )
        self._validate_artifact_identity(
            artifact, run_id, candidate_id, row, descriptor
        )
        return {
            "schema_version": "candidate_detail_api.v1",
            "contract_id": self._CONTRACT_ID,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "artifact_run_id": artifact["run_id"],
            "status": "available",
            "artifact": self._public_descriptor(descriptor),
            "validation": {
                "descriptor_verified": True,
                "content_hash_verified": True,
                "schema_verified": True,
            },
            "request_id": artifact["request_id"],
            "request_hash": artifact["request_hash"],
            "result": artifact.get("result"),
            "timeline": artifact.get("timeline"),
            "bar_time_audit": artifact.get("bar_time_audit"),
        }

    def load_sections(
        self,
        run_id: str,
        candidate_id: str,
        matrix_payload: Dict[str, Any],
        *,
        section_limits: Dict[str, int | None] | None = None,
        section_ranges: Dict[str, tuple[int, int]] | None = None,
        columnar_projection: bool = False,
    ) -> Dict[str, Any]:
        """Load only requested shared-columnar tables for one candidate.

        Legacy monolithic JSON artifacts are intentionally rejected here: they
        cannot be paged without parsing the whole document.  The raw download
        route remains available for those artifacts.
        """

        try:
            self.registry.result_packages.require_candidate(run_id, candidate_id)
        except ResultPackageError as exc:
            raise CandidateDetailContractError(exc.code, str(exc)) from exc
        row = self._find_candidate_row(matrix_payload, candidate_id)
        if row is None:
            raise CandidateDetailContractError(
                "candidate_not_found",
                f"candidate is not present in matrix: {candidate_id}",
            )
        descriptor = row.get("candidate_detail_artifact")
        if not isinstance(descriptor, dict):
            raise CandidateDetailContractError(
                "artifact_unavailable",
                "candidate detail artifact descriptor is missing",
            )
        self._validate_matrix_and_descriptor_identity(
            run_id, matrix_payload, row, descriptor, candidate_id
        )
        if str(descriptor.get("storage_mode") or "") != "shared_columnar":
            raise CandidateDetailContractError(
                "legacy_unbounded_artifact",
                "legacy candidate detail artifact has no bounded section index; use raw download or migrate the artifact",
            )
        return self._load_shared_columnar(
            run_id,
            candidate_id,
            row,
            descriptor,
            matrix_payload,
            table_limits=section_limits,
            table_ranges=section_ranges,
            columnar_projection=columnar_projection,
        )

    def resolve_download(
        self,
        run_id: str,
        candidate_id: str,
        matrix_payload: Dict[str, Any],
    ) -> tuple[Path, Dict[str, Any]]:
        """Resolve one canonical artifact for bounded OS-level streaming.

        This path validates the matrix-owned descriptor, containment, size,
        content hash, and the artifact envelope identity before letting
        FastAPI/FileResponse stream the original bytes. Full semantic
        validation remains owned by ``load`` for the JSON detail endpoint;
        download never recomputes or silently substitutes data.
        """
        try:
            self.registry.result_packages.require_candidate(run_id, candidate_id)
        except ResultPackageError as exc:
            raise CandidateDetailContractError(exc.code, str(exc)) from exc
        row = self._find_candidate_row(matrix_payload, candidate_id)
        if row is None:
            raise CandidateDetailContractError(
                "candidate_not_found",
                f"candidate is not present in matrix: {candidate_id}",
            )
        descriptor = row.get("candidate_detail_artifact")
        if not isinstance(descriptor, dict):
            raise CandidateDetailContractError(
                "artifact_unavailable",
                "candidate detail artifact descriptor is missing",
            )
        row = self._validate_matrix_and_descriptor_identity(
            run_id, matrix_payload, row, descriptor, candidate_id
        )
        if str(descriptor.get("storage_mode") or "") == "shared_columnar":
            artifact_path = self._materialize_shared_cache(
                run_id, candidate_id, row, descriptor, matrix_payload
            )
            content = io_read_bytes(artifact_path)
            managed_root = (
                self.registry.resolve_run_paths(run_id)["snapshot_dir"]
                / "managed_artifacts"
            ).resolve()
            return artifact_path, {
                "schema_version": self._DESCRIPTOR_SCHEMA,
                "contract_id": self._CONTRACT_ID,
                "artifact_type": "backtest_candidate_detail",
                "storage_mode": "on_demand_cache",
                "run_id": run_id,
                "candidate_id": candidate_id,
                "content_hash": "sha256:" + hashlib.sha256(content).hexdigest(),
                "byte_count": len(content),
                "relative_path": str(artifact_path.resolve().relative_to(managed_root)),
            }
        artifact_path = self._resolve_artifact_path(run_id, descriptor)
        try:
            stat = artifact_path.stat()
            actual_byte_count = int(stat.st_size)
            digest = hashlib.sha256()
            with artifact_path.open("rb") as handle:
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    digest.update(chunk)
        except OSError as exc:
            raise CandidateDetailContractError(
                "artifact_unavailable",
                f"candidate detail artifact cannot be read: {exc}",
            ) from exc
        declared_byte_count = self._declared_byte_count(descriptor)
        if declared_byte_count != actual_byte_count:
            raise CandidateDetailContractError(
                "artifact_metadata_mismatch",
                "candidate detail artifact byte_count does not match content",
            )
        actual_hash = "sha256:" + digest.hexdigest()
        if actual_hash != str(descriptor.get("content_hash") or ""):
            raise CandidateDetailContractError(
                "artifact_hash_mismatch",
                "candidate detail artifact hash does not match descriptor",
            )
        try:
            with artifact_path.open("rb") as handle:
                artifact = json.load(handle)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail artifact is not valid UTF-8 JSON"
            ) from exc
        if not isinstance(artifact, dict):
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail artifact root must be an object"
            )
        self._validate_artifact_envelope_identity(
            artifact, run_id, candidate_id, row, descriptor
        )
        return artifact_path, self._public_descriptor(descriptor)

    def _load_shared_columnar(
        self,
        run_id: str,
        candidate_id: str,
        row: Dict[str, Any],
        descriptor: Dict[str, Any],
        matrix_payload: Dict[str, Any],
        *,
        table_limits: Dict[str, int | None] | None = None,
        table_ranges: Dict[str, tuple[int, int]] | None = None,
        columnar_projection: bool = False,
    ) -> Dict[str, Any]:
        """Read one candidate from the immutable shared Rust result tables."""
        if descriptor.get("index_schema") == "candidate_detail_index.v1":
            paths = self.registry.resolve_run_paths(run_id)
            managed_root = (paths["snapshot_dir"] / "managed_artifacts").resolve()
            metadata = matrix_payload.get("shared_artifact_metadata")
            if not isinstance(metadata, dict):
                raise CandidateDetailContractError(
                    "artifact_unavailable", "shared candidate index metadata is missing"
                )
            try:
                indexed = load_candidate_detail_index(
                    metadata,
                    managed_root=managed_root,
                    candidate_id=candidate_id,
                )
                summary = indexed.get('summary_refs', {}).get(candidate_id)
                if summary:
                    self.registry.result_packages.verify_artifact_path(run_id, Path(metadata['index_path']))
                    native = self.registry.result_packages.read_artifact(run_id, candidate_id, 'perpetual_backtest_result.v1')
                    return {'schema_version':'candidate_detail_artifact.v1', 'contract_id':self._CONTRACT_ID,
                        'run_id':run_id, 'candidate_id':candidate_id, 'status':'summary_available',
                        'result_materialization':'summary_only', 'detail_available':False,
                        'request_hash':native['request_hash'], 'summary':native['summary'],
                        'execution_spec':native['execution_spec'], 'result_type':'usdt_perpetual',
                        'result':{}, 'timeline':{}, 'bar_time_audit':{}, 'replay_available':True}
            except CandidateDetailLocatorError as exc:
                raise CandidateDetailContractError(exc.code, str(exc)) from exc
            try:
                self.registry.result_packages.verify_artifact_path(
                    run_id, Path(str(metadata["index_path"]))
                )
            except (KeyError, ResultPackageError) as exc:
                raise CandidateDetailContractError(
                    getattr(exc, "code", "artifact_locator"), str(exc)
                ) from exc
            candidate_entry = {
                "candidate_id": candidate_id,
                "tables": indexed["tables"],
            }
            table_paths = {
                name: [Path(str(ref["path"])).resolve()]
                for name, ref in indexed["tables"].items()
            }
        else:
            manifest, table_paths = self._shared_manifest(run_id, descriptor)
            candidate_entry = next(
                (
                    item
                    for item in manifest.get("candidates", [])
                    if isinstance(item, dict)
                    and str(item.get("candidate_id") or "") == candidate_id
                ),
                None,
            )
        if not isinstance(candidate_entry, dict):
            raise CandidateDetailContractError(
                "artifact_unavailable",
                "shared candidate locator has no candidate entry",
            )
        candidate_table_metadata = dict(candidate_entry.get("tables") or {})
        approved_part_paths = {path for paths in table_paths.values() for path in paths}
        tables: Dict[str, list[Dict[str, Any]]] = {}
        projection_sources: Dict[str, list[Dict[str, Any]]] = {}
        for table_name, paths in table_paths.items():
            if table_limits is not None and table_name not in table_limits:
                continue
            if table_ranges is not None and table_name not in table_ranges:
                continue
            limit = table_limits.get(table_name) if table_limits is not None else None
            range_start, range_end = (
                table_ranges.get(table_name, (0, 0))
                if table_ranges is not None
                else (0, limit if limit is not None else 0)
            )
            if table_ranges is not None and (
                range_start < 0 or range_end <= range_start
            ):
                raise CandidateDetailContractError(
                    "response_budget_exceeded",
                    f"candidate detail section range is invalid: {table_name}",
                )
            read_limit = range_end if table_ranges is not None else limit
            if read_limit is not None and read_limit < 1:
                raise CandidateDetailContractError(
                    "response_budget_exceeded",
                    f"candidate detail section limit must be positive: {table_name}",
                )
            metadata = candidate_table_metadata.get(table_name)
            if isinstance(metadata, dict) and metadata.get("path"):
                metadata_path = Path(str(metadata["path"])).resolve()
                if metadata_path not in approved_part_paths:
                    raise CandidateDetailContractError(
                        "artifact_path_escape",
                        f"shared candidate table path is not declared by locator: {table_name}",
                    )
                paths_to_read = [metadata_path]
            else:
                paths_to_read = paths
            selected_records: list[Dict[str, Any]] = []
            selected_seen = 0
            for path in paths_to_read:
                try:
                    record = self.registry.result_packages.verify_artifact_path(run_id, path)
                except ResultPackageError as exc:
                    raise CandidateDetailContractError(exc.code, str(exc)) from exc
                if columnar_projection:
                    if not isinstance(metadata, dict) or metadata.get("row_count") is None:
                        raise CandidateDetailContractError("artifact_metadata_mismatch", "columnar detail requires indexed candidate row counts")
                    projection_sources.setdefault(table_name, []).append({
                        "path": io_path(path), "content_hash": record["content_hash"],
                        "byte_count": record["size_bytes"], "total_row_count": record["row_count"],
                        "row_count": int(metadata["row_count"]),
                    })
                    continue
                try:
                    parquet = pq.ParquetFile(io_path(path))
                    if "Backtest_id" not in parquet.schema_arrow.names:
                        raise CandidateDetailContractError("artifact_corrupt", f"shared result table is missing Backtest_id: {table_name}")
                    for batch in parquet.iter_batches(batch_size=8192):
                        ids = batch.column(batch.schema.get_field_index("Backtest_id"))
                        if ids.null_count:
                            raise CandidateDetailContractError("artifact_corrupt", f"shared result table has null Backtest_id: {table_name}")
                        if not (pa.types.is_string(ids.type) or pa.types.is_large_string(ids.type) or pa.types.is_string_view(ids.type)):
                            raise CandidateDetailContractError("artifact_corrupt", f"shared result table Backtest_id type is invalid: {table_name}")
                        selected = batch.filter(pc.equal(ids, candidate_id))
                        count = selected.num_rows
                        offset = max(0, range_start - selected_seen) if table_ranges is not None else 0
                        take = max(0, count - offset)
                        if read_limit is not None:
                            take = min(take, max(0, read_limit - selected_seen - offset))
                        if take:
                            selected_records.extend(selected.slice(offset, take).to_pylist())
                        selected_seen += count
                        if read_limit is not None and selected_seen >= read_limit:
                            break
                except CandidateDetailContractError:
                    raise
                except Exception as exc:
                    raise CandidateDetailContractError("artifact_unavailable", f"shared result table cannot be read: {table_name}") from exc
                if read_limit is not None and selected_seen >= read_limit:
                    break
            tables[table_name] = [
                {
                    str(key): self._shared_json_value(value)
                    for key, value in record.items()
                }
                for record in selected_records
            ]

        audit = self._shared_audit(tables.pop("bar_time_audit", []), candidate_id)
        result_validation = row.get("result_validation")
        if not isinstance(result_validation, dict):
            result_validation = {
                "schema_version": "result_validation_report.v1",
                "status": "valid",
                "result_schema_version": "rust_shared_result_tables.v1",
                "result_hash": "shared-table-result",
                "checks": [],
                "errors": [],
                "warnings": ["shared result validation was not copied into matrix row"],
                "table_row_counts": {},
            }
        equity_rows = tables.get("equity_curve", [])
        result = {
            "candidate_id": candidate_id,
            "resolved_params": dict(row.get("semantic_combo") or {}),
            "final_equity": row.get("final_equity")
            if row.get("final_equity") is not None
            else (equity_rows[-1].get("Equity_value") if equity_rows else 100.0),
            "total_return": row.get("total_return", 0.0),
            "cagr": row.get("cagr", 0.0),
            "sharpe": row.get("sharpe", 0.0),
            "max_drawdown": row.get("max_drawdown", 0.0),
            "intraday_max_drawdown": row.get("intraday_max_drawdown", 0.0),
            "average_turnover": row.get("average_turnover", 0.0),
            "average_gross_exposure": row.get("average_gross_exposure", 0.0),
            "exposure_ratio": row.get("exposure_ratio", 0.0),
            "days": row.get("days", len(equity_rows)),
            "active_rebalances": row.get("active_rebalances", 0),
            "nonzero_return_days": row.get("nonzero_return_days", 0),
            "result_validation": result_validation,
        }
        timeline = {
            "events": [],
            "daily_events": [],
            "risk_gate_events": [],
            "settlement_events": [],
            "result_tables": {
                "schema_version": "rust_shared_result_tables.v1",
                **tables,
                "settlements": tables.get("settlements", []),
            },
            "result_validation": result_validation,
        }
        if audit.get("schema_version") == "preopen_reference_action_audit.v1":
            self._validate_preopen_reference_audit(audit, candidate_id, descriptor, result_validation, tables)
        return {
            "schema_version": "candidate_detail_api.v1",
            "contract_id": self._CONTRACT_ID,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "artifact_run_id": run_id,
            "status": "available",
            "source": "shared_columnar_result_tables",
            "artifact": self._public_descriptor(descriptor),
            "validation": {
                "descriptor_verified": True,
                "shared_manifest_verified": True,
                "shared_tables_verified": True,
            },
            "request_id": descriptor.get("request_id"),
            "request_hash": descriptor.get("request_hash"),
            "result": result,
            "timeline": timeline,
            "bar_time_audit": audit,
            "table_row_counts": {
                name: int(metadata["row_count"])
                for name, metadata in candidate_table_metadata.items()
                if isinstance(metadata, dict) and metadata.get("row_count") is not None
            },
            **({"columnar_source": {
                "run_id": run_id, "candidate_id": candidate_id,
                "managed_root": io_path(managed_root), "tables": projection_sources,
            }} if columnar_projection else {}),
        }

    def _shared_manifest(
        self, run_id: str, descriptor: Dict[str, Any]
    ) -> tuple[Dict[str, Any], Dict[str, list[Path]]]:
        run_paths = self.registry.resolve_run_paths(run_id)
        managed_root = (run_paths["snapshot_dir"] / "managed_artifacts").resolve()
        locator_path = Path(str(descriptor.get("locator_path") or ""))
        try:
            locator_path = locator_path.resolve()
            locator_path.relative_to(managed_root)
        except (OSError, ValueError) as exc:
            raise CandidateDetailContractError(
                "artifact_path_escape",
                "shared candidate locator is outside managed artifacts",
            ) from exc
        try:
            manifest = json.loads(locator_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CandidateDetailContractError(
                "artifact_unavailable", "shared candidate locator cannot be read"
            ) from exc
        try:
            self.registry.result_packages.verify_artifact_path(run_id, locator_path)
        except ResultPackageError as exc:
            raise CandidateDetailContractError(exc.code, str(exc)) from exc
        locator_run_id = str(
            descriptor.get("storage_run_id")
            or descriptor.get("artifact_run_id")
            or run_id
        )
        if (
            not isinstance(manifest, dict)
            or manifest.get("schema_version") != "candidate_detail_locator_manifest.v1"
            or manifest.get("run_id") != locator_run_id
        ):
            raise CandidateDetailContractError(
                "artifact_stale", "shared candidate locator manifest is incompatible"
            )
        try:
            table_paths = resolve_shared_locator_table_paths(
                manifest.get("table_paths"),
                managed_root=managed_root,
                allow_scalar=True,
            )
        except CandidateDetailLocatorError as exc:
            raise CandidateDetailContractError(exc.code, str(exc)) from exc
        return manifest, table_paths

    @staticmethod
    def _shared_json_value(value: Any) -> Any:
        if value is None:
            return None
        try:
            if pd.isna(value):
                return None
        except (TypeError, ValueError):
            pass
        if hasattr(value, "item"):
            try:
                return value.item()
            except ValueError:
                pass
        if isinstance(value, (datetime,)):
            return value.isoformat()
        if isinstance(value, dict):
            return {
                str(key): CandidateDetailContractService._shared_json_value(item)
                for key, item in value.items()
            }
        if isinstance(value, list):
            return [
                CandidateDetailContractService._shared_json_value(item)
                for item in value
            ]
        return value

    @classmethod
    def _shared_audit(
        cls, rows: list[Dict[str, Any]], candidate_id: str
    ) -> Dict[str, Any]:
        audit: Dict[str, Any] = {}
        for row in rows:
            section = str(row.get("Section") or "")
            payload = row.get("Payload")
            try:
                value = json.loads(str(payload))
            except (TypeError, json.JSONDecodeError):
                value = payload
            if section in {"mappings", "terminal_decisions"}:
                audit.setdefault(section, []).append(value)
            elif section:
                audit[section] = value
        if audit:
            audit.setdefault("candidate_id", candidate_id)
        return audit

    def _materialize_shared_cache(
        self,
        run_id: str,
        candidate_id: str,
        row: Dict[str, Any],
        descriptor: Dict[str, Any],
        matrix_payload: Dict[str, Any],
    ) -> Path:
        paths = self.registry.resolve_run_paths(run_id)
        managed_root = (paths["snapshot_dir"] / "managed_artifacts").resolve()
        cache_dir = managed_root / "candidate_artifacts_cache"
        os.makedirs(io_path(cache_dir), exist_ok=True)
        safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", candidate_id)
        path = cache_dir / f"{safe_id}.json"
        if not io_is_file(path):
            payload = self._load_shared_columnar(
                run_id, candidate_id, row, descriptor, matrix_payload
            )
            temporary = path.with_suffix(".json.tmp")
            with open(io_path(temporary), "w", encoding="utf-8") as handle:
                handle.write(json.dumps(payload, ensure_ascii=False))
            os.replace(io_path(temporary), io_path(path))
        return path

    @classmethod
    def _validate_matrix_and_descriptor_identity(
        cls,
        run_id: str,
        matrix_payload: Dict[str, Any],
        row: Dict[str, Any],
        descriptor: Dict[str, Any],
        candidate_id: str,
    ) -> Dict[str, Any]:
        if not isinstance(run_id, str) or not run_id.strip():
            raise CandidateDetailContractError(
                "artifact_identity_mismatch",
                "candidate detail requested run identity is missing",
            )
        persisted_run_id = matrix_payload.get("run_id")
        if persisted_run_id != run_id:
            raise CandidateDetailContractError(
                "artifact_identity_mismatch",
                "candidate detail matrix run identity does not match request",
            )
        if "result" in matrix_payload:
            persisted_result = matrix_payload.get("result")
            if (
                not isinstance(persisted_result, dict)
                or not isinstance(persisted_result.get("run_id"), str)
                or not persisted_result["run_id"].strip()
                or persisted_result["run_id"] != run_id
            ):
                raise CandidateDetailContractError(
                    "artifact_identity_mismatch",
                    "candidate detail persisted result run identity does not match request",
                )
        for source, value in (
            ("matrix result", matrix_payload.get("result")),
            ("candidate row", row),
        ):
            if isinstance(value, dict) and "run_id" in value:
                if value.get("run_id") != run_id:
                    raise CandidateDetailContractError(
                        "artifact_identity_mismatch",
                        f"candidate detail {source} run identity does not match request",
                    )
        cls._validate_descriptor_identity(descriptor, candidate_id, run_id)
        return row

    @staticmethod
    def _declared_byte_count(descriptor: Dict[str, Any]) -> int:
        value = descriptor.get("byte_count")
        if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
            raise CandidateDetailContractError(
                "artifact_metadata_mismatch",
                "candidate detail artifact byte_count is invalid",
            )
        return value

    def _resolve_artifact_path(self, run_id: str, descriptor: Dict[str, Any]) -> Path:
        paths = self.registry.resolve_run_paths(run_id)
        managed_root = (paths["snapshot_dir"] / "managed_artifacts").resolve()
        raw_path = str(descriptor.get("path") or "").strip()
        if not raw_path:
            raise CandidateDetailContractError(
                "artifact_unavailable", "candidate detail artifact path is missing"
            )
        artifact_path = Path(raw_path)
        try:
            artifact_path = artifact_path.resolve()
            artifact_path.relative_to(managed_root)
        except (OSError, ValueError) as exc:
            raise CandidateDetailContractError(
                "artifact_path_escape",
                "candidate detail artifact is outside managed artifacts",
            ) from exc
        relative_raw = str(descriptor.get("relative_path") or "").strip()
        relative_path = Path(relative_raw)
        if (
            not relative_raw
            or relative_path.is_absolute()
            or ".." in relative_path.parts
        ):
            raise CandidateDetailContractError(
                "artifact_path_escape",
                "candidate detail artifact relative_path is invalid",
            )
        expected_path = (managed_root / relative_path).resolve()
        if expected_path != artifact_path:
            raise CandidateDetailContractError(
                "artifact_path_mismatch",
                "candidate detail artifact path disagrees with relative_path",
            )
        if not artifact_path.is_file():
            raise CandidateDetailContractError(
                "artifact_unavailable", "candidate detail artifact is missing or stale"
            )
        return artifact_path

    @classmethod
    def _find_candidate_row(
        cls, payload: Dict[str, Any], candidate_id: str
    ) -> Dict[str, Any] | None:
        for item in cls._walk(payload):
            if (
                str(item.get("backtest_id") or item.get("candidate_id") or "")
                == candidate_id
            ):
                return item
        return None

    @classmethod
    def _walk(cls, value: Any) -> Iterator[Dict[str, Any]]:
        if isinstance(value, dict):
            yield value
            for child in value.values():
                yield from cls._walk(child)
        elif isinstance(value, list):
            for child in value:
                yield from cls._walk(child)

    @classmethod
    def _validate_descriptor_identity(
        cls, descriptor: Dict[str, Any], candidate_id: str, run_id: str
    ) -> None:
        if descriptor.get("schema_version") != cls._DESCRIPTOR_SCHEMA:
            raise CandidateDetailContractError(
                "artifact_stale", "candidate detail artifact descriptor schema is stale"
            )
        if descriptor.get("contract_id") != cls._CONTRACT_ID:
            raise CandidateDetailContractError(
                "artifact_stale", "candidate detail artifact contract is incompatible"
            )
        if descriptor.get("artifact_type") != "backtest_candidate_detail":
            raise CandidateDetailContractError(
                "artifact_stale", "candidate detail artifact type is incompatible"
            )
        if descriptor.get("candidate_id") != candidate_id:
            raise CandidateDetailContractError(
                "artifact_identity_mismatch",
                "candidate detail artifact identity does not match request",
            )
        if descriptor.get("run_id") != run_id:
            raise CandidateDetailContractError(
                "artifact_identity_mismatch",
                "candidate detail artifact run identity does not match request",
            )
        if descriptor.get("storage_mode") == "shared_columnar":
            if descriptor.get("index_schema") == "candidate_detail_index.v1":
                if not isinstance(descriptor.get("index_ref"), dict):
                    raise CandidateDetailContractError(
                        "artifact_unavailable",
                        "shared candidate index reference is missing",
                    )
                return
            if (
                descriptor.get("locator_schema")
                != "candidate_detail_locator_manifest.v1"
            ):
                raise CandidateDetailContractError(
                    "artifact_stale", "shared candidate locator schema is incompatible"
                )
            if not str(descriptor.get("locator_path") or "").strip():
                raise CandidateDetailContractError(
                    "artifact_unavailable", "shared candidate locator path is missing"
                )
            return
        if descriptor.get("hash_algorithm") != "sha256":
            raise CandidateDetailContractError(
                "artifact_stale",
                "candidate detail artifact hash algorithm is incompatible",
            )

    @classmethod
    def _validate_artifact_identity(
        cls,
        artifact: Dict[str, Any],
        run_id: str,
        candidate_id: str,
        row: Dict[str, Any],
        descriptor: Dict[str, Any],
    ) -> None:
        cls._validate_artifact_envelope_identity(
            artifact, run_id, candidate_id, row, descriptor
        )
        cls._validate_semantic_shape(artifact, candidate_id, descriptor)

    @classmethod
    def _validate_artifact_envelope_identity(
        cls,
        artifact: Dict[str, Any],
        run_id: str,
        candidate_id: str,
        row: Dict[str, Any],
        descriptor: Dict[str, Any],
    ) -> None:
        if artifact.get("schema_version") != cls._ARTIFACT_SCHEMA:
            raise CandidateDetailContractError(
                "artifact_stale", "candidate detail artifact schema is stale"
            )
        if artifact.get("contract_id") != cls._CONTRACT_ID:
            raise CandidateDetailContractError(
                "artifact_stale", "candidate detail artifact contract is incompatible"
            )
        if (
            artifact.get("candidate_id") != candidate_id
            or artifact.get("run_id") != run_id
            or str(artifact.get("request_id") or "")
            != str(
                _dict(row).get("candidate_detail_artifact", {}).get("request_id") or ""
            )
            or artifact.get("run_id") != descriptor.get("run_id")
            or artifact.get("request_id") != descriptor.get("request_id")
            or artifact.get("request_hash") != descriptor.get("request_hash")
        ):
            raise CandidateDetailContractError(
                "artifact_identity_mismatch",
                "candidate detail artifact content identity does not match matrix",
            )

    @classmethod
    def _validate_semantic_shape(
        cls,
        artifact: Dict[str, Any],
        candidate_id: str,
        descriptor: Dict[str, Any],
    ) -> None:
        result = artifact.get("result")
        if not isinstance(result, dict) or result.get("candidate_id") != candidate_id:
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail result shape is invalid"
            )
        cls._validate_result(result, candidate_id)

        timeline = artifact.get("timeline")
        if not isinstance(timeline, dict):
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail timeline is missing"
            )
        cls._validate_timeline(timeline)
        result_tables = timeline.get("result_tables")
        required_tables = (
            "equity_curve",
            "execution_equity_curve",
            "holdings",
            "rebalance_audit",
            "rebalance_trades",
            "risk_gate_events",
            "settlements",
        )
        if not isinstance(result_tables, dict):
            cls._corrupt("candidate detail result tables are invalid")
        if not str(result_tables.get("schema_version") or "").startswith("rust_"):
            cls._corrupt("candidate detail result tables are invalid")
        if any(
            not isinstance(result_tables.get(field), list) for field in required_tables
        ):
            cls._corrupt("candidate detail result tables are incomplete")
        if not result_tables["equity_curve"]:
            cls._corrupt("candidate detail equity curve is empty")
        cls._validate_result_tables(result_tables)
        cls._validate_result_hashes(result, timeline)
        cls._validate_summary_consistency(result, timeline, result_tables)

        audit = artifact.get("bar_time_audit")
        if not isinstance(audit, dict):
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail bar-time audit is missing"
            )
        if audit.get("schema_version") == "preopen_reference_action_audit.v1":
            cls._validate_preopen_reference_audit(audit, candidate_id, descriptor, result.get("result_validation"), result_tables)
            return
        if (
            audit.get("schema_version") != "bar_time_audit.v1"
            or audit.get("contract_id") != "lo2cin4bt.bar_time_audit.v1"
        ):
            raise CandidateDetailContractError(
                "artifact_corrupt", "candidate detail bar-time audit schema is invalid"
            )
        cls._validate_audit_metadata(audit)
        mappings = audit.get("mappings")
        terminals = audit.get("terminal_decisions")
        mapping_count = audit.get("mapping_count")
        terminal_count = audit.get("terminal_decision_count")
        if (
            not isinstance(mappings, list)
            or not isinstance(terminals, list)
            or isinstance(mapping_count, bool)
            or not isinstance(mapping_count, int)
            or isinstance(terminal_count, bool)
            or not isinstance(terminal_count, int)
            or mapping_count != len(mappings)
            or terminal_count != len(terminals)
            or mapping_count + terminal_count < 1
        ):
            cls._corrupt("candidate detail audit row mappings are incomplete")
        cls._validate_audit_rows(audit, mappings, terminals, result_tables, timeline)

        descriptor_counts = {
            "mapping_count": len(mappings),
            "terminal_decision_count": len(terminals),
            "row_count": len(mappings) + len(terminals),
        }
        for field, expected in descriptor_counts.items():
            if descriptor.get(field) != expected:
                cls._corrupt(f"candidate detail descriptor {field} is inconsistent")

    @classmethod
    def _validate_preopen_reference_audit(cls, audit, candidate_id, descriptor, validation, tables):
        if (audit.get("contract_id") != "lo2cin4bt.preopen_reference_action_audit.v1"
                or audit.get("candidate_id") != candidate_id
                or not descriptor.get("request_hash")
                or audit.get("request_hash") != descriptor.get("request_hash")
                or not isinstance(audit.get("source_content_hash"), str)
                or not audit["source_content_hash"]):
            cls._corrupt("preopen audit identity is invalid")
        checks = validation.get("checks", []) if isinstance(validation, dict) else []
        if sum(isinstance(c, dict) and c.get("check_id") == "preopen_reference_action_audit" and c.get("status") == "passed" for c in checks) != 1:
            cls._corrupt("preopen audit has no passed validation")
        actions = audit.get("actions")
        if not isinstance(actions, list):
            cls._corrupt("preopen audit actions are invalid")
        seen, fill_ids = set(), []
        for action in actions:
            if not isinstance(action, dict) or action.get("action") not in {"enter", "exit"}:
                cls._corrupt("preopen audit action is invalid")
            session = action.get("destination_session")
            if not isinstance(session, str) or not session or session in seen:
                cls._corrupt("preopen audit destination is invalid or duplicated")
            seen.add(session)
            opened = cls._timestamp(action.get("execution_open"), "execution_open")
            cls._timestamp(action.get("execution_event_timestamp"), "execution_event_timestamp")
            refs = action.get("reference_mappings")
            fills = action.get("fill_ids")
            if not isinstance(refs, list) or not refs or not isinstance(fills, list) or any(not isinstance(f, str) or not f for f in fills):
                cls._corrupt("preopen audit reference or fill evidence is invalid")
            fill_ids.extend(fills)
            features = set()
            for ref in refs:
                if (not isinstance(ref, dict) or ref.get("destination_session") != session
                        or not isinstance(ref.get("feature_id"), str) or not ref["feature_id"]
                        or not isinstance(ref.get("source_row_id"), str) or not ref["source_row_id"]
                        or ref["feature_id"] in features):
                    cls._corrupt("preopen audit source identity is invalid")
                features.add(ref["feature_id"])
                event = cls._timestamp(ref.get("source_event_timestamp"), "source_event_timestamp")
                available = cls._timestamp(ref.get("source_available_timestamp"), "source_available_timestamp")
                cutoff = cls._timestamp(ref.get("order_cutoff_timestamp"), "order_cutoff_timestamp")
                destination_open = cls._timestamp(ref.get("destination_open_timestamp"), "destination_open_timestamp")
                if not (event <= available <= cutoff < destination_open == opened):
                    cls._corrupt("preopen audit source availability is invalid")
        if len(fill_ids) != len(set(fill_ids)):
            cls._corrupt("preopen audit fill identity is duplicated")
        trade_ids = [str(row.get("Order_id") or "") for row in tables.get("rebalance_trades", [])]
        if any(not value for value in trade_ids) or set(fill_ids) != set(trade_ids):
            cls._corrupt("preopen audit fills do not reconcile to trades")

    @staticmethod
    def _corrupt(message: str) -> NoReturn:
        raise CandidateDetailContractError("artifact_corrupt", message)

    @classmethod
    def _validate_result(cls, result: Dict[str, Any], candidate_id: str) -> None:
        numeric_fields = (
            "final_equity",
            "total_return",
            "cagr",
            "sharpe",
            "max_drawdown",
            "average_turnover",
            "average_gross_exposure",
            "exposure_ratio",
        )
        for field in numeric_fields:
            cls._number(result, field)
        if result["final_equity"] <= 0:
            cls._corrupt("candidate detail final_equity must be positive")
        if result["average_turnover"] < -1e-12:
            cls._corrupt("candidate detail average_turnover must be non-negative")
        for field in ("days", "active_rebalances", "nonzero_return_days"):
            cls._integer(result, field)
        if (
            "intraday_max_drawdown" in result
            and result["intraday_max_drawdown"] is not None
        ):
            cls._number(result, "intraday_max_drawdown")
        params = result.get("resolved_params")
        if params is not None:
            if not isinstance(params, dict) or any(
                not isinstance(key, str) or not isinstance(value, str)
                for key, value in params.items()
            ):
                cls._corrupt("candidate detail resolved_params is invalid")
        validation = result.get("result_validation")
        cls._validate_validation_report(validation, require_no_look_ahead=True)

    @classmethod
    def _validate_validation_report(
        cls, validation: Any, *, require_no_look_ahead: bool
    ) -> None:
        if not isinstance(validation, dict):
            cls._corrupt("candidate detail result validation is invalid")
        for field in (
            "schema_version",
            "status",
            "result_schema_version",
            "result_hash",
        ):
            cls._string(validation, field)
        if validation["schema_version"] != "result_validation_report.v1":
            cls._corrupt("candidate detail result validation schema is invalid")
        if validation["status"] != "valid":
            cls._corrupt("candidate detail result validation status is invalid")
        checks = validation.get("checks")
        errors = validation.get("errors")
        warnings = validation.get("warnings")
        if (
            not isinstance(checks, list)
            or not isinstance(errors, list)
            or not isinstance(warnings, list)
        ):
            cls._corrupt("candidate detail result validation lists are invalid")
        if errors or any(not isinstance(error, str) for error in errors):
            cls._corrupt("candidate detail result validation contains errors")
        if any(not isinstance(warning, str) for warning in warnings):
            cls._corrupt("candidate detail result validation warnings are invalid")
        check_ids: set[str] = set()
        for check in checks:
            if not isinstance(check, dict):
                cls._corrupt("candidate detail result validation check is invalid")
            check_id = cls._string(check, "check_id")
            status = cls._string(check, "status")
            cls._string(check, "message")
            if check_id in check_ids or status not in {"passed", "failed"}:
                cls._corrupt("candidate detail result validation checks are invalid")
            check_ids.add(check_id)
            if status == "failed":
                cls._corrupt("candidate detail result validation has failed check")
        no_look_ahead = [check for check in checks if check["check_id"] in {"bar_time_no_look_ahead", "preopen_reference_action_audit"}]
        if require_no_look_ahead and (
            len(no_look_ahead) != 1 or no_look_ahead[0]["status"] != "passed"
        ):
            cls._corrupt(
                "candidate detail is missing passed bar_time_no_look_ahead evidence"
            )
        table_counts = validation.get("table_row_counts")
        if not isinstance(table_counts, dict) or any(
            not isinstance(key, str)
            or not isinstance(value, int)
            or isinstance(value, bool)
            for key, value in table_counts.items()
        ):
            cls._corrupt("candidate detail result table row counts are invalid")

    @classmethod
    def _validate_timeline(cls, timeline: Dict[str, Any]) -> None:
        for field in (
            "events",
            "daily_events",
            "risk_gate_events",
            "settlement_events",
        ):
            rows = timeline.get(field)
            if not isinstance(rows, list):
                cls._corrupt(f"candidate detail timeline {field} is invalid")
        for index, event in enumerate(timeline["events"]):
            cls._validate_checkpoint_event(event, index)
        for index, event in enumerate(timeline["daily_events"]):
            cls._validate_daily_event(event, index)
        for index, event in enumerate(timeline["risk_gate_events"]):
            cls._validate_risk_event(event, index)
        for index, event in enumerate(timeline["settlement_events"]):
            cls._validate_settlement_event(event, index)
        cls._validate_settlement_sequence(timeline["settlement_events"])
        cls._nondecreasing(timeline["events"], "date", "timeline.events")
        cls._nondecreasing(timeline["daily_events"], "date", "timeline.daily_events")
        cls._nondecreasing(
            timeline["risk_gate_events"], "date", "timeline.risk_gate_events"
        )

    @classmethod
    def _validate_result_hashes(
        cls,
        result: Dict[str, Any],
        timeline: Dict[str, Any],
    ) -> None:
        result_validation = result.get("result_validation")
        timeline_validation = timeline.get("result_validation")
        if not isinstance(result_validation, dict):
            cls._corrupt("candidate detail result validation is invalid")
        if not isinstance(timeline_validation, dict):
            cls._corrupt("candidate detail timeline result validation is invalid")
        if result_validation["result_hash"] != timeline_validation["result_hash"]:
            cls._corrupt("candidate detail result validation hash mismatch")

    @classmethod
    def _validate_checkpoint_event(cls, event: Any, index: int) -> None:
        cls._row(event, "timeline event", index)
        cls._string(event, "date")
        if event.get("phase") not in {"open", "close"}:
            cls._corrupt("candidate detail timeline event phase is invalid")
        for field in (
            "equity_before_return",
            "equity_before_trade",
            "equity_after_trade",
            "portfolio_return",
            "turnover",
            "trade_cost",
            "borrow_cost",
            "cost_drag",
            "cash_weight",
            "gross_exposure",
        ):
            cls._number(event, field)
        cls._positive(event, "equity_before_return")
        cls._positive(event, "equity_before_trade")
        cls._positive(event, "equity_after_trade")
        cls._nonnegative(event, "turnover")
        cls._nonnegative(event, "trade_cost")
        cls._nonnegative(event, "cost_drag")
        cls._integer(event, "active_positions")
        cls._number_map(event, "target_weights")
        cls._number_map(event, "drift_weights")
        cls._number_map(event, "contribution")
        actions = event.get("actions")
        if not isinstance(actions, list):
            cls._corrupt("candidate detail timeline event actions are invalid")
        for action in actions:
            cls._validate_action_event(action)

    @classmethod
    def _validate_action_event(cls, action: Any) -> None:
        if not isinstance(action, dict):
            cls._corrupt("candidate detail timeline action is invalid")
        cls._string(action, "action")
        if action["action"] not in cls._TIMELINE_ACTIONS:
            cls._corrupt("candidate detail timeline action vocabulary is invalid")
        cls._nullable_string(action, "reason")
        if not isinstance(action.get("skipped"), bool):
            cls._corrupt("candidate detail timeline action skipped is invalid")
        cls._nullable_string(action, "skip_reason")
        for field in ("turnover", "trade_cost"):
            cls._number(action, field)
            cls._nonnegative(action, field)
        cls._number_map(action, "before_weights")
        cls._number_map(action, "target_weights")
        if not isinstance(action.get("orders"), list) or not isinstance(
            action.get("settlements"), list
        ):
            cls._corrupt(
                "candidate detail timeline action orders/settlements are invalid"
            )
        if not isinstance(action.get("risk_gate_events"), list):
            cls._corrupt("candidate detail timeline action risk gates are invalid")
        for order in action["orders"]:
            if not isinstance(order, dict):
                cls._corrupt("candidate detail order row is invalid")
            cls._string(order, "order_id")
            cls._string(order, "asset")
            for field in ("requested_delta", "filled_delta", "remaining_delta"):
                cls._number(order, field)
            cls._string(order, "status")
            if order["status"] not in {
                "submitted",
                "accepted",
                "partially_filled",
                "filled",
                "rejected",
                "canceled",
                "expired",
            }:
                cls._corrupt("candidate detail order status is invalid")
            if not isinstance(order.get("transitions"), list) or any(
                not isinstance(status, str) for status in order["transitions"]
            ):
                cls._corrupt("candidate detail order transitions are invalid")
            cls._nullable_string(order, "rejection_reason")
        for settlement in action["settlements"]:
            if not isinstance(settlement, dict):
                cls._corrupt("candidate detail settlement instruction is invalid")
            cls._string(settlement, "order_id")
            cls._string(settlement, "asset")
            cls._integer(settlement, "due_after_sessions")
            cls._number(settlement, "cash_delta")
        for event in action["risk_gate_events"]:
            cls._validate_risk_event(event, 0)

    @classmethod
    def _validate_daily_event(cls, event: Any, index: int) -> None:
        cls._row(event, "daily event", index)
        cls._string(event, "date")
        for field in (
            "equity_after_trade",
            "portfolio_return",
            "turnover",
            "trade_cost",
            "borrow_cost",
            "cost_drag",
            "cash_weight",
            "gross_exposure",
        ):
            cls._number(event, field)
        cls._positive(event, "equity_after_trade")
        cls._nonnegative(event, "turnover")
        cls._nonnegative(event, "trade_cost")
        cls._nonnegative(event, "cost_drag")
        cls._integer(event, "active_positions")
        cls._number_map(event, "target_weights")
        cls._number_map(event, "contribution")

    @classmethod
    def _validate_risk_event(cls, event: Any, index: int) -> None:
        cls._row(event, "risk gate event", index)
        cls._string(event, "date")
        for field in ("phase", "gate", "action"):
            cls._string(event, field)
        if event["action"] not in cls._RISK_ACTIONS:
            cls._corrupt("candidate detail risk gate action vocabulary is invalid")
        cls._number(event, "threshold")
        cls._number(event, "observed")
        if not isinstance(event.get("affected_assets"), list) or any(
            not isinstance(asset, str) for asset in event["affected_assets"]
        ):
            cls._corrupt("candidate detail risk gate affected_assets is invalid")
        cls._number_map(event, "resulting_target_weights")

    @classmethod
    def _validate_settlement_event(cls, event: Any, index: int) -> None:
        cls._row(event, "settlement event", index)
        cls._string(event, "order_id")
        cls._string(event, "asset")
        cls._integer(event, "remaining_sessions")
        cls._number(event, "cash_delta")
        if event.get("status") not in {"pending", "settled"}:
            cls._corrupt("candidate detail settlement status is invalid")
        if event["status"] == "pending" and event["remaining_sessions"] == 0:
            cls._corrupt(
                "candidate detail pending settlement must have remaining sessions"
            )
        if event["status"] == "settled" and event["remaining_sessions"] != 0:
            cls._corrupt(
                "candidate detail settled settlement must have zero remaining sessions"
            )

    @classmethod
    def _validate_settlement_sequence(cls, rows: list[Any]) -> None:
        previous: dict[str, tuple[str, int]] = {}
        for row in rows:
            order_id = cls._string(row, "order_id")
            current = (row["status"], row["remaining_sessions"])
            prior = previous.get(order_id)
            if prior is not None and (
                prior[0] == "settled"
                or current[1] > prior[1]
                or (current[0] == "pending" and prior[0] == "settled")
            ):
                cls._corrupt("candidate detail settlement lifecycle is reversed")
            previous[order_id] = current

    @classmethod
    def _validate_settlement_table_sequence(cls, rows: list[Any]) -> None:
        previous: dict[str, tuple[str, int]] = {}
        for row in rows:
            order_id = cls._string(row, "Order_id")
            status = cls._string(row, "Status")
            remaining = cls._integer(row, "Remaining_sessions")
            if status == "pending" and remaining == 0:
                cls._corrupt(
                    "candidate detail pending settlement must have remaining sessions"
                )
            if status == "settled" and remaining != 0:
                cls._corrupt(
                    "candidate detail settled settlement must have zero remaining sessions"
                )
            prior = previous.get(order_id)
            if prior is not None and (
                prior[0] == "settled"
                or remaining > prior[1]
                or (status == "pending" and prior[0] == "settled")
            ):
                cls._corrupt("candidate detail settlement lifecycle is reversed")
            previous[order_id] = (status, remaining)

    @classmethod
    def _validate_result_tables(cls, tables: Dict[str, Any]) -> None:
        cls._validate_rows_with_fields(
            tables["equity_curve"],
            (
                "Time",
                "Session_label",
                "Equity_value",
                "Portfolio_return",
                "Turnover",
                "Trade_cost",
                "Borrow_cost",
                "Cost_drag",
                "Selected_count",
                "Gross_exposure",
                "Cash_weight",
            ),
            "equity_curve",
        )
        cls._validate_rows_with_fields(
            tables["execution_equity_curve"],
            (
                "Time",
                "Session_label",
                "Equity_value",
                "Portfolio_return",
                "Turnover",
                "Trade_cost",
                "Borrow_cost",
                "Cost_drag",
                "Selected_count",
                "Gross_exposure",
                "Cash_weight",
            ),
            "execution_equity_curve",
        )
        cls._validate_rows_with_fields(
            tables["holdings"],
            ("Time", "Asset", "Rank", "Selected", "Eligible", "Score", "Target_weight"),
            "holdings",
        )
        cls._validate_rows_with_fields(
            tables["rebalance_audit"],
            (
                "Time",
                "Rebalance",
                "Selected_assets",
                "Selected_count",
                "Ranked_candidates",
                "Turnover",
                "Cost_rate",
                "Trade_cost",
                "Equity_value",
            ),
            "rebalance_audit",
        )
        cls._validate_rows_with_fields(
            tables["rebalance_trades"],
            (
                "Time",
                "Order_id",
                "Asset",
                "Before_weight",
                "Target_weight",
                "Trade_delta",
                "Action",
                "Trade_turnover",
                "Allocated_cost",
                "Selected",
                "Eligible",
                "Rank",
                "Score",
                "Reason",
            ),
            "rebalance_trades",
        )
        cls._validate_rows_with_fields(
            tables["risk_gate_events"],
            (
                "Time",
                "Gate",
                "Threshold",
                "Observed",
                "Action",
                "Affected_assets",
                "Resulting_target_weights",
            ),
            "risk_gate_events",
        )
        cls._validate_rows_with_fields(
            tables["settlements"],
            ("Order_id", "Asset", "Remaining_sessions", "Cash_delta", "Status"),
            "settlements",
            has_time=False,
        )
        for table_name in (
            "equity_curve",
            "execution_equity_curve",
            "rebalance_audit",
        ):
            for index, row in enumerate(tables[table_name]):
                for field in ("Turnover", "Trade_cost", "Cost_drag"):
                    if field in row:
                        cls._nonnegative(
                            row,
                            field,
                            label=f"candidate detail {table_name} row {index} {field}",
                        )
                if table_name in {"equity_curve", "execution_equity_curve"}:
                    cls._positive(
                        row,
                        "Equity_value",
                        label=f"candidate detail {table_name} row {index} Equity_value",
                    )
        for row in tables["risk_gate_events"]:
            if cls._string(row, "Action") not in cls._RISK_ACTIONS:
                cls._corrupt(
                    "candidate detail result risk action vocabulary is invalid"
                )
        cls._validate_settlement_table_sequence(tables["settlements"])
        for field in tables:
            if field != "schema_version" and not isinstance(tables[field], list):
                cls._corrupt(f"candidate detail result table {field} is invalid")

    @classmethod
    def _validate_rows_with_fields(
        cls,
        rows: Any,
        fields: tuple[str, ...],
        table_name: str,
        *,
        has_time: bool = True,
    ) -> None:
        if not isinstance(rows, list):
            cls._corrupt(f"candidate detail result table {table_name} is invalid")
        for index, row in enumerate(rows):
            cls._row(row, f"result table {table_name}", index)
            for field in fields:
                if field not in row:
                    cls._corrupt(f"result table {table_name} row is missing {field}")
            if has_time:
                cls._string(row, "Time")
            for field in fields:
                if field in {
                    "Time",
                    "Session_label",
                    "Asset",
                    "Action",
                    "Reason",
                    "Gate",
                    "Status",
                    "Order_id",
                }:
                    if field == "Score":
                        continue
                    if field in row and field not in {
                        "Selected_assets",
                        "Ranked_candidates",
                        "Affected_assets",
                    }:
                        if row[field] is not None and not isinstance(row[field], str):
                            cls._corrupt(
                                f"result table {table_name} {field} type is invalid"
                            )
            for field in ("Selected_assets", "Ranked_candidates", "Affected_assets"):
                if field in row and (
                    not isinstance(row[field], list)
                    or any(not isinstance(value, str) for value in row[field])
                ):
                    cls._corrupt(f"result table {table_name} {field} type is invalid")
            for field, value in row.items():
                if field in {
                    "Time",
                    "Session_label",
                    "Asset",
                    "Action",
                    "Reason",
                    "Gate",
                    "Status",
                    "Order_id",
                    "Selected_assets",
                    "Ranked_candidates",
                    "Affected_assets",
                }:
                    continue
                if field in {"Selected", "Eligible", "Rebalance"}:
                    if not isinstance(value, bool):
                        cls._corrupt(
                            f"result table {table_name} {field} type is invalid"
                        )
                elif field in {"Rank", "Selected_count", "Remaining_sessions"}:
                    if (
                        not isinstance(value, int)
                        or isinstance(value, bool)
                        or value < 0
                    ):
                        cls._corrupt(
                            f"result table {table_name} {field} type is invalid"
                        )
                elif value is not None:
                    cls._finite(value, f"result table {table_name} {field}")
        if has_time:
            cls._nondecreasing(rows, "Time", f"result table {table_name}")

    @classmethod
    def _validate_summary_consistency(
        cls, result: Dict[str, Any], timeline: Dict[str, Any], tables: Dict[str, Any]
    ) -> None:
        for field in (
            "final_equity",
            "total_return",
            "days",
            "active_rebalances",
            "average_turnover",
            "average_gross_exposure",
        ):
            if field in timeline and field in result:
                left, right = timeline[field], result[field]
                if isinstance(left, (int, float)) and isinstance(right, (int, float)):
                    if (
                        isinstance(left, bool)
                        or isinstance(right, bool)
                        or abs(float(left) - float(right)) > 1e-12
                    ):
                        cls._corrupt(
                            f"candidate detail timeline/result mismatch for {field}"
                        )
        validation = result.get("result_validation")
        timeline_validation = timeline.get("result_validation")
        cls._validate_validation_report(timeline_validation, require_no_look_ahead=True)
        if isinstance(validation, dict) and isinstance(timeline_validation, dict):
            if validation.get("result_hash") != timeline_validation.get("result_hash"):
                cls._corrupt("candidate detail result validation hash mismatch")
        table_counts = (
            validation.get("table_row_counts") if isinstance(validation, dict) else None
        )
        if isinstance(table_counts, dict):
            for field in (
                "equity_curve",
                "execution_equity_curve",
                "holdings",
                "rebalance_audit",
                "rebalance_trades",
                "risk_gate_events",
                "settlements",
            ):
                if field in table_counts and table_counts[field] != len(tables[field]):
                    cls._corrupt(
                        f"candidate detail result table count mismatch for {field}"
                    )

    @classmethod
    def _validate_audit_metadata(cls, audit: Dict[str, Any]) -> None:
        for field in (
            "bar_time_contract_id",
            "bar_time_contract_hash",
            "stream_graph_hash",
            "execution_stream_id",
            "decision_stream_id",
            "ordering_contract",
            "first_external_available_time",
            "last_external_available_time",
            "first_decision_available_time",
            "last_decision_available_time",
            "empty_bar_policy",
            "partial_first_bar_policy",
            "partial_final_bar_policy",
        ):
            cls._string(audit, field)
        if audit["ordering_contract"] != cls._AUDIT_ORDERING_CONTRACT:
            cls._corrupt("candidate detail audit ordering_contract is not canonical")
        for field in ("bar_time_contract_hash", "stream_graph_hash"):
            if not re.fullmatch(r"[0-9a-fA-F]{64}", audit[field]):
                cls._corrupt(f"candidate detail audit {field} is not a hash")
        if not isinstance(audit.get("aggregated"), bool):
            cls._corrupt("candidate detail audit aggregated is invalid")
        for field in ("external_source_bar_count", "derived_decision_bar_count"):
            cls._integer(audit, field)
        for field in (
            "first_external_available_time",
            "last_external_available_time",
            "first_decision_available_time",
            "last_decision_available_time",
        ):
            cls._timestamp(audit[field], f"audit {field}")

    @classmethod
    def _validate_audit_rows(
        cls,
        audit: Dict[str, Any],
        mappings: list[Any],
        terminals: list[Any],
        tables: Dict[str, Any],
        timeline: Dict[str, Any],
    ) -> None:
        all_rows = [*mappings, *terminals]
        by_symbol: dict[str, list[tuple[int, Dict[str, Any]]]] = {}
        seen_ids: set[str] = set()
        execution_refs: set[tuple[str, int]] = set()
        action_refs: set[str] = set()
        fill_refs: set[str] = set()
        previous_ordering_key: str | None = None
        for row_index, row in enumerate(mappings):
            cls._validate_mapping_row(
                row,
                row_index,
                audit,
                tables,
                timeline,
                execution_refs,
                action_refs,
                fill_refs,
            )
            ordering_key = cls._string(row, "ordering_key")
            if (
                previous_ordering_key is not None
                and ordering_key <= previous_ordering_key
            ):
                cls._corrupt(
                    "candidate detail audit ordering keys are duplicate or non-monotonic"
                )
            previous_ordering_key = ordering_key
            symbol = cls._string(row, "symbol")
            by_symbol.setdefault(symbol, []).append(
                (cls._integer(row, "decision_index"), row)
            )
            decision_id = cls._string(row, "decision_id")
            if decision_id in seen_ids:
                cls._corrupt("candidate detail audit decision_id is duplicated")
            seen_ids.add(decision_id)
        for row_index, row in enumerate(terminals):
            cls._validate_terminal_row(row, row_index, audit)
            symbol = cls._terminal_symbol(row, audit)
            by_symbol.setdefault(symbol, []).append(
                (cls._integer(row, "decision_index"), row)
            )
            decision_id = cls._string(row, "decision_id")
            if decision_id in seen_ids:
                cls._corrupt("candidate detail audit decision_id is duplicated")
            seen_ids.add(decision_id)
        for symbol, rows in by_symbol.items():
            rows.sort(key=lambda item: item[0])
            indexes = [index for index, _ in rows]
            if indexes != list(range(len(indexes))):
                cls._corrupt(
                    f"candidate detail audit decision indexes are not continuous for {symbol}"
                )
            cls._nondecreasing(
                [row for _, row in rows],
                "decision_event_time",
                f"audit decisions {symbol}",
            )
        if len(all_rows) != len(seen_ids):
            cls._corrupt("candidate detail audit decision rows are not unique")

    @classmethod
    def _validate_mapping_row(
        cls,
        row: Any,
        index: int,
        audit: Dict[str, Any],
        tables: Dict[str, Any],
        timeline: Dict[str, Any],
        execution_refs: set[tuple[str, int]],
        action_refs: set[str],
        fill_refs: set[str],
    ) -> None:
        cls._row(row, "audit mapping", index)
        for field in (
            "symbol",
            "decision_id",
            "decision_stream_id",
            "decision_bar_open_time",
            "decision_event_time",
            "decision_available_time",
            "execution_stream_id",
            "execution_bar_open_time",
            "execution_bar_close_time",
            "execution_available_time",
            "lifecycle_stage",
            "ordering_key",
        ):
            cls._string(row, field)
        for field in ("decision_index", "source_count", "execution_index"):
            cls._integer(row, field)
        for field in (
            "source_first_external_execution_sequence",
            "decision_source_sequence",
            "external_execution_sequence",
        ):
            cls._integer(row, field)
        cls._number(row, "execution_open_price")
        if (
            row["decision_id"]
            != f"{row['symbol']}:{audit['decision_stream_id']}:{row['decision_index']}"
        ):
            cls._corrupt("candidate detail audit mapping decision_id is inconsistent")
        if (
            row["decision_stream_id"] != audit["decision_stream_id"]
            or row["execution_stream_id"] != audit["execution_stream_id"]
        ):
            cls._corrupt("candidate detail audit mapping stream is inconsistent")
        if row["lifecycle_stage"] != "eligible_execution":
            cls._corrupt("candidate detail audit mapping lifecycle stage is invalid")
        decision_event = cls._timestamp(
            row["decision_event_time"], "mapping decision event"
        )
        decision_bar_open = cls._timestamp(
            row["decision_bar_open_time"], "mapping decision bar open"
        )
        decision_available = cls._timestamp(
            row["decision_available_time"], "mapping decision available"
        )
        execution_open = cls._timestamp(
            row["execution_bar_open_time"], "mapping execution open"
        )
        execution_close = cls._timestamp(
            row["execution_bar_close_time"], "mapping execution close"
        )
        execution_available = cls._timestamp(
            row["execution_available_time"], "mapping execution available"
        )
        if not (
            decision_bar_open
            <= decision_event
            <= decision_available
            <= execution_open
            < execution_close
            <= execution_available
        ):
            cls._corrupt("candidate detail audit mapping lifecycle ordering is invalid")
        if row["external_execution_sequence"] <= row["decision_source_sequence"]:
            cls._corrupt("candidate detail audit mapping execution sequence is invalid")
        reference = (row["symbol"], row["execution_index"])
        if row["execution_index"] >= audit["external_source_bar_count"]:
            cls._corrupt("candidate detail audit execution mapping is out of range")
        if reference in execution_refs:
            cls._corrupt(
                "candidate detail audit mapping execution reference is duplicated"
            )
        execution_refs.add(reference)
        expected_key = f"{row['execution_bar_open_time']}|{row['execution_bar_open_time']}|{row['external_execution_sequence']:020}|04:eligible_execution|{row['execution_stream_id']}|{row['decision_source_sequence']:020}"
        if row["ordering_key"] != expected_key:
            cls._corrupt("candidate detail audit mapping ordering_key is not canonical")
        cls._validate_lineage(row.get("aggregation_lineage"), index)
        cls._validate_lifecycle(row, index)
        action_id = cls._nullable_string(row, "action_id")
        fill_id = cls._nullable_string(row, "eligible_fill_id")
        signal_action = cls._nullable_string(row, "signal_action")
        status = cls._nullable_string(row, "action_status")
        reason = cls._nullable_string(row, "action_reason")
        if signal_action is not None and signal_action not in {"enter", "exit"}:
            cls._corrupt("candidate detail audit signal_action is invalid")
        if status is None:
            if any(
                value is not None
                for value in (action_id, fill_id, signal_action, reason)
            ):
                cls._corrupt(
                    "candidate detail audit unmapped action evidence is partial"
                )
        elif (
            status not in {"filled", "no_op"}
            or action_id is None
            or signal_action is None
        ):
            cls._corrupt("candidate detail audit action evidence is invalid")
        else:
            if action_id in action_refs:
                cls._corrupt("candidate detail audit action reference is duplicated")
            action_refs.add(action_id)
            if status == "filled":
                if fill_id is None or reason is not None or fill_id in fill_refs:
                    cls._corrupt("candidate detail audit fill evidence is invalid")
                fill_refs.add(fill_id)
                if not any(
                    trade_row.get("Order_id") == fill_id
                    and trade_row.get("Time") == row["execution_bar_close_time"]
                    for trade_row in tables["rebalance_trades"]
                ):
                    cls._corrupt(
                        "candidate detail audit fill is absent from result tables"
                    )
                if not any(
                    audit_row.get("Time") == row["execution_bar_close_time"]
                    for audit_row in tables["rebalance_audit"]
                ):
                    cls._corrupt(
                        "candidate detail audit action is absent from result tables"
                    )
            elif fill_id is not None or not reason:
                cls._corrupt("candidate detail audit no-op evidence is invalid")
        if status is not None:
            cls._validate_timeline_action_mapping(
                timeline,
                row,
                action_id,
                fill_id,
                signal_action,
                status,
                reason,
            )

    @classmethod
    def _validate_timeline_action_mapping(
        cls,
        timeline: Dict[str, Any],
        row: Dict[str, Any],
        action_id: str | None,
        fill_id: str | None,
        signal_action: str | None,
        status: str,
        reason: str | None,
    ) -> None:
        if action_id is None or signal_action is None:
            cls._corrupt("candidate detail audit action evidence is invalid")
        match = re.fullmatch(r"(.+):(open|close):(\d+)", action_id)
        if match is None:
            cls._corrupt("candidate detail audit action reference is invalid")
        event_date, phase, action_index_text = match.groups()
        action_index = int(action_index_text)
        matches = [
            event
            for event in timeline["events"]
            if event.get("date") == event_date and event.get("phase") == phase
        ]
        if len(matches) != 1 or action_index >= len(matches[0]["actions"]):
            cls._corrupt("candidate detail audit action reference is orphaned")
        action = matches[0]["actions"][action_index]
        if action["action"] != signal_action:
            cls._corrupt("candidate detail audit action evidence does not reconcile")
        orders = [
            order
            for order in action["orders"]
            if order["asset"] == row["symbol"]
            and abs(float(order["filled_delta"])) > 1e-12
        ]
        if status == "filled":
            if len(orders) != 1 or fill_id != orders[0]["order_id"]:
                cls._corrupt(
                    "candidate detail audit action/fill/execution mapping is not one-to-one"
                )
            if event_date != row["execution_bar_close_time"]:
                cls._corrupt(
                    "candidate detail audit action execution time is inconsistent"
                )
        elif orders or fill_id is not None:
            cls._corrupt(
                "candidate detail audit no-op action/fill mapping is not one-to-one"
            )
        else:
            expected_reason = action.get("skip_reason") or "no_fill_generated"
            if reason != expected_reason:
                cls._corrupt(
                    "candidate detail audit no-op action reason is inconsistent"
                )

    @classmethod
    def _validate_terminal_row(
        cls, row: Any, index: int, audit: Dict[str, Any]
    ) -> None:
        cls._row(row, "terminal audit", index)
        for field in (
            "symbol",
            "decision_id",
            "decision_stream_id",
            "decision_bar_open_time",
            "decision_event_time",
            "decision_available_time",
            "status",
        ):
            cls._string(row, field)
        for field in (
            "decision_index",
            "source_count",
            "source_first_external_execution_sequence",
            "decision_source_sequence",
        ):
            cls._integer(row, field)
        cls._nullable_string(row, "signal_action")
        cls._nullable_string(row, "reason")
        for field in ("action_id", "eligible_fill_id", "execution_index"):
            if row.get(field) is not None:
                cls._corrupt(
                    "candidate detail terminal decision references execution evidence"
                )
        symbol = cls._terminal_symbol(row, audit)
        if (
            row["decision_id"]
            != f"{symbol}:{audit['decision_stream_id']}:{row['decision_index']}"
        ):
            cls._corrupt("candidate detail terminal decision_id is inconsistent")
        if row["decision_stream_id"] != audit["decision_stream_id"]:
            cls._corrupt("candidate detail terminal decision stream is inconsistent")
        bar_open = cls._timestamp(
            row["decision_bar_open_time"], "terminal decision bar open"
        )
        event = cls._timestamp(row["decision_event_time"], "terminal decision event")
        available = cls._timestamp(
            row["decision_available_time"], "terminal decision available"
        )
        if not bar_open <= event <= available:
            cls._corrupt("candidate detail terminal decision ordering is invalid")
        cls._validate_lineage(row.get("aggregation_lineage"), index)
        signal_action = row.get("signal_action")
        reason = row.get("reason")
        if signal_action is None and (
            row["status"] != "no_signal" or reason is not None
        ):
            cls._corrupt("candidate detail terminal no-signal semantics are invalid")
        elif signal_action in {"enter", "exit"} and (
            row["status"] != "skipped" or reason != "no_eligible_next_execution_bar"
        ):
            cls._corrupt("candidate detail terminal skipped semantics are invalid")
        elif signal_action not in {None, "enter", "exit"}:
            cls._corrupt("candidate detail terminal signal action is invalid")

    @classmethod
    def _terminal_symbol(cls, row: Dict[str, Any], audit: Dict[str, Any]) -> str:
        """Resolve terminal identity from its canonical decision id."""
        decision_index = cls._integer(row, "decision_index")
        decision_id = cls._string(row, "decision_id")
        suffix = f":{audit['decision_stream_id']}:{decision_index}"
        if not decision_id.endswith(suffix):
            cls._corrupt("candidate detail terminal decision_id is inconsistent")
        derived_symbol = decision_id[: -len(suffix)]
        if not derived_symbol:
            cls._corrupt("candidate detail terminal decision_id is inconsistent")
        if row["decision_stream_id"] != audit["decision_stream_id"]:
            cls._corrupt("candidate detail terminal decision stream is inconsistent")
        if row["symbol"] != derived_symbol:
            cls._corrupt("candidate detail terminal decision_id is inconsistent")
        return derived_symbol

    @classmethod
    def _validate_lineage(cls, lineage: Any, index: int) -> None:
        if not isinstance(lineage, list):
            cls._corrupt(f"candidate detail audit lineage is invalid at row {index}")
        for hop in lineage:
            cls._row(hop, "audit aggregation lineage", index)
            cls._string(hop, "stream_id")
            cls._string(hop, "parent_stream_id")
            for field in (
                "parent_bar_count",
                "external_source_bar_count",
                "source_first_external_execution_sequence",
                "source_last_external_execution_sequence",
            ):
                cls._integer(hop, field)
            if (
                hop["parent_bar_count"] < 1
                or hop["external_source_bar_count"] < 1
                or hop["source_first_external_execution_sequence"]
                > hop["source_last_external_execution_sequence"]
            ):
                cls._corrupt(
                    "candidate detail audit aggregation lineage values are invalid"
                )
            if not isinstance(hop.get("partial"), bool):
                cls._corrupt(
                    "candidate detail audit aggregation lineage partial is invalid"
                )

    @classmethod
    def _validate_lifecycle(cls, row: Dict[str, Any], index: int) -> None:
        lifecycle = row.get("lifecycle")
        if not isinstance(lifecycle, list):
            cls._corrupt(f"candidate detail audit lifecycle is invalid at row {index}")
        status = row.get("action_status")
        expected_stages = ["decision_event", "decision_available"]
        if status is not None:
            expected_stages.extend(["signal", "order"])
        expected_stages.append("eligible_execution")
        if status == "filled":
            expected_stages.append("eligible_fill")
        expected_stages.append("execution_close")
        actual_stages = []
        previous_tuple: tuple[datetime, datetime, int, int, str, int] | None = None
        for lifecycle_row in lifecycle:
            cls._row(lifecycle_row, "audit lifecycle", index)
            for field in (
                "lifecycle_stage",
                "available_time",
                "event_time",
                "stream_id",
                "ordering_key",
            ):
                cls._string(lifecycle_row, field)
            for field in (
                "lifecycle_rank",
                "external_execution_sequence",
                "source_sequence",
            ):
                cls._integer(lifecycle_row, field)
            expected_key = f"{lifecycle_row['available_time']}|{lifecycle_row['event_time']}|{lifecycle_row['external_execution_sequence']:020}|{lifecycle_row['lifecycle_rank']:02}:{lifecycle_row['lifecycle_stage']}|{lifecycle_row['stream_id']}|{lifecycle_row['source_sequence']:020}"
            if lifecycle_row["ordering_key"] != expected_key:
                cls._corrupt(
                    "candidate detail audit lifecycle ordering_key is not canonical"
                )
            lifecycle_tuple = (
                cls._timestamp(
                    lifecycle_row["available_time"], "audit lifecycle available time"
                ),
                cls._timestamp(
                    lifecycle_row["event_time"], "audit lifecycle event time"
                ),
                lifecycle_row["external_execution_sequence"],
                lifecycle_row["lifecycle_rank"],
                lifecycle_row["stream_id"],
                lifecycle_row["source_sequence"],
            )
            if previous_tuple is not None and lifecycle_tuple <= previous_tuple:
                cls._corrupt(
                    "candidate detail audit lifecycle ordering is duplicate or non-monotonic"
                )
            previous_tuple = lifecycle_tuple
            actual_stages.append(lifecycle_row["lifecycle_stage"])
        if actual_stages != expected_stages:
            cls._corrupt("candidate detail audit lifecycle stages are inconsistent")

    @staticmethod
    def _row(value: Any, label: str, index: int) -> Dict[str, Any]:
        if not isinstance(value, dict):
            raise CandidateDetailContractError(
                "artifact_corrupt", f"{label} row {index} is not an object"
            )
        return value

    @staticmethod
    def _string(value: Dict[str, Any], field: str) -> str:
        result = value.get(field)
        if not isinstance(result, str) or not result.strip():
            raise CandidateDetailContractError(
                "artifact_corrupt",
                f"candidate detail {field} must be a non-empty string",
            )
        return result

    @staticmethod
    def _nullable_string(value: Dict[str, Any], field: str) -> str | None:
        result = value.get(field)
        if result is None:
            return None
        if not isinstance(result, str) or not result.strip():
            raise CandidateDetailContractError(
                "artifact_corrupt", f"candidate detail {field} must be null or a string"
            )
        return result

    @classmethod
    def _integer(cls, value: Dict[str, Any], field: str) -> int:
        result = value.get(field)
        if not isinstance(result, int) or isinstance(result, bool) or result < 0:
            cls._corrupt(f"candidate detail {field} must be a non-negative integer")
        return result

    @classmethod
    def _number(cls, value: Dict[str, Any], field: str) -> float:
        result = value.get(field)
        cls._finite(result, f"candidate detail {field}")
        if not isinstance(result, (int, float)):
            cls._corrupt(f"candidate detail {field} must be a finite number")
        return float(result)

    @classmethod
    def _positive(
        cls, value: Dict[str, Any], field: str, *, label: str | None = None
    ) -> None:
        number = cls._number(value, field)
        if number <= 0:
            cls._corrupt(f"{label or f'candidate detail {field}'} must be positive")

    @classmethod
    def _nonnegative(
        cls, value: Dict[str, Any], field: str, *, label: str | None = None
    ) -> None:
        number = cls._number(value, field)
        if number < -1e-12:
            cls._corrupt(f"{label or f'candidate detail {field}'} must be non-negative")

    @classmethod
    def _finite(cls, value: Any, field: str) -> None:
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(float(value))
        ):
            cls._corrupt(f"{field} must be a finite number")

    @classmethod
    def _number_map(cls, value: Dict[str, Any], field: str) -> None:
        mapping = value.get(field)
        if not isinstance(mapping, dict) or any(
            not isinstance(key, str) for key in mapping
        ):
            cls._corrupt(f"candidate detail {field} must be a string-number map")
        for number in mapping.values():
            cls._finite(number, f"candidate detail {field}")

    @classmethod
    def _timestamp(cls, value: Any, field: str) -> datetime:
        if not isinstance(value, str) or not value.strip():
            cls._corrupt(f"{field} must be a timestamp string")
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise CandidateDetailContractError(
                "artifact_corrupt", f"{field} is not an ISO timestamp"
            ) from exc
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    @classmethod
    def _nondecreasing(cls, rows: list[Any], field: str, label: str) -> None:
        previous: datetime | None = None
        for index, row in enumerate(rows):
            if not isinstance(row, dict):
                cls._corrupt(f"{label} row {index} is invalid")
            current = cls._timestamp(row.get(field), f"{label} row {index} {field}")
            if previous is not None and current < previous:
                cls._corrupt(f"{label} timestamps are not nondecreasing")
            previous = current

    @staticmethod
    def _public_descriptor(descriptor: Dict[str, Any]) -> Dict[str, Any]:
        public = dict(descriptor)
        public.pop("path", None)
        return public


def _dict(value: Any) -> Dict[str, Any]:
    return value if isinstance(value, dict) else {}
