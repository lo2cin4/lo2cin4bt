"""Neutral runtime contract for persisted candidate-detail artifacts."""

from __future__ import annotations

from pathlib import Path
import hashlib
import json
import os
import tempfile
from jsonschema.exceptions import ValidationError
from typing import Any, Dict, List

import pandas as pd

from runtime_contracts.windows_path_io import (
    io_path,
    is_file as io_is_file,
    read_bytes as io_read_bytes,
    read_text as io_read_text,
)


LOCATOR_SCHEMA_VERSION = "candidate_detail_locator.v1"
LOCATOR_CONTRACT_ID = "lo2cin4bt.candidate_detail_locator.v1"
LOCATOR_READER = "shared_backtest_detail_reader.v1"
LOCATOR_SOURCE = "managed_rust_result_tables"
LOCATOR_STATUS = "source_tables_ready"
REQUIRED_TABLE_ALTERNATIVES = {
    "canonical_equity_curve": frozenset({"execution_equity_curve", "equity_curve"})
}
ASSET_LEDGER_TABLES = frozenset(
    {"asset_trade_ledger", "asset_fill_ledger", "asset_ledger_summary"}
)
ALL_ASSET_LEDGER_TABLES = ASSET_LEDGER_TABLES | {"asset_pnl_ledger"}


def validate_asset_ledger_roles(tables: dict[str, Any]) -> bool:
    """Optional for old results; indivisible once the producer declares it.

    This validates I/O declarations only. Rust validates all ledger arithmetic.
    """
    present = ASSET_LEDGER_TABLES.intersection(tables)
    if not present and "asset_pnl_ledger" not in tables:
        return False
    if present != ASSET_LEDGER_TABLES:
        raise CandidateDetailLocatorError(
            "artifact_required_table_missing",
            "asset trade ledger roles are incomplete",
            details={"missing_tables": sorted(ASSET_LEDGER_TABLES - present)},
        )
    for role in ALL_ASSET_LEDGER_TABLES.intersection(tables):
        ref = tables[role]
        count = ref.get("row_count") if isinstance(ref, dict) else None
        if not isinstance(count, int) or isinstance(count, bool) or count < 0:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid", f"asset ledger row count is invalid: {role}"
            )
        if role == "asset_ledger_summary" and count != 1:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "asset ledger requires one candidate summary",
            )
    return True


class CandidateDetailLocatorError(ValueError):
    """A safe, structured reason why a persisted locator cannot be used."""

    def __init__(
        self, code: str, message: str, *, details: Dict[str, Any] | None = None
    ):
        super().__init__(message)
        self.code = code
        self.message = message
        self.details = dict(details or {})

    def to_payload(self) -> Dict[str, Any]:
        """Preserve the artifact-handoff cause through the run failure envelope."""

        return {
            "schema_version": "run_failure.v1",
            "error_code": self.code,
            "stage": "backtester",
            "message": self.message,
            "details": {"substage": "artifact_handoff", **self.details},
            "action": "inspect_managed_result_artifacts",
        }


def _validated_summary_reference(
    ref: Dict[str, Any], candidate_id: str, managed_root: Path
) -> Dict[str, Any]:
    """A verified immutable Summary is a record, never a fabricated detail table."""
    if (
        ref.get("result_materialization") != "summary_only"
        or ref.get("detail_available") is not False
        or ref.get("tables") != {}
    ):
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid", "Summary no-detail state is not explicit"
        )
    path = Path(str(ref.get("summary_path") or "")).resolve()
    try:
        path.relative_to(managed_root.resolve())
    except ValueError as exc:
        raise CandidateDetailLocatorError(
            "artifact_path_escape", "Summary escapes managed artifacts"
        ) from exc
    if not io_is_file(path):
        raise CandidateDetailLocatorError(
            "artifact_unavailable", "native Summary is missing"
        )
    raw = io_read_bytes(path)
    if "sha256:" + hashlib.sha256(raw).hexdigest() != ref.get("summary_sha256"):
        raise CandidateDetailLocatorError(
            "artifact_hash_mismatch", "native Summary hash differs"
        )
    try:
        native = json.loads(raw)
        envelope = json.loads(
            io_read_text(
                path.with_name("normal_execution_result.json"), encoding="utf-8"
            )
        )
        # Reuse the real native schema and mandatory-check contract, no new financial validator.
        from backtester.PerpetualResult_backtester import _validate_native_report

        _validate_native_report(native, envelope.get("result_validation"))
        if envelope.get("perpetual_backtest_result") != native or native.get(
            "table_row_counts"
        ) != envelope["result_validation"].get("table_row_counts"):
            raise ValueError("saved Summary/report differs")
        if (
            native.get("candidate_id") != candidate_id
            or native.get("result_materialization") != "summary_only"
            or native.get("detail_available") is not False
        ):
            raise ValueError("Summary candidate/mode differs")
        for key in ("request_hash", "source_content_hash", "execution_spec"):
            if not ref.get(key) or native.get(key) != ref[key]:
                raise ValueError("Summary immutable identity differs")
    except (OSError, ValueError, KeyError, TypeError, ValidationError) as exc:
        raise CandidateDetailLocatorError(
            "artifact_identity_mismatch", "native Summary ownership/validation differs"
        ) from exc
    return {
        "result_materialization": "summary_only",
        "detail_available": False,
        "summary_path": str(path),
        "summary_sha256": ref["summary_sha256"],
        "request_hash": ref["request_hash"],
        "source_content_hash": ref["source_content_hash"],
        "execution_spec": ref["execution_spec"],
    }


def write_candidate_detail_index(
    context: Dict[str, Any], *, managed_root: Path
) -> Dict[str, Any]:
    """Replace the Rust staging locator with one canonical Parquet index."""

    locator_path = Path(str(context.get("locator_path") or "")).resolve()
    try:
        locator_path.relative_to(managed_root.resolve())
    except ValueError as exc:
        raise CandidateDetailLocatorError(
            "artifact_path_escape", "shared locator escapes managed output root"
        ) from exc
    candidate_refs = context.get("candidate_refs")
    if not isinstance(candidate_refs, dict) or not candidate_refs:
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid", "shared locator has no candidate references"
        )
    rows: List[Dict[str, Any]] = []
    for candidate_id, candidate_ref in candidate_refs.items():
        ref = candidate_ref if isinstance(candidate_ref, dict) else {}
        tables = ref.get("tables") if isinstance(ref.get("tables"), dict) else {}
        if ref.get("result_materialization") == "summary_only":
            summary = _validated_summary_reference(ref, str(candidate_id), managed_root)
            rows.append(
                {
                    "schema_version": "candidate_detail_index.v1",
                    "storage_run_id": str(context.get("storage_run_id") or ""),
                    "candidate_count": int(context.get("candidate_count") or 0),
                    "candidate_id": str(candidate_id),
                    "candidate_index": int(ref.get("candidate_index") or 0),
                    "table_name": "verified_summary",
                    "path": summary["summary_path"],
                    "row_count": 1,
                    "record_kind": "verified_summary",
                    "detail_available": False,
                    "summary_sha256": summary["summary_sha256"],
                    "request_hash": summary["request_hash"],
                    "source_content_hash": summary["source_content_hash"],
                    "execution_spec_json": json.dumps(
                        summary["execution_spec"], sort_keys=True
                    ),
                }
            )
            continue
        if ref.get("detail_available") is False:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid", "Full candidate declares no detail"
            )
        validate_asset_ledger_roles(tables)
        validate_required_candidate_detail_tables(set(tables))
        for table_name, table_ref in tables.items():
            item = table_ref if isinstance(table_ref, dict) else {}
            rows.append(
                {
                    "schema_version": "candidate_detail_index.v1",
                    "storage_run_id": str(context.get("storage_run_id") or ""),
                    "candidate_count": int(context.get("candidate_count") or 0),
                    "candidate_id": str(candidate_id),
                    "candidate_index": int(ref.get("candidate_index") or 0),
                    "table_name": str(table_name),
                    "path": str(item.get("path") or ""),
                    "row_count": int(item.get("row_count") or 0),
                }
            )
    if not rows:
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid", "shared locator has no table references"
        )
    suffix = "_candidate_detail_locator.json"
    index_name = (
        "candidate_detail_index.parquet"
        if locator_path.name == "candidate_detail_locator.json"
        else (
            locator_path.name[: -len(suffix)] + "_candidate_detail_index.parquet"
            if locator_path.name.endswith(suffix)
            else locator_path.stem + "_candidate_detail_index.parquet"
        )
    )
    index_path = locator_path.with_name(index_name)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            prefix=index_path.name + ".",
            suffix=".tmp",
            dir=io_path(index_path.parent),
            delete=False,
        ) as handle:
            temporary_path = Path(handle.name)
        pd.DataFrame(rows).to_parquet(io_path(temporary_path), index=False)
        os.replace(io_path(temporary_path), io_path(index_path))
        temporary_path = None
    finally:
        if temporary_path is not None and io_is_file(temporary_path):
            os.unlink(io_path(temporary_path))
    digest = "sha256:" + hashlib.sha256(io_read_bytes(index_path)).hexdigest()
    os.unlink(io_path(locator_path))
    return {
        "schema_version": "shared_matrix_artifact_metadata.v2",
        "storage_run_id": str(context.get("storage_run_id") or ""),
        "candidate_count": int(context.get("candidate_count") or 0),
        "index_schema": "candidate_detail_index.v1",
        "index_path": str(index_path),
        "index_content_hash": digest,
        "hash_algorithm": "sha256",
        "reader": "shared_backtest_detail_reader.v1",
    }


def validate_required_candidate_detail_tables(table_names: set[str]) -> None:
    """Reject producer output that cannot satisfy canonical post-processing."""

    missing = [
        group
        for group, alternatives in REQUIRED_TABLE_ALTERNATIVES.items()
        if not table_names.intersection(alternatives)
    ]
    if missing:
        raise CandidateDetailLocatorError(
            "artifact_required_table_missing",
            "shared candidate result is missing required canonical table group: "
            + ", ".join(missing),
            details={"missing_table_groups": missing},
        )


def load_candidate_detail_index(
    metadata: Dict[str, Any],
    *,
    managed_root: Path,
    candidate_id: str | None = None,
) -> Dict[str, Any]:
    """Validate one canonical Parquet index and resolve bounded table references."""

    if (
        metadata.get("schema_version") != "shared_matrix_artifact_metadata.v2"
        or metadata.get("index_schema") != "candidate_detail_index.v1"
        or metadata.get("hash_algorithm") != "sha256"
    ):
        raise CandidateDetailLocatorError(
            "artifact_stale", "shared candidate index metadata is incompatible"
        )
    index_path = Path(str(metadata.get("index_path") or ""))
    try:
        index_path = index_path.resolve()
        index_path.relative_to(managed_root.resolve())
    except (OSError, ValueError) as exc:
        raise CandidateDetailLocatorError(
            "artifact_path_escape", "shared candidate index escapes managed artifacts"
        ) from exc
    if not io_is_file(index_path):
        raise CandidateDetailLocatorError(
            "artifact_unavailable", "shared candidate index is missing"
        )
    actual_hash = "sha256:" + hashlib.sha256(io_read_bytes(index_path)).hexdigest()
    if actual_hash != str(metadata.get("index_content_hash") or ""):
        raise CandidateDetailLocatorError(
            "artifact_hash_mismatch",
            "shared candidate index hash does not match metadata",
        )
    try:
        frame = pd.read_parquet(io_path(index_path))
    except Exception as exc:
        raise CandidateDetailLocatorError(
            "artifact_unavailable", "shared candidate index cannot be read"
        ) from exc
    required = {
        "schema_version",
        "storage_run_id",
        "candidate_count",
        "candidate_id",
        "candidate_index",
        "table_name",
        "path",
        "row_count",
    }
    if not required.issubset(frame.columns) or frame.empty:
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid", "shared candidate index columns are invalid"
        )
    if set(frame["schema_version"].astype(str)) != {"candidate_detail_index.v1"}:
        raise CandidateDetailLocatorError(
            "artifact_stale", "shared candidate index schema is incompatible"
        )
    storage_run_id = str(metadata.get("storage_run_id") or "")
    expected_count = int(metadata.get("candidate_count") or 0)
    if (
        set(frame["storage_run_id"].astype(str)) != {storage_run_id}
        or set(frame["candidate_count"].astype(int)) != {expected_count}
        or frame["candidate_id"].astype(str).nunique() != expected_count
    ):
        raise CandidateDetailLocatorError(
            "artifact_identity_mismatch", "shared candidate index identity is invalid"
        )
    if candidate_id is not None:
        frame = frame.loc[frame["candidate_id"].astype(str) == str(candidate_id)]
        if frame.empty:
            raise CandidateDetailLocatorError(
                "artifact_unavailable", "shared candidate index has no candidate entry"
            )
    tables: Dict[str, Dict[str, Any]] = {}
    tables_by_candidate: Dict[str, Dict[str, Dict[str, Any]]] = {}
    table_paths: Dict[str, List[str]] = {}
    summary_refs: Dict[str, Dict[str, Any]] = {}
    summary_mask = (
        frame["record_kind"].eq("verified_summary")
        if "record_kind" in frame
        else pd.Series(False, index=frame.index)
    )
    for candidate, group in frame.groupby("candidate_id", sort=False):
        summary_group = group.loc[summary_mask.loc[group.index]]
        if not summary_group.empty:
            if len(group) != 1:
                raise CandidateDetailLocatorError(
                    "artifact_identity_mismatch", "Summary has mixed detail records"
                )
            record = summary_group.iloc[0].to_dict()
            try:
                ref = {
                    "result_materialization": "summary_only",
                    "detail_available": False,
                    "tables": {},
                    "summary_path": record["path"],
                    "summary_sha256": record["summary_sha256"],
                    "request_hash": record["request_hash"],
                    "source_content_hash": record["source_content_hash"],
                    "execution_spec": json.loads(record["execution_spec_json"]),
                }
                if (
                    record["detail_available"] is not False
                    or record["table_name"] != "verified_summary"
                    or record["row_count"] != 1
                ):
                    raise ValueError("invalid Summary index record")
                ref["detail_available"] = False
                summary_refs[str(candidate)] = _validated_summary_reference(
                    ref, str(candidate), managed_root
                )
            except (KeyError, ValueError, TypeError) as exc:
                if isinstance(exc, CandidateDetailLocatorError):
                    raise
                raise CandidateDetailLocatorError(
                    "artifact_locator_invalid", "Summary index record invalid"
                ) from exc
            continue
        validate_required_candidate_detail_tables(set(group["table_name"].astype(str)))
        ledger_group = group.loc[group["table_name"].isin(ASSET_LEDGER_TABLES)]
        if ledger_group["table_name"].duplicated().any():
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch", "duplicate candidate asset ledger role"
            )
        ledger_refs = {
            str(row["table_name"]): {"row_count": row["row_count"]}
            for row in group.to_dict(orient="records")
            if str(row["table_name"]) in ASSET_LEDGER_TABLES
        }
        validate_asset_ledger_roles(ledger_refs)
    for record in frame.loc[~summary_mask].to_dict(orient="records"):
        table_name = str(record["table_name"])
        if candidate_id is not None and table_name in tables:
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch",
                f"duplicate candidate table role: {table_name}",
            )
        path = Path(str(record["path"]))
        try:
            path = path.resolve()
            path.relative_to(managed_root.resolve())
        except (OSError, ValueError) as exc:
            raise CandidateDetailLocatorError(
                "artifact_path_escape",
                "shared candidate table escapes managed artifacts",
            ) from exc
        if not io_is_file(path):
            raise CandidateDetailLocatorError(
                "artifact_unavailable",
                f"shared candidate table is missing: {table_name}",
            )
        table_paths.setdefault(table_name, []).append(str(path))
        references = tables_by_candidate.setdefault(str(record["candidate_id"]), {})
        if table_name in references:
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch", "duplicate candidate table role",
            )
        reference = {"path": str(path), "row_count": int(record.get("row_count") or 0)}
        tables[table_name] = references[table_name] = reference
    return {
        "index_path": str(index_path),
        "index_content_hash": actual_hash,
        "candidate_id": candidate_id,
        "tables": tables,
        "table_paths": table_paths,
        "tables_by_candidate": tables_by_candidate,
        "summary_refs": summary_refs,
        "detail_available": candidate_id not in summary_refs
        if candidate_id is not None
        else not bool(summary_refs),
    }


def load_validated_shared_locator(
    locator_path: Path,
    *,
    managed_root: Path,
    expected_run_id: str,
    expected_candidate_count: int,
) -> Dict[str, Any]:
    """Read and validate one shared matrix locator exactly once.

    The returned context is intentionally JSON-compatible so the orchestrator
    can carry the run-level manifest metadata without copying it into every
    candidate row.  No Parquet contents are opened here.
    """
    try:
        resolved_locator = locator_path.resolve()
        resolved_locator.relative_to(managed_root.resolve())
        manifest = json.loads(io_read_text(resolved_locator, encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
        raise CandidateDetailLocatorError(
            "artifact_unavailable", "shared candidate locator cannot be read"
        ) from exc
    if (
        not isinstance(manifest, dict)
        or manifest.get("schema_version") != "candidate_detail_locator_manifest.v1"
        or str(manifest.get("run_id") or "") != str(expected_run_id)
        or int(manifest.get("candidate_count") or 0) != int(expected_candidate_count)
    ):
        raise CandidateDetailLocatorError(
            "artifact_stale", "shared candidate locator identity is invalid"
        )
    raw_candidates = manifest.get("candidates")
    if not isinstance(raw_candidates, list):
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid",
            "shared candidate locator candidates are invalid",
        )
    try:
        table_paths = resolve_shared_locator_table_paths(
            manifest.get("table_paths"),
            managed_root=managed_root,
            allow_scalar=False,
            allow_empty=bool(raw_candidates)
            and all(
                isinstance(ref, dict)
                and ref.get("result_materialization") == "summary_only"
                for ref in raw_candidates
            ),
        )
    except CandidateDetailLocatorError:
        raise
    approved_paths = {path for paths in table_paths.values() for path in paths}
    candidate_refs: Dict[str, Dict[str, Any]] = {}
    for raw_candidate in raw_candidates:
        if not isinstance(raw_candidate, dict):
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid", "shared candidate locator entry is invalid"
            )
        candidate_id = str(raw_candidate.get("candidate_id") or "").strip()
        if not candidate_id or candidate_id in candidate_refs:
            raise CandidateDetailLocatorError(
                "artifact_identity_mismatch",
                "shared candidate locator candidate ids are invalid",
            )
        if raw_candidate.get("result_materialization") == "summary_only":
            summary = _validated_summary_reference(
                raw_candidate, candidate_id, managed_root
            )
            candidate_refs[candidate_id] = {
                "candidate_index": int(raw_candidate.get("candidate_index") or 0),
                "tables": {},
                **summary,
            }
            continue
        raw_tables = raw_candidate.get("tables")
        if not isinstance(raw_tables, dict):
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "shared candidate locator table refs are invalid",
            )
        candidate_tables: Dict[str, Dict[str, Any]] = {}
        for table_name, raw_ref in raw_tables.items():
            ref = raw_ref if isinstance(raw_ref, dict) else {"path": raw_ref}
            raw_path = ref.get("path")
            if not isinstance(raw_path, str) or not raw_path.strip():
                raise CandidateDetailLocatorError(
                    "artifact_locator_invalid",
                    f"shared candidate locator table ref is missing: {table_name}",
                )
            path = Path(raw_path).resolve()
            if path not in approved_paths:
                raise CandidateDetailLocatorError(
                    "artifact_path_escape",
                    f"shared candidate table ref is not declared by locator: {table_name}",
                )
            candidate_tables[str(table_name)] = {
                "path": str(path),
                **{str(key): value for key, value in ref.items() if str(key) != "path"},
            }
        validate_asset_ledger_roles(candidate_tables)
        candidate_refs[candidate_id] = {
            "candidate_index": int(raw_candidate.get("candidate_index") or 0),
            "tables": candidate_tables,
        }
    if len(candidate_refs) != expected_candidate_count:
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid",
            "shared candidate locator coverage is incomplete",
        )
    return {
        "schema_version": "shared_matrix_artifact_metadata.v1",
        "storage_run_id": str(expected_run_id),
        "locator_schema": "candidate_detail_locator_manifest.v1",
        "locator_path": str(resolved_locator),
        "table_paths": {
            str(name): [str(path) for path in paths]
            for name, paths in table_paths.items()
        },
        "candidate_refs": candidate_refs,
        "candidate_count": int(expected_candidate_count),
        "approved_paths": [str(path) for path in sorted(approved_paths)],
    }


def resolve_shared_locator_table_paths(
    raw_table_paths: Any,
    *,
    managed_root: Path,
    allow_scalar: bool = True,
    allow_empty: bool = False,
) -> Dict[str, List[Path]]:
    """Normalize and validate shared locator table parts without opening them.

    Rust matrix locators use a list of candidate-specific Parquet paths for
    every table.  ``allow_scalar`` keeps the same helper usable by older
    single-table descriptors while the manifest validator can require the
    current list-of-parts shape.  Only path containment and file existence are
    checked here; Parquet contents remain the detail reader's responsibility.
    """
    if isinstance(raw_table_paths, dict) and not raw_table_paths and allow_empty:
        return {}
    if not isinstance(raw_table_paths, dict) or not raw_table_paths:
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid",
            "shared result locator table_paths must be a non-empty object",
        )
    try:
        root = managed_root.resolve()
    except OSError as exc:
        raise CandidateDetailLocatorError(
            "artifact_path_escape", "shared result managed root cannot be resolved"
        ) from exc

    resolved: Dict[str, List[Path]] = {}
    for raw_name, raw_value in raw_table_paths.items():
        table_name = str(raw_name).strip()
        if not table_name:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                "shared result locator table name is empty",
            )
        if isinstance(raw_value, list):
            raw_parts = raw_value
        elif allow_scalar and isinstance(raw_value, str):
            raw_parts = [raw_value]
        else:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                f"shared result locator table parts have invalid shape: {table_name}",
            )
        if not raw_parts:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                f"shared result locator table parts are empty: {table_name}",
            )
        table_parts: List[Path] = []
        for raw_part in raw_parts:
            if not isinstance(raw_part, str) or not raw_part.strip():
                raise CandidateDetailLocatorError(
                    "artifact_locator_invalid",
                    f"shared result locator table part is invalid: {table_name}",
                )
            path = Path(raw_part)
            try:
                resolved_path = path.resolve()
                resolved_path.relative_to(root)
            except (OSError, ValueError) as exc:
                raise CandidateDetailLocatorError(
                    "artifact_path_escape",
                    f"shared result table escapes managed output root: {table_name}",
                ) from exc
            if not io_is_file(resolved_path):
                raise CandidateDetailLocatorError(
                    "artifact_unavailable",
                    f"shared result table does not exist: {table_name}",
                )
            table_parts.append(resolved_path)
        resolved[table_name] = table_parts
    return resolved


def build_candidate_detail_locator(run_id: str, candidate_id: str) -> Dict[str, str]:
    run_id_text = str(run_id or "").strip()
    candidate_id_text = str(candidate_id or "").strip()
    if not run_id_text or not candidate_id_text:
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid",
            "candidate detail locator requires run and candidate identities",
        )
    return {
        "schema_version": LOCATOR_SCHEMA_VERSION,
        "contract_id": LOCATOR_CONTRACT_ID,
        "run_id": run_id_text,
        "candidate_id": candidate_id_text,
        "reader": LOCATOR_READER,
        "source": LOCATOR_SOURCE,
        "status": LOCATOR_STATUS,
    }


def validate_candidate_detail_locator(
    locator: Any,
    *,
    run_id: str,
    candidate_id: str,
) -> Dict[str, str]:
    if not isinstance(locator, dict):
        raise CandidateDetailLocatorError(
            "artifact_locator_invalid", "candidate detail locator must be an object"
        )
    expected = build_candidate_detail_locator(run_id, candidate_id)
    for key in ("schema_version", "contract_id", "run_id", "candidate_id"):
        if str(locator.get(key) or "") != expected[key]:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                f"candidate detail locator {key} does not match the request",
            )
    for key in ("reader", "source", "status"):
        if str(locator.get(key) or "") != expected[key]:
            raise CandidateDetailLocatorError(
                "artifact_locator_invalid",
                f"candidate detail locator {key} is unsupported",
            )
    return {key: str(locator[key]) for key in expected}
