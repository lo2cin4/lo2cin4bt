"""Atomic, fail-closed result package publication and reading.

The committed manifest is the only locator accepted by this module.  Large
result tables stay on disk; listing reads only this small metadata file and
detail reads verify one referenced artifact on demand.
"""

from __future__ import annotations

import hashlib
import copy
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import csv
import io
import json
import os
import re
import secrets
from pathlib import Path
from typing import Any, Iterable, Mapping, TextIO

from .artifact_coordination import serialized_package, serialized_package_read
from runtime_contracts.windows_path_io import (
    io_path,
    is_file as io_is_file,
    is_symlink as io_is_symlink,
    open_binary,
    read_bytes as io_read_bytes,
    read_text as io_read_text,
)


_read_scope_state = ContextVar("result_package_read_scope", default=None)
_matrix_snapshot_state = ContextVar("result_package_matrix_snapshot", default=None)


PACKAGE_SCHEMA = "result_package_manifest.v1"
PACKAGE_CONTRACT = "lo2cin4bt.result_package.v1"
PACKAGE_STATUS = "committed"
PACKAGE_ABSENCE_CODES = frozenset({"package_not_committed"})
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$")
_JSON_CONTENT_SCHEMA_BY_RECORD_IDENTITY = {
    ("cash_valuation_series_manifest.v1", "cash_valuation_series_manifest.v1"):
        "cash_valuation_series.v1",
}


class ResultPackageError(ValueError):
    """Stable fail-closed error for package publication or reads."""

    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code

    @property
    def is_preverification_absence(self) -> bool:
        """Return true only when no committed package exists to verify."""

        return self.code in PACKAGE_ABSENCE_CODES


@dataclass(frozen=True)
class PreparedResultPackage:
    app_root: Path
    run_id: str
    manifest: dict[str, Any]


class ResultPackageStore:
    """Publish and read one committed package rooted at one app output root."""

    def __init__(self, app_root: Path):
        self.app_root = Path(app_root).resolve()
        self.package_root = self.app_root / "result_packages"
        self._require_managed_root()

    @contextmanager
    def read_scope(self):
        """Reuse only validated manifests while comparing current commit bytes."""
        if _read_scope_state.get() is not None:
            yield
            return
        token = _read_scope_state.set({})
        try:
            yield
        finally:
            _read_scope_state.reset(token)

    @contextmanager
    def matrix_snapshot_scope(self):
        """Opt-in committed-entry snapshot; recheck actual commit on success."""
        entries, artifacts = {}, {}
        token = _matrix_snapshot_state.set((self, entries, artifacts))
        try:
            yield entries, artifacts
            for path, (record, expected, _owner) in artifacts.items():
                if self._resolve_record_path(record) != path or self._measure_file(path) != expected:
                    raise ResultPackageError("artifact_changed", str(path))
            for run_id, entry in entries.items():
                if self._verified_entry_current(run_id)["raw"] != entry["raw"]:
                    raise ResultPackageError("artifact_changed", run_id)
        finally:
            _matrix_snapshot_state.reset(token)

    def matrix_artifacts_by_type(self, run_id: str, artifact_type: str) -> list[dict[str, Any]]:
        """Return isolated matching records without copying the complete manifest."""
        entry = self._verified_entry(run_id)
        return [copy.deepcopy(row) for row in entry["payload"]["artifacts"]
                if row["artifact_type"] == artifact_type]

    @staticmethod
    def _filesystem_path(value: Path | str) -> Path:
        """Return one comparable path without Windows' extended-length prefix."""

        text = os.fspath(value)
        if os.name == "nt":
            if text.startswith("\\\\?\\UNC\\"):
                text = "\\\\" + text[8:]
            elif text.startswith("\\\\?\\"):
                text = text[4:]
        return Path(text)

    @classmethod
    def _resolve_existing_path(cls, value: Path | str) -> Path:
        """Resolve a validated file through the Windows long-path I/O spelling."""

        resolved = Path(io_path(value)).resolve(strict=True)
        return cls._filesystem_path(str(resolved))

    def commit_path(self, run_id: str) -> Path:
        self._require_id(run_id, "run_identity")
        return self.package_root / f"{run_id}.json"

    @serialized_package
    def publish(
        self,
        *,
        run_id: str,
        workflow: str,
        candidates: Iterable[Mapping[str, Any]],
        artifacts: Iterable[Mapping[str, Any]],
    ) -> dict[str, Any]:
        prepared = self._prepare_publication(run_id=run_id, workflow=workflow, candidates=candidates, artifacts=artifacts)
        self._atomic_commit(run_id, prepared.manifest)
        return prepared.manifest

    @serialized_package
    def prepare_publication(
        self,
        *,
        run_id: str,
        workflow: str,
        candidates: Iterable[Mapping[str, Any]],
        artifacts: Iterable[Mapping[str, Any]],
    ) -> PreparedResultPackage:
        """Validate all inputs and assemble the locator without publishing it."""
        return self._prepare_publication(run_id=run_id, workflow=workflow, candidates=candidates, artifacts=artifacts)

    @serialized_package
    def commit_prepared(self, *, run_id: str, prepared: PreparedResultPackage) -> dict[str, Any]:
        """Commit the prevalidated manifest with the normal per-run writer."""
        if prepared.app_root != self.app_root or prepared.run_id != run_id:
            raise ResultPackageError("run_identity", run_id)
        self._atomic_commit(run_id, prepared.manifest)
        return prepared.manifest

    def _prepare_publication(
        self,
        *,
        run_id: str,
        workflow: str,
        candidates: Iterable[Mapping[str, Any]],
        artifacts: Iterable[Mapping[str, Any]],
    ) -> PreparedResultPackage:
        self._require_managed_root()
        self._require_id(run_id, "run_identity")
        workflow_text = str(workflow or "").strip()
        if not workflow_text or not isinstance(workflow, str):
            raise ResultPackageError("workflow_invalid", "workflow is required")

        candidate_rows: list[dict[str, Any]] = []
        candidate_ids: set[str] = set()
        for raw in candidates:
            if not isinstance(raw, Mapping):
                raise ResultPackageError("candidate_identity", "candidate must be an object")
            candidate_id = str(raw.get("candidate_id") or raw.get("backtest_id") or "").strip()
            self._require_id(candidate_id, "candidate_identity")
            if candidate_id in candidate_ids:
                raise ResultPackageError("duplicate_candidate", candidate_id)
            candidate_ids.add(candidate_id)
            candidate_rows.append({"candidate_id": candidate_id, "artifact_refs": []})

        artifact_rows: list[dict[str, Any]] = []
        seen_paths: set[str] = set()
        seen_candidate_types: set[tuple[str, str]] = set()
        for raw in artifacts:
            if not isinstance(raw, Mapping):
                raise ResultPackageError("artifact_invalid", "artifact must be an object")
            raw_path = raw.get("path")
            if not raw_path:
                raise ResultPackageError("artifact_missing", "artifact path is missing")
            path = self._filesystem_path(str(raw_path))
            if path.is_symlink():
                raise ResultPackageError("artifact_path_escape", "symlink artifacts are not allowed")
            if not io_is_file(path):
                raise ResultPackageError("artifact_missing", str(path))
            try:
                resolved = self._resolve_existing_path(path)
                resolved.relative_to(self.app_root)
            except (OSError, ValueError) as exc:
                raise ResultPackageError(
                    "artifact_path_escape", "artifact is outside the app output root"
                ) from exc
            if not io_is_file(resolved):
                raise ResultPackageError("artifact_missing", str(resolved))
            relative = resolved.relative_to(self.app_root).as_posix()
            if relative in seen_paths:
                raise ResultPackageError("duplicate_artifact", relative)
            seen_paths.add(relative)
            artifact_type = str(raw.get("artifact_type") or "").strip()
            schema_version = raw.get("schema_version")
            candidate_id = str(raw.get("candidate_id") or "").strip()
            if not artifact_type:
                raise ResultPackageError("artifact_type", relative)
            if not isinstance(schema_version, str) or not schema_version.strip():
                raise ResultPackageError("artifact_schema", relative)
            if candidate_id:
                self._require_id(candidate_id, "candidate_identity")
                if candidate_id not in candidate_ids:
                    raise ResultPackageError("candidate_identity", candidate_id)
                candidate_key = (candidate_id, artifact_type)
                if candidate_key in seen_candidate_types:
                    raise ResultPackageError("duplicate_artifact", str(candidate_key))
                seen_candidate_types.add(candidate_key)
            row_count = raw.get("row_count")
            if not isinstance(row_count, int) or isinstance(row_count, bool) or row_count < 0:
                raise ResultPackageError("row_count", relative)
            before_size, before_hash = self._measure_file(resolved)
            actual_rows = self._count_rows(resolved)
            if actual_rows is not None and actual_rows != row_count:
                raise ResultPackageError("row_count", relative)
            size_bytes, content_hash = self._measure_file(resolved)
            if (before_size, before_hash) != (size_bytes, content_hash):
                raise ResultPackageError("artifact_changed", relative)
            # Optional producer proof binds a previously validated immutable
            # artifact to this commit, including the gap before publication.
            if (
                raw.get("expected_content_hash") is not None
                and raw["expected_content_hash"] != content_hash
            ) or (
                raw.get("expected_size_bytes") is not None
                and raw["expected_size_bytes"] != size_bytes
            ):
                raise ResultPackageError("artifact_changed", relative)
            record: dict[str, Any] = {
                "relative_path": relative,
                "artifact_type": artifact_type,
                "schema_version": schema_version,
                "row_count": row_count,
                "size_bytes": size_bytes,
                "content_hash": content_hash,
            }
            if candidate_id:
                record["candidate_id"] = candidate_id
            artifact_rows.append(record)

        by_candidate = {row["candidate_id"]: row for row in candidate_rows}
        for record in artifact_rows:
            artifact_candidate_id = record.get("candidate_id")
            if artifact_candidate_id:
                by_candidate[artifact_candidate_id]["artifact_refs"].append(record["relative_path"])

        payload: dict[str, Any] = {
            "schema_version": PACKAGE_SCHEMA,
            "contract_id": PACKAGE_CONTRACT,
            "status": PACKAGE_STATUS,
            "run_id": run_id,
            "workflow": workflow_text,
            "candidates": candidate_rows,
            "artifacts": artifact_rows,
        }
        return PreparedResultPackage(self.app_root, run_id, payload)

    @serialized_package
    def append_artifacts(
        self,
        *,
        run_id: str,
        artifacts: Iterable[Mapping[str, Any]],
        replace_artifact_types: Iterable[str] = (),
        replace_candidate_artifacts: Iterable[tuple[str, str]] = (),
    ) -> dict[str, Any]:
        return self._append_artifacts_locked(
            run_id=run_id, artifacts=artifacts,
            replace_artifact_types=replace_artifact_types,
            replace_candidate_artifacts=replace_candidate_artifacts,
        )

    def _append_artifacts_locked(
        self, *, run_id: str, artifacts: Iterable[Mapping[str, Any]],
        replace_artifact_types: Iterable[str],
        replace_candidate_artifacts: Iterable[tuple[str, str]],
    ) -> dict[str, Any]:
        """Atomically append closed artifacts without re-reading retained files."""

        self._require_managed_root()
        current = self._load_committed(run_id)
        replacements = {
            str(value).strip()
            for value in replace_artifact_types
            if str(value).strip()
        }
        candidate_replacements = set(replace_candidate_artifacts)
        appended: list[dict[str, Any]] = []
        for item in artifacts:
            if not isinstance(item, Mapping):
                raise ResultPackageError(
                    "artifact_invalid", "artifact must be an object"
                )
            appended.append(dict(item))
        if not appended and not replacements and not candidate_replacements:
            return current

        candidate_ids = {
            str(row["candidate_id"])
            for row in current["candidates"]
        }
        new_records = [
            self._prepare_incremental_artifact(raw, candidate_ids)
            for raw in appended
        ]
        appended_types = {record["artifact_type"] for record in new_records}
        missing_replacements = replacements - appended_types
        missing_candidate_replacements = candidate_replacements - {
            (str(record.get("candidate_id") or ""), record["artifact_type"])
            for record in new_records
        }
        if missing_candidate_replacements:
            raise ResultPackageError("replacement_missing", str(sorted(missing_candidate_replacements)))
        if missing_replacements:
            raise ResultPackageError(
                "replacement_missing",
                ",".join(sorted(missing_replacements)),
            )

        replacement_paths = {record["relative_path"] for record in new_records}
        retained = [
            dict(record)
            for record in current["artifacts"]
            if record["relative_path"] not in replacement_paths
            and record["artifact_type"] not in replacements
            and (str(record.get("candidate_id") or ""), record["artifact_type"]) not in candidate_replacements
        ]
        final_artifacts = [*retained, *new_records]
        self._validate_incremental_artifact_identity(final_artifacts)

        candidate_rows: list[dict[str, Any]] = [
            {"candidate_id": str(row["candidate_id"]), "artifact_refs": []}
            for row in current["candidates"]
        ]
        by_candidate = {row["candidate_id"]: row for row in candidate_rows}
        for record in final_artifacts:
            candidate_id = record.get("candidate_id")
            if candidate_id:
                by_candidate[str(candidate_id)]["artifact_refs"].append(
                    record["relative_path"]
                )

        payload: dict[str, Any] = {
            "schema_version": PACKAGE_SCHEMA,
            "contract_id": PACKAGE_CONTRACT,
            "status": PACKAGE_STATUS,
            "run_id": run_id,
            "workflow": current["workflow"],
            "candidates": candidate_rows,
            "artifacts": final_artifacts,
        }
        if "registry_commit_hash" in current:
            payload["registry_commit_hash"] = current["registry_commit_hash"]
        self._validate_manifest(payload, run_id)
        self._atomic_commit(run_id, payload)
        return payload

    def _prepare_incremental_artifact(
        self,
        raw: Mapping[str, Any],
        candidate_ids: set[str],
    ) -> dict[str, Any]:
        """Validate one new closed artifact and return its immutable record."""

        if not isinstance(raw, Mapping):
            raise ResultPackageError("artifact_invalid", "artifact must be an object")
        raw_path = raw.get("path")
        if not raw_path:
            raise ResultPackageError("artifact_missing", "artifact path is missing")
        path = self._filesystem_path(str(raw_path))
        if path.is_symlink():
            raise ResultPackageError(
                "artifact_path_escape", "symlink artifacts are not allowed"
            )
        if not io_is_file(path):
            raise ResultPackageError("artifact_missing", str(path))
        try:
            resolved = self._resolve_existing_path(path)
            resolved.relative_to(self.app_root)
        except (OSError, ValueError) as exc:
            raise ResultPackageError(
                "artifact_path_escape", "artifact is outside the app output root"
            ) from exc
        if not io_is_file(resolved):
            raise ResultPackageError("artifact_missing", str(resolved))

        relative = resolved.relative_to(self.app_root).as_posix()
        artifact_type = str(raw.get("artifact_type") or "").strip()
        schema_version = raw.get("schema_version")
        candidate_id = str(raw.get("candidate_id") or "").strip()
        if not artifact_type:
            raise ResultPackageError("artifact_type", relative)
        if not isinstance(schema_version, str) or not schema_version.strip():
            raise ResultPackageError("artifact_schema", relative)
        if candidate_id:
            self._require_id(candidate_id, "candidate_identity")
            if candidate_id not in candidate_ids:
                raise ResultPackageError("candidate_identity", candidate_id)
        row_count = raw.get("row_count")
        if (
            not isinstance(row_count, int)
            or isinstance(row_count, bool)
            or row_count < 0
        ):
            raise ResultPackageError("row_count", relative)

        before_size, before_hash = self._measure_file(resolved)
        actual_rows = self._count_rows(resolved)
        if actual_rows is not None and actual_rows != row_count:
            raise ResultPackageError("row_count", relative)
        size_bytes, content_hash = self._measure_file(resolved)
        if (before_size, before_hash) != (size_bytes, content_hash):
            raise ResultPackageError("artifact_changed", relative)

        record: dict[str, Any] = {
            "relative_path": relative,
            "artifact_type": artifact_type,
            "schema_version": schema_version,
            "row_count": row_count,
            "size_bytes": size_bytes,
            "content_hash": content_hash,
        }
        if candidate_id:
            record["candidate_id"] = candidate_id
        return record

    @staticmethod
    def _validate_incremental_artifact_identity(
        artifacts: Iterable[Mapping[str, Any]],
    ) -> None:
        seen_paths: set[str] = set()
        seen_candidate_types: set[tuple[str, str]] = set()
        for record in artifacts:
            relative = str(record.get("relative_path") or "")
            if relative in seen_paths:
                raise ResultPackageError("duplicate_artifact", relative)
            seen_paths.add(relative)
            candidate_id = str(record.get("candidate_id") or "")
            if not candidate_id:
                continue
            candidate_key = (
                candidate_id,
                str(record.get("artifact_type") or ""),
            )
            if candidate_key in seen_candidate_types:
                raise ResultPackageError("duplicate_artifact", str(candidate_key))
            seen_candidate_types.add(candidate_key)

    def list_metadata(self, run_id: str) -> dict[str, Any]:
        """Return bounded package metadata; never opens detail artifacts."""

        payload = self._verified_entry(run_id)["payload"]
        return {
            "schema_version": payload["schema_version"],
            "contract_id": payload["contract_id"],
            "status": payload["status"],
            "run_id": payload["run_id"],
            "workflow": payload["workflow"],
            "candidates": [
                {"candidate_id": row["candidate_id"]}
                for row in payload["candidates"]
            ],
        }

    def load_committed(
        self, run_id: str, *, artifact_types: frozenset[str] | None = None,
        artifact_filenames: frozenset[str] | None = None,
    ) -> dict[str, Any]:
        """Read the verified manifest, copying only requested artifact records."""

        if artifact_types is not None or artifact_filenames is not None:
            payload = self._verified_entry(run_id)["payload"]
            return copy.deepcopy({
                **payload,
                "artifacts": [
                    row for row in payload["artifacts"]
                    if (artifact_types is not None and row["artifact_type"] in artifact_types)
                    or (artifact_filenames is not None and Path(row["relative_path"]).name in artifact_filenames)
                ],
            })

        return self._load_committed(run_id)

    def require_candidate(self, run_id: str, candidate_id: str) -> dict[str, Any]:
        entry = self._verified_entry(run_id)
        self._require_id(candidate_id, "candidate_identity")
        row = entry["candidates"].get(candidate_id)
        if row is not None:
            return copy.deepcopy(row)
        raise ResultPackageError("candidate_not_published", candidate_id)

    def require_artifact_path(self, run_id: str, path: Path) -> dict[str, Any]:
        record, _ = self._artifact_path_snapshot(run_id, path)
        return record

    def _artifact_path_snapshot(self, run_id: str, path: Path) -> tuple[dict[str, Any], bytes]:
        entry = self._verified_entry(run_id)
        try:
            relative = self._filesystem_path(path).resolve().relative_to(self.app_root).as_posix()
        except (OSError, ValueError) as exc:
            raise ResultPackageError("artifact_path", str(path)) from exc
        row = entry["artifacts"].get(relative)
        if row is not None:
            return copy.deepcopy(row), entry["raw"]
        raise ResultPackageError("artifact_locator", relative)

    def verify_artifact_path(self, run_id: str, path: Path) -> dict[str, Any]:
        """Verify one committed artifact's current bytes without loading its data model."""

        record = self.require_artifact_path(run_id, path)
        resolved = self._resolve_record_path(record)
        actual_size, actual_hash = self._measure_file(resolved)
        if actual_size != record["size_bytes"]:
            raise ResultPackageError("artifact_size", record["relative_path"])
        if actual_hash != record["content_hash"]:
            raise ResultPackageError("artifact_hash", record["relative_path"])
        actual_rows = self._count_rows(resolved)
        if actual_rows is not None and actual_rows != record["row_count"]:
            raise ResultPackageError("row_count", record["relative_path"])
        if resolved.suffix.lower() == ".json":
            try:
                payload = json.loads(io_read_text(resolved, encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError) as exc:
                raise ResultPackageError("artifact_schema", record["relative_path"]) from exc
            self._validate_json_payload_schema(record, payload)
        snapshot = _matrix_snapshot_state.get()
        if snapshot is not None and snapshot[0] is self:
            snapshot[2][resolved] = (copy.deepcopy(record), (record["size_bytes"], record["content_hash"]), run_id)
        return record

    def read_verified_json_bytes(self, run_id: str, path: Path) -> tuple[dict[str, Any], bytes]:
        """Read current committed JSON bytes, reusing successful proofs only in this scope."""
        record, commit_before = self._artifact_path_snapshot(run_id, path)
        commit = self.commit_path(run_id).read_bytes()
        if commit != commit_before:
            raise ResultPackageError("artifact_changed", str(path))
        resolved = self._resolve_record_path(record)
        if resolved.suffix.lower() != ".json":
            raise ResultPackageError("artifact_schema", str(resolved))
        try:
            with open_binary(resolved) as handle:
                before = os.fstat(handle.fileno())
                content = handle.read()
                after = os.fstat(handle.fileno())
        except OSError as exc:
            raise ResultPackageError("artifact_unavailable", str(resolved)) from exc
        if (before.st_size, before.st_mtime_ns, before.st_dev, before.st_ino) != (
            after.st_size, after.st_mtime_ns, after.st_dev, after.st_ino
        ):
            raise ResultPackageError("artifact_changed", str(resolved))
        if len(content) != record["size_bytes"]:
            raise ResultPackageError("artifact_size", record["relative_path"])
        if self._hash_bytes(content) != record["content_hash"]:
            raise ResultPackageError("artifact_hash", record["relative_path"])
        scope = _read_scope_state.get()
        key = ("json-proof", self, self.app_root, run_id, str(resolved), commit,
               json.dumps(record, sort_keys=True, separators=(",", ":")))
        if scope is None or key not in scope:
            try:
                payload = json.loads(content.decode("utf-8"))
            except (UnicodeError, json.JSONDecodeError) as exc:
                raise ResultPackageError("artifact_schema", record["relative_path"]) from exc
            rows = len(payload) if isinstance(payload, list) else (
                len(payload["rows"]) if isinstance(payload, dict) and isinstance(payload.get("rows"), list) else 1
            )
            if rows != record["row_count"]:
                raise ResultPackageError("row_count", record["relative_path"])
            self._validate_json_payload_schema(record, payload)
            if scope is not None:
                scope[key] = True
        snapshot = _matrix_snapshot_state.get()
        if snapshot is not None and snapshot[0] is self:
            snapshot[2][resolved] = (copy.deepcopy(record), (record["size_bytes"], record["content_hash"]), run_id)
        return record, content

    def require_candidate_artifact(
        self,
        run_id: str,
        candidate_id: str,
        artifact_types: Iterable[str],
    ) -> tuple[dict[str, Any], Path]:
        """Resolve one candidate artifact only through its committed reference."""

        candidate = self.require_candidate(run_id, candidate_id)
        allowed = {str(value) for value in artifact_types}
        refs = set(candidate.get("artifact_refs") or [])
        entry = self._verified_entry(run_id)
        matches = [row for kind in allowed for row in entry["by_candidate_type"].get((candidate_id, kind), ())
                   if row.get("relative_path") in refs]
        if len(matches) != 1:
            raise ResultPackageError(
                "artifact_locator", "candidate artifact is not uniquely published"
            )
        record = copy.deepcopy(matches[0])
        return record, self._resolve_record_path(record)

    @serialized_package_read
    def read_artifact(self, run_id: str, candidate_id: str, artifact_type: str) -> Any:
        entry = self._verified_entry(run_id)
        self._require_id(candidate_id, "candidate_identity")
        matches = entry["by_candidate_type"].get((candidate_id, artifact_type), ())
        if len(matches) != 1:
            raise ResultPackageError("artifact_locator", "candidate artifact is not unique")
        record = copy.deepcopy(matches[0])
        path = self._resolve_record_path(record)
        content = io_read_bytes(path)
        if self._hash_bytes(content) != record["content_hash"]:
            raise ResultPackageError("artifact_hash", record["relative_path"])
        if len(content) != record["size_bytes"]:
            raise ResultPackageError("artifact_size", record["relative_path"])
        result: Any = None
        if path.suffix.lower() == ".json":
            try:
                result = json.loads(content.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ResultPackageError("artifact_schema", record["relative_path"]) from exc
            self._validate_json_payload_schema(record, result)
        actual_rows = self._count_rows(path, content=content)
        if actual_rows is not None and actual_rows != record["row_count"]:
            raise ResultPackageError("row_count", record["relative_path"])
        snapshot = _matrix_snapshot_state.get()
        if snapshot is not None and snapshot[0] is self:
            snapshot[2][path] = (copy.deepcopy(record), (record["size_bytes"], record["content_hash"]), run_id)
        if path.suffix.lower() == ".json":
            return result
        return {"path": str(path), "metadata": record}

    def _load_committed(self, run_id: str) -> dict[str, Any]:
        return copy.deepcopy(self._verified_entry(run_id)["payload"])

    def _verified_entry(self, run_id: str) -> dict[str, Any]:
        snapshot = _matrix_snapshot_state.get()
        if snapshot is not None and snapshot[0] is self:
            entries = snapshot[1]
            if run_id not in entries:
                entries[run_id] = self._verified_entry_current(run_id)
            return entries[run_id]
        return self._verified_entry_current(run_id)

    @serialized_package
    def _verified_entry_current(self, run_id: str) -> dict[str, Any]:
        self._require_managed_root()
        path = self.commit_path(run_id)
        if not path.exists():
            raise ResultPackageError("package_not_committed", run_id)
        if path.is_symlink() or not path.is_file():
            raise ResultPackageError("package_path", run_id)
        try:
            path.resolve(strict=True).relative_to(self.package_root.resolve())
        except (OSError, ValueError) as exc:
            raise ResultPackageError("package_path", run_id) from exc
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise ResultPackageError("package_unavailable", run_id) from exc
        scope = _read_scope_state.get()
        key = (self, self.app_root, run_id)
        cached = scope.get(key) if scope is not None else None
        if cached is not None and cached["raw"] == raw and "registry_commit_hash" not in cached["payload"]:
            return cached
        try:
            payload = json.loads(raw.decode("utf-8"))
        except UnicodeError as exc:
            raise ResultPackageError("package_unavailable", run_id) from exc
        except json.JSONDecodeError as exc:
            raise ResultPackageError("package_schema", run_id) from exc
        self._validate_manifest(payload, run_id)
        if "registry_commit_hash" in payload:
            registry = self.app_root / "run_registry" / f"{run_id}.json"
            if io_is_symlink(registry) or not io_is_file(registry):
                raise ResultPackageError("package_not_committed", run_id)
            try:
                digest = "sha256:" + hashlib.sha256(io_read_bytes(registry)).hexdigest()
            except OSError as exc:
                raise ResultPackageError("package_unavailable", run_id) from exc
            if digest != payload["registry_commit_hash"]:
                raise ResultPackageError("artifact_changed", str(registry))
        entry = {"raw": raw, "payload": payload,
                 "candidates": {row["candidate_id"]: row for row in payload["candidates"]},
                 "artifacts": {row["relative_path"]: row for row in payload["artifacts"]},
                 "by_candidate_type": {}}
        for row in payload["artifacts"]:
            entry["by_candidate_type"].setdefault((row.get("candidate_id"), row.get("artifact_type")), []).append(row)
        if scope is not None:
            scope[key] = entry
        return entry

    def _validate_manifest(self, payload: Any, run_id: str) -> None:
        if not isinstance(payload, dict):
            raise ResultPackageError("package_schema", "manifest must be an object")
        if payload.get("schema_version") != PACKAGE_SCHEMA or payload.get("contract_id") != PACKAGE_CONTRACT:
            raise ResultPackageError("package_schema", "manifest schema is invalid")
        if payload.get("status") != PACKAGE_STATUS or payload.get("run_id") != run_id:
            raise ResultPackageError("run_identity", "manifest identity is stale")
        candidates = payload.get("candidates")
        artifacts = payload.get("artifacts")
        if not isinstance(candidates, list) or not isinstance(artifacts, list):
            raise ResultPackageError("package_schema", "manifest lists are invalid")
        ids: set[str] = set()
        for row in candidates:
            if not isinstance(row, dict):
                raise ResultPackageError("candidate_identity", "candidate row is invalid")
            candidate_id = str(row.get("candidate_id") or "").strip()
            self._require_id(candidate_id, "candidate_identity")
            if candidate_id in ids:
                raise ResultPackageError("duplicate_candidate", candidate_id)
            ids.add(candidate_id)
            refs = row.get("artifact_refs", [])
            if not isinstance(refs, list) or any(
                not isinstance(value, str) or not value for value in refs
            ):
                raise ResultPackageError("artifact_locator", candidate_id)
            if len(refs) != len(set(refs)):
                raise ResultPackageError("artifact_locator", candidate_id)
        paths: set[str] = set()
        for row in artifacts:
            if not isinstance(row, dict):
                raise ResultPackageError("artifact_schema", "artifact row is invalid")
            relative = row.get("relative_path")
            if not isinstance(relative, str) or not relative or Path(relative).is_absolute() or ".." in Path(relative).parts:
                raise ResultPackageError("artifact_path", "relative path is invalid")
            if relative in paths:
                raise ResultPackageError("duplicate_artifact", relative)
            paths.add(relative)
            if not isinstance(row.get("artifact_type"), str) or not row["artifact_type"]:
                raise ResultPackageError("artifact_type", relative)
            if not isinstance(row.get("schema_version"), str) or not row["schema_version"]:
                raise ResultPackageError("artifact_schema", relative)
            if not isinstance(row.get("row_count"), int) or row["row_count"] < 0:
                raise ResultPackageError("row_count", relative)
            if not isinstance(row.get("size_bytes"), int) or row["size_bytes"] < 0:
                raise ResultPackageError("artifact_size", relative)
            if not isinstance(row.get("content_hash"), str) or not row["content_hash"].startswith("sha256:"):
                raise ResultPackageError("artifact_hash", relative)
            artifact_candidate_id = row.get("candidate_id")
            if artifact_candidate_id is not None and artifact_candidate_id not in ids:
                raise ResultPackageError("candidate_identity", str(artifact_candidate_id))
        artifact_paths = {row["relative_path"] for row in artifacts}
        for row in candidates:
            for reference in row.get("artifact_refs", []):
                if reference not in artifact_paths:
                    raise ResultPackageError("artifact_locator", str(reference))

    def _resolve_record_path(self, record: Mapping[str, Any]) -> Path:
        relative = str(record.get("relative_path") or "")
        path = self.app_root / Path(relative)
        try:
            resolved = path.resolve()
            resolved.relative_to(self.app_root)
        except (OSError, ValueError) as exc:
            raise ResultPackageError("artifact_path", relative) from exc
        if io_is_symlink(path) or not io_is_file(resolved):
            raise ResultPackageError("artifact_path", relative)
        return resolved

    def _atomic_commit(self, run_id: str, payload: dict[str, Any]) -> None:
        self._require_managed_root(create=True)
        destination = self.commit_path(run_id)
        temporary = destination.with_name(f".{destination.name}.{secrets.token_hex(8)}.tmp")
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        try:
            with Path(io_path(temporary)).open("xb") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            self._require_managed_root()
            os.replace(io_path(temporary), io_path(destination))
            try:
                directory_fd = os.open(io_path(self.package_root), os.O_RDONLY)
            except OSError:
                directory_fd = None
            if directory_fd is not None:
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        except OSError as exc:
            try:
                Path(io_path(temporary)).unlink(missing_ok=True)
            except OSError:
                pass
            raise ResultPackageError("package_commit", str(destination)) from exc

    def _require_managed_root(self, *, create: bool = False) -> Path:
        """Fail closed when the package directory is redirected or replaced."""

        expected = self.app_root / "result_packages"
        if self.package_root != expected:
            raise ResultPackageError(
                "package_root_escape", "result package root identity changed"
            )
        try:
            parent = self.package_root.parent.resolve(strict=True)
            if parent != self.app_root:
                raise ResultPackageError(
                    "package_root_escape", "result package parent escaped app root"
                )
            if self._is_directory_link(self.package_root):
                raise ResultPackageError(
                    "package_root_escape", "result package root cannot be a link"
                )
            if self.package_root.exists():
                resolved = self.package_root.resolve(strict=True)
                if resolved != expected or not resolved.is_dir():
                    raise ResultPackageError(
                        "package_root_escape", "result package root escaped app root"
                    )
            elif create:
                self.package_root.mkdir(parents=False, exist_ok=False)
                if self._is_directory_link(self.package_root):
                    raise ResultPackageError(
                        "package_root_escape", "result package root cannot be a link"
                    )
                resolved = self.package_root.resolve(strict=True)
                if resolved != expected or not resolved.is_dir():
                    raise ResultPackageError(
                        "package_root_escape", "result package root escaped app root"
                    )
        except ResultPackageError:
            raise
        except OSError as exc:
            raise ResultPackageError(
                "package_root_escape", "result package root cannot be verified"
            ) from exc
        return expected

    @staticmethod
    def _is_directory_link(path: Path) -> bool:
        try:
            is_junction = getattr(path, "is_junction", None)
            return path.is_symlink() or bool(is_junction and is_junction())
        except OSError as exc:
            raise ResultPackageError(
                "package_root_escape", "result package root link state is unreadable"
            ) from exc

    @staticmethod
    def _require_id(value: str, code: str) -> None:
        if not isinstance(value, str) or not _SAFE_ID.fullmatch(value):
            raise ResultPackageError(code, "identity must be a non-empty filename-safe string")


    @staticmethod
    def count_rows(path: Path) -> int:
        """Return the canonical manifest row count without loading table data."""

        result = ResultPackageStore._count_rows(Path(path))
        if result is None:
            raise ResultPackageError("row_count", str(path))
        return result

    @staticmethod
    def _measure_file(path: Path) -> tuple[int, str]:
        """Hash one open file handle and reject mutation during verification."""

        digest = hashlib.sha256()
        try:
            with open_binary(path) as handle:
                before = os.fstat(handle.fileno())
                while chunk := handle.read(1024 * 1024):
                    digest.update(chunk)
                after = os.fstat(handle.fileno())
        except OSError as exc:
            raise ResultPackageError("artifact_unavailable", str(path)) from exc
        identity_before = (before.st_size, before.st_mtime_ns, before.st_dev, before.st_ino)
        identity_after = (after.st_size, after.st_mtime_ns, after.st_dev, after.st_ino)
        if identity_before != identity_after:
            raise ResultPackageError("artifact_changed", str(path))
        return int(after.st_size), "sha256:" + digest.hexdigest()

    @staticmethod
    def _hash_bytes(content: bytes) -> str:
        return "sha256:" + hashlib.sha256(content).hexdigest()

    @staticmethod
    def _validate_json_payload_schema(
        record: Mapping[str, Any], payload: Any
    ) -> None:
        record_identity = (
            record.get("artifact_type"),
            record.get("schema_version"),
        )
        if record_identity[0] == "cash_valuation_series_manifest.v1":
            expected_schema = _JSON_CONTENT_SCHEMA_BY_RECORD_IDENTITY.get(
                record_identity
            )
            if (
                expected_schema is None
                or not isinstance(payload, dict)
                or payload.get("schema_version") != expected_schema
            ):
                raise ResultPackageError("artifact_schema", str(record.get("relative_path") or ""))
            return
        if (
            isinstance(payload, dict)
            and payload.get("schema_version") is not None
            and payload.get("schema_version") != record.get("schema_version")
        ):
            raise ResultPackageError("artifact_schema", str(record.get("relative_path") or ""))

    @staticmethod
    def _count_rows(path: Path, *, content: bytes | None = None) -> int | None:
        if path.suffix.lower() == ".json":
            try:
                payload = json.loads(
                    (content if content is not None else io_read_bytes(path)).decode("utf-8")
                )
            except (OSError, UnicodeError, json.JSONDecodeError):
                return None
            if isinstance(payload, list):
                return len(payload)
            if isinstance(payload, dict) and isinstance(payload.get("rows"), list):
                return len(payload["rows"])
            return 1
        if path.suffix.lower() == ".parquet":
            try:
                # Installed pyarrow does not ship stubs or a py.typed marker.
                import pyarrow.parquet as parquet  # type: ignore[import-untyped]

                return int(parquet.ParquetFile(io_path(path)).metadata.num_rows)
            except (ImportError, OSError, ValueError):
                return None
        if path.suffix.lower() == ".csv":
            try:
                handle: TextIO
                if content is None:
                    handle = open(io_path(path), "r", encoding="utf-8-sig", newline="")
                else:
                    handle = io.StringIO(content.decode("utf-8-sig"), newline="")
                with handle:
                    rows = csv.reader(handle)
                    return max(sum(1 for _ in rows) - 1, 0)
            except (OSError, UnicodeError, csv.Error):
                return None
        # Non-tabular closed artifacts (HTML/images/etc.) are one manifest item.
        return 1
