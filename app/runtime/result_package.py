"""Atomic, fail-closed result package publication and reading.

The committed manifest is the only locator accepted by this module.  Large
result tables stay on disk; listing reads only this small metadata file and
detail reads verify one referenced artifact on demand.
"""

from __future__ import annotations

import hashlib
import csv
import io
import json
import os
import re
import secrets
import threading
from pathlib import Path
from typing import Any, Iterable, Mapping


PACKAGE_SCHEMA = "result_package_manifest.v1"
PACKAGE_CONTRACT = "lo2cin4bt.result_package.v1"
PACKAGE_STATUS = "committed"
PACKAGE_ABSENCE_CODES = frozenset({"package_not_committed"})
_SAFE_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,255}$")
_MUTATION_LOCK = threading.RLock()


class ResultPackageError(ValueError):
    """Stable fail-closed error for package publication or reads."""

    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code

    @property
    def is_preverification_absence(self) -> bool:
        """Return true only when no committed package exists to verify."""

        return self.code in PACKAGE_ABSENCE_CODES


class ResultPackageStore:
    """Publish and read one committed package rooted at one app output root."""

    def __init__(self, app_root: Path):
        self.app_root = Path(app_root).resolve()
        self.package_root = self.app_root / "result_packages"
        self._require_managed_root()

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

    def commit_path(self, run_id: str) -> Path:
        self._require_id(run_id, "run_identity")
        return self.package_root / f"{run_id}.json"

    def publish(
        self,
        *,
        run_id: str,
        workflow: str,
        candidates: Iterable[Mapping[str, Any]],
        artifacts: Iterable[Mapping[str, Any]],
    ) -> dict[str, Any]:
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
            if not path.exists():
                raise ResultPackageError("artifact_missing", str(path))
            try:
                resolved = path.resolve(strict=True)
                resolved.relative_to(self.app_root)
            except (OSError, ValueError) as exc:
                raise ResultPackageError(
                    "artifact_path_escape", "artifact is outside the app output root"
                ) from exc
            if not resolved.is_file():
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
            record = {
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
            candidate_id = record.get("candidate_id")
            if candidate_id:
                by_candidate[candidate_id]["artifact_refs"].append(record["relative_path"])

        payload: dict[str, Any] = {
            "schema_version": PACKAGE_SCHEMA,
            "contract_id": PACKAGE_CONTRACT,
            "status": PACKAGE_STATUS,
            "run_id": run_id,
            "workflow": workflow_text,
            "candidates": candidate_rows,
            "artifacts": artifact_rows,
        }
        self._atomic_commit(run_id, payload)
        return payload

    def append_artifacts(
        self,
        *,
        run_id: str,
        artifacts: Iterable[Mapping[str, Any]],
        replace_artifact_types: Iterable[str] = (),
        replace_candidate_artifacts: Iterable[tuple[str, str]] = (),
    ) -> dict[str, Any]:
        with _MUTATION_LOCK:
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

        candidate_rows = [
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
        if not path.exists():
            raise ResultPackageError("artifact_missing", str(path))
        try:
            resolved = path.resolve(strict=True)
            resolved.relative_to(self.app_root)
        except (OSError, ValueError) as exc:
            raise ResultPackageError(
                "artifact_path_escape", "artifact is outside the app output root"
            ) from exc
        if not resolved.is_file():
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

        payload = self._load_committed(run_id)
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

    def load_committed(self, run_id: str) -> dict[str, Any]:
        """Read the committed manifest for registry/API projection only."""

        return self._load_committed(run_id)

    def require_candidate(self, run_id: str, candidate_id: str) -> dict[str, Any]:
        payload = self._load_committed(run_id)
        self._require_id(candidate_id, "candidate_identity")
        for row in payload["candidates"]:
            if row["candidate_id"] == candidate_id:
                return row
        raise ResultPackageError("candidate_not_published", candidate_id)

    def require_artifact_path(self, run_id: str, path: Path) -> dict[str, Any]:
        payload = self._load_committed(run_id)
        try:
            relative = self._filesystem_path(path).resolve().relative_to(self.app_root).as_posix()
        except (OSError, ValueError) as exc:
            raise ResultPackageError("artifact_path", str(path)) from exc
        for row in payload["artifacts"]:
            if row["relative_path"] == relative:
                return row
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
                payload = json.loads(resolved.read_text(encoding="utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError) as exc:
                raise ResultPackageError("artifact_schema", record["relative_path"]) from exc
            if (
                isinstance(payload, dict)
                and payload.get("schema_version") is not None
                and payload.get("schema_version") != record["schema_version"]
            ):
                raise ResultPackageError("artifact_schema", record["relative_path"])
        return record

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
        payload = self._load_committed(run_id)
        matches = [
            row
            for row in payload["artifacts"]
            if row.get("candidate_id") == candidate_id
            and row.get("artifact_type") in allowed
            and row.get("relative_path") in refs
        ]
        if len(matches) != 1:
            raise ResultPackageError(
                "artifact_locator", "candidate artifact is not uniquely published"
            )
        return matches[0], self._resolve_record_path(matches[0])

    def read_artifact(self, run_id: str, candidate_id: str, artifact_type: str) -> Any:
        payload = self._load_committed(run_id)
        self._require_id(candidate_id, "candidate_identity")
        matches = [
            row
            for row in payload["artifacts"]
            if row.get("candidate_id") == candidate_id
            and row.get("artifact_type") == artifact_type
        ]
        if len(matches) != 1:
            raise ResultPackageError("artifact_locator", "candidate artifact is not unique")
        record = matches[0]
        path = self._resolve_record_path(record)
        content = path.read_bytes()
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
            if (
                isinstance(result, dict)
                and result.get("schema_version") is not None
                and result.get("schema_version") != record["schema_version"]
            ):
                raise ResultPackageError("artifact_schema", record["relative_path"])
        actual_rows = self._count_rows(path, content=content)
        if actual_rows is not None and actual_rows != record["row_count"]:
            raise ResultPackageError("row_count", record["relative_path"])
        if path.suffix.lower() == ".json":
            return result
        return {"path": str(path), "metadata": record}

    def _load_committed(self, run_id: str) -> dict[str, Any]:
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
            raw = path.read_text(encoding="utf-8")
        except (OSError, UnicodeError) as exc:
            raise ResultPackageError("package_unavailable", run_id) from exc
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise ResultPackageError("package_schema", run_id) from exc
        self._validate_manifest(payload, run_id)
        return payload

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
            candidate_id = row.get("candidate_id")
            if candidate_id is not None and candidate_id not in ids:
                raise ResultPackageError("candidate_identity", str(candidate_id))
        artifact_paths = {row["relative_path"] for row in artifacts}
        for row in candidates:
            for reference in row.get("artifact_refs", []):
                if reference not in artifact_paths:
                    raise ResultPackageError("artifact_locator", str(reference))

    def _resolve_record_path(self, record: Mapping[str, Any]) -> Path:
        relative = str(record.get("relative_path") or "")
        path = self.app_root / Path(relative)
        try:
            resolved = path.resolve(strict=True)
            resolved.relative_to(self.app_root)
        except (OSError, ValueError) as exc:
            raise ResultPackageError("artifact_path", relative) from exc
        if path.is_symlink() or not resolved.is_file():
            raise ResultPackageError("artifact_path", relative)
        return resolved

    def _atomic_commit(self, run_id: str, payload: dict[str, Any]) -> None:
        self._require_managed_root(create=True)
        destination = self.commit_path(run_id)
        temporary = destination.with_name(f".{destination.name}.{secrets.token_hex(8)}.tmp")
        encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        try:
            with temporary.open("xb") as handle:
                handle.write(encoded)
                handle.flush()
                os.fsync(handle.fileno())
            self._require_managed_root()
            os.replace(temporary, destination)
            try:
                directory_fd = os.open(str(self.package_root), os.O_RDONLY)
            except OSError:
                directory_fd = None
            if directory_fd is not None:
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        except OSError as exc:
            try:
                temporary.unlink(missing_ok=True)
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
    def _hash(path: Path) -> str:
        return ResultPackageStore._measure_file(path)[1]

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
            with Path(path).open("rb") as handle:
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
    def _count_rows(path: Path, *, content: bytes | None = None) -> int | None:
        if path.suffix.lower() == ".json":
            try:
                payload = json.loads((content if content is not None else path.read_bytes()).decode("utf-8"))
            except (OSError, UnicodeError, json.JSONDecodeError):
                return None
            if isinstance(payload, list):
                return len(payload)
            if isinstance(payload, dict) and isinstance(payload.get("rows"), list):
                return len(payload["rows"])
            return 1
        if path.suffix.lower() == ".parquet":
            try:
                import pyarrow.parquet as parquet

                return int(parquet.ParquetFile(path).metadata.num_rows)
            except (ImportError, OSError, ValueError):
                return None
        if path.suffix.lower() == ".csv":
            try:
                if content is None:
                    handle = path.open("r", encoding="utf-8-sig", newline="")
                else:
                    handle = io.StringIO(content.decode("utf-8-sig"), newline="")
                with handle:
                    rows = csv.reader(handle)
                    return max(sum(1 for _ in rows) - 1, 0)
            except (OSError, UnicodeError, csv.Error):
                return None
        # Non-tabular closed artifacts (HTML/images/etc.) are one manifest item.
        return 1
