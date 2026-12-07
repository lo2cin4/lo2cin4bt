"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

import shutil
import uuid
import warnings
from pathlib import Path
from typing import Any, Dict, Mapping, Sequence

from runtime_contracts.provider_authority import MarketDataContractError
from runtime_contracts.request_coverage import validate_request_coverage_contract
from runtime_contracts.calendar_windows import (
    CalendarWindowError,
    calendar_registration,
    resolve_calendar_window,
    validate_independent_source_calendar_id,
    session_window_records,
    validate_session_window_records,
)

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403
from .market_data_loader_support import _atomic_json_bytes, _atomic_thaw

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"


class _IngressDescriptorMixin:
    @staticmethod
    def _validated_xm2c_stream_coverage(value: Any) -> Dict[str, Any] | None:
        """Validate and preserve one stream's B1 request/coverage object."""
        if value is None:
            return None
        if not isinstance(value, Mapping):
            raise MarketDataContractError(
                "xm2c_request_coverage_invalid",
                "xm2c-1 request_coverage stream must be an object",
                provider="market_data",
            )
        stream = dict(value)
        try:
            validate_request_coverage_contract(
                {
                    "contract_version": "xm2c-1",
                    "execution": stream,
                    "references": {},
                }
            )
        except ValueError as exc:
            raise MarketDataContractError(
                "xm2c_request_coverage_invalid",
                str(exc),
                provider="market_data",
            ) from exc
        return stream

    def _issue_v3_ingress_capability(
        self,
        *,
        stream_role: str,
        canonical_source_id: str,
        owned_roots: list[Path],
    ) -> tuple[Dict[str, Any], Path]:
        root = (
            self.repo_root
            / "outputs"
            / "runtime"
            / "v3_atomic_ingress"
            / f"{stream_role}-{uuid.uuid4().hex}"
        )
        root = root.resolve()
        capability = {
            "schema_version": "loader_connector_ownership_capability.v1",
            "ownership_token": f"loader-cap-{uuid.uuid4().hex}",
            "allocator_root": str(root),
            "stream_role": stream_role,
            "canonical_source_id": canonical_source_id,
            "cleanup_authority": "exact_allocator_issued_root_only",
        }
        owned_roots.append(root)
        return capability, root

    @staticmethod
    def _cleanup_v3_ingress_roots(owned_roots: Sequence[Path]) -> None:
        for root in reversed(tuple(owned_roots)):
            try:
                company = Path("C:/Company").resolve()
                # Act on the issued directory entry, never on an alias target.
                if root.parent.resolve() != root.parent:
                    warnings.warn("Ingress ancestor changed; preserved at " + str(root))
                    continue
                if root.is_relative_to(company):
                    from datetime import datetime
                    import json
                    relative = root.relative_to(company)
                    if not relative.parts or relative.parts[0] == ".trash":
                        raise ValueError("invalid Company cleanup target")
                    recovery_root = company / ".trash" / (datetime.now().strftime("%Y%m%d-%H%M%S%f") + "-" + uuid.uuid4().hex)
                    recovery = recovery_root / relative
                    recovery.parent.mkdir(parents=True, exist_ok=False)
                    try:
                        root.rename(recovery)
                    except PermissionError:
                        warnings.warn("Owned ingress remains locked; preserved at " + str(root))
                        continue
                    (recovery_root / "recovery.json").write_text(json.dumps({"original": str(root), "recovery": str(recovery)}, indent=2), encoding="utf-8")
                    continue
                if root.is_symlink():
                    root.unlink(missing_ok=True)
                elif root.is_junction():
                    # rmdir removes the NTFS junction entry without traversing it.
                    root.rmdir()
                elif root.is_dir():
                    shutil.rmtree(root)
                elif root.exists():
                    root.unlink(missing_ok=True)
            except FileNotFoundError:
                continue

    @staticmethod
    def _validate_issued_artifact_capability(
        descriptor: Mapping[str, Any],
        *,
        issued: Mapping[str, Any],
        issued_root: Path,
    ) -> None:
        capability = descriptor.get("capability")
        if not isinstance(capability, Mapping):
            raise MarketDataContractError(
                "ingress_artifact_ownership_capability_invalid",
                "connector result is missing its allocator-issued capability",
                provider="market_data",
            )
        raw_root = str(descriptor.get("artifact_root") or "")
        try:
            descriptor_root = Path(raw_root)
            resolved_root = descriptor_root.resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise MarketDataContractError(
                "ingress_artifact_ownership_capability_invalid",
                "connector result artifact root is not an allocated directory",
                provider="market_data",
            ) from exc
        issued_text = str(issued_root)
        token = str(issued.get("ownership_token") or "")
        if (
            descriptor_root.is_symlink()
            or descriptor_root.is_junction()
            or raw_root != issued_text
            or str(resolved_root) != issued_text
            or str(capability.get("allocator_root") or "") != issued_text
            or str(capability.get("ownership_token") or "") != token
            or str(capability.get("cleanup_authority") or "")
            != "exact_allocator_issued_root_only"
        ):
            raise MarketDataContractError(
                "ingress_artifact_ownership_capability_invalid",
                "connector result does not match its allocator-issued root and token",
                provider="market_data",
            )

    @staticmethod
    def _result_descriptor(
        result: Mapping[str, Any],
        *,
        issued: Mapping[str, Any],
        issued_root: Path,
        feature_spec: Mapping[str, Any] | None = None,
        request_coverage: Mapping[str, Any] | None = None,
    ) -> Dict[str, Any]:
        artifact = result.get("artifact")
        if not isinstance(artifact, Mapping):
            published = str(result.get("ingress_path") or "")
            artifact = {
                "artifact_root": str(issued_root),
                "relative_path": Path(published).name,
                "published_path": published,
                "content_hash": str(result.get("ingress_artifact_hash") or ""),
                "capability": {
                    **dict(issued),
                    "schema_version": "loader_artifact_capability.v1",
                    "artifact_relative_path": Path(published).name,
                    "expected_hash": str(result.get("ingress_artifact_hash") or ""),
                },
            }
        relative = str(
            artifact.get("relative_path")
            or Path(str(artifact.get("published_path") or "")).name
        )
        raw_source_identity = result.get("source_identity")
        source_identity = (
            dict(raw_source_identity)
            if isinstance(raw_source_identity, Mapping)
            else {}
        )
        if isinstance(raw_source_identity, str) and raw_source_identity.strip():
            source_identity = {
                "schema_version": "connector_source_identity.v1",
                "stream_role": "reference" if feature_spec else "execution",
                "source_kind": "provider_bars",
                "canonical_source_id": raw_source_identity,
                "provider_id": str(result.get("provider_id") or ""),
                "connector_id": str(result.get("connector_id") or ""),
            }
        descriptor: Dict[str, Any] = {
            "artifact_root": str(artifact.get("artifact_root") or issued_root),
            "artifact_relative_path": relative,
            "content_hash": str(
                artifact.get("content_hash")
                or result.get("ingress_artifact_hash")
                or ""
            ),
            "capability": dict(artifact.get("capability") or {}),
            "metadata_accounting": dict(
                artifact.get("metadata_accounting")
                or result.get("metadata_accounting")
                or {}
            ),
            "connector_id": str(result.get("connector_id") or ""),
            "source_identity": source_identity,
            "session_windows": list(result.get("session_windows") or []),
            "calendar_rules_version": str(
                result.get("calendar_rules_version") or "runtime-v1"
            ),
        }
        if result.get("provider_id") == "binance" and "market_type" in result:
            source_identity["market_type"] = result["market_type"]
        if "archived_contract_spec_sha256" in result:
            source_identity["archived_contract_spec_sha256"] = result["archived_contract_spec_sha256"]
        if "account_inputs" in result:
            source_identity["account_inputs"] = dict(result["account_inputs"])
        stream_coverage = result.get("request_coverage")
        if stream_coverage is None:
            stream_coverage = request_coverage
        validated_coverage = _IngressDescriptorMixin._validated_xm2c_stream_coverage(
            stream_coverage
        )
        if validated_coverage is not None:
            descriptor["request_coverage"] = validated_coverage
        if feature_spec is None:
            descriptor["provider_id"] = str(result.get("provider_id") or "")
        else:
            descriptor["feature_spec"] = _atomic_thaw(feature_spec)
        if not descriptor["source_identity"]:
            source = dict(feature_spec.get("source") or {}) if feature_spec else {}
            descriptor["source_identity"] = {
                "schema_version": "connector_source_identity.v1",
                "stream_role": "reference" if feature_spec else "execution",
                "source_kind": str(source.get("kind") or "provider_bars"),
                "canonical_source_id": str(issued.get("canonical_source_id") or ""),
                "provider_id": str(
                    result.get("provider_id")
                    or source.get("provider_id")
                    or result.get("connector_id", "").split("_")[0]
                ),
                "connector_id": str(result.get("connector_id") or ""),
            }
        _IngressDescriptorMixin._validate_issued_artifact_capability(
            descriptor, issued=issued, issued_root=issued_root
        )
        return descriptor

    @staticmethod
    def _materialize_v3_session_metadata(
        *,
        calendar_id: str,
        start: str,
        end_exclusive: str,
        observer: IngressHandoffMetadataBudget,
        canonical_source_id: str,
    ) -> list[Dict[str, str]]:
        try:
            resolution = resolve_calendar_window(calendar_id, start, end_exclusive)
        except CalendarWindowError as exc:
            raise MarketDataContractError(
                f"ingress_{exc.code}",
                str(exc),
                provider="market_data",
            ) from exc
        candidates = session_window_records(resolution)
        values: list[Dict[str, str]] = []
        for candidate in candidates:
            observer.reserve_before_materialize(
                rows=1,
                encoded_bytes=_atomic_json_bytes(candidate),
                item_kind="session_window",
                canonical_source_id=canonical_source_id,
            )
            values.append(candidate)
        return values

    @staticmethod
    def _validate_v3_session_metadata(
        descriptor: Dict[str, Any],
        *,
        calendar_id: str,
        start: str,
        end_exclusive: str,
        row_labels: set[str] | None = None,
    ) -> None:
        try:
            validate_session_window_records(
                calendar_id,
                start,
                end_exclusive,
                descriptor.get("session_windows"),
                row_labels=row_labels,
            )
        except CalendarWindowError as exc:
            raise MarketDataContractError(
                f"ingress_{exc.code}",
                str(exc),
                provider="market_data",
            ) from exc

    def _bind_v3_reference_calendar(
        self,
        descriptor: Dict[str, Any],
        feature: Mapping[str, Any],
        window: Mapping[str, Any],
    ) -> None:
        calendar_id = str(feature.get("calendar_id") or "")
        if (feature.get("alignment") or {}).get("session_relation") != "previous_source_session":
            return
        validate_independent_source_calendar_id(calendar_id)
        self._validate_v3_session_metadata(
            descriptor, calendar_id=calendar_id,
            start=str(window["start"]), end_exclusive=str(window["end_exclusive"]),
        )
        entry = calendar_registration(calendar_id)
        if feature.get("timezone") != entry.timezone:
            raise ValueError(f"reference calendar {calendar_id} timezone differs from registry")
        if descriptor["calendar_rules_version"] not in {"runtime-v1", entry.version}:
            raise ValueError(f"reference calendar {calendar_id} rules version differs from registry")
        descriptor["calendar_rules_version"] = entry.version

    @staticmethod
    def _result_time_window(result: Mapping[str, Any]) -> tuple[str, str] | None:
        batches = result.get("batches")
        if not isinstance(batches, list) or not batches:
            return None
        ranges = [
            dict(item.get("time_range") or {})
            for item in batches
            if isinstance(item, Mapping)
        ]
        if not ranges:
            return None
        start = str(ranges[0].get("start") or "")
        end = str(ranges[-1].get("end_exclusive") or "")
        return (start, end) if start and end else None

    @staticmethod
    def _reserve_v3_descriptor_metadata(
        descriptor: Dict[str, Any],
        *,
        observer: IngressHandoffMetadataBudget,
        item_kind: str,
        canonical_source_id: str,
        reserved_rows: int | None = None,
    ) -> None:
        accounting = descriptor.get("metadata_accounting")
        if (
            isinstance(accounting, Mapping)
            and accounting
            and (
                reserved_rows is None
                or accounting.get("reserved_rows") == reserved_rows
            )
        ):
            return
        session_rows = 0
        reserved_bytes = 0
        for window in descriptor["session_windows"]:
            encoded = _atomic_json_bytes(window)
            observer.reserve_before_materialize(
                rows=1,
                encoded_bytes=encoded,
                item_kind="session_window",
                canonical_source_id=canonical_source_id,
            )
            session_rows += 1
            reserved_bytes += encoded
        without_accounting = dict(descriptor)
        without_accounting.pop("metadata_accounting", None)
        encoded = _atomic_json_bytes(without_accounting)
        row_reservation = (
            reserved_rows if reserved_rows is not None else session_rows + 1
        )
        observer.reserve_before_materialize(
            rows=row_reservation,
            encoded_bytes=encoded,
            item_kind=item_kind,
            canonical_source_id=canonical_source_id,
        )
        descriptor["metadata_accounting"] = {
            "reserved_rows": row_reservation,
            "reserved_encoded_bytes": reserved_bytes + encoded,
            "reservation_phase": "before_python_materialization",
        }
