"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

import shutil
import uuid
from pathlib import Path
from typing import Any, Dict, Mapping, Sequence

import exchange_calendars as xcals  # type: ignore[import-untyped]
import pandas as pd

from runtime_contracts.provider_authority import MarketDataContractError

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403
from .market_data_loader_support import _atomic_json_bytes, _atomic_thaw

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"


class _IngressDescriptorMixin:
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
                if root.is_symlink():
                    root.unlink(missing_ok=True)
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
        start_time = pd.Timestamp(start)
        end_time = pd.Timestamp(end_exclusive)
        start_time = (
            start_time.tz_localize("UTC")
            if start_time.tzinfo is None
            else start_time.tz_convert("UTC")
        )
        end_time = (
            end_time.tz_localize("UTC")
            if end_time.tzinfo is None
            else end_time.tz_convert("UTC")
        )
        if not start_time < end_time:
            raise MarketDataContractError(
                "ingress_session_window_invalid",
                "raw ingress session metadata requires an ordered time window",
                provider="market_data",
            )
        values: list[Dict[str, str]] = []
        if calendar_id == "CRYPTO_24_7":
            labels = pd.date_range(
                start_time.normalize(),
                (end_time - pd.Timedelta(1, unit="ns")).normalize(),
                freq="D",
                tz="UTC",
            )
            candidates = [
                {
                    "session_label": label.strftime("%Y-%m-%d"),
                    "open_timestamp": label.isoformat().replace("+00:00", "Z"),
                    "close_timestamp": (label + pd.Timedelta(days=1))
                    .isoformat()
                    .replace("+00:00", "Z"),
                }
                for label in labels
            ]
        else:
            calendar = xcals.get_calendar(calendar_id)
            sessions = calendar.sessions_in_range(
                start_time.tz_convert(None).normalize(),
                (end_time - pd.Timedelta(1, unit="ns")).tz_convert(None).normalize(),
            )
            candidates = [
                {
                    "session_label": str(session.date()),
                    "open_timestamp": calendar.session_open(session)
                    .tz_convert("UTC")
                    .isoformat()
                    .replace("+00:00", "Z"),
                    "close_timestamp": calendar.session_close(session)
                    .tz_convert("UTC")
                    .isoformat()
                    .replace("+00:00", "Z"),
                }
                for session in sessions
            ]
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
    ) -> None:
        accounting = descriptor.get("metadata_accounting")
        if isinstance(accounting, Mapping) and accounting:
            return
        reserved_rows = 0
        reserved_bytes = 0
        for window in descriptor["session_windows"]:
            encoded = _atomic_json_bytes(window)
            observer.reserve_before_materialize(
                rows=1,
                encoded_bytes=encoded,
                item_kind="session_window",
                canonical_source_id=canonical_source_id,
            )
            reserved_rows += 1
            reserved_bytes += encoded
        without_accounting = dict(descriptor)
        without_accounting.pop("metadata_accounting", None)
        encoded = _atomic_json_bytes(without_accounting)
        observer.reserve_before_materialize(
            rows=1,
            encoded_bytes=encoded,
            item_kind=item_kind,
            canonical_source_id=canonical_source_id,
        )
        descriptor["metadata_accounting"] = {
            "reserved_rows": reserved_rows + 1,
            "reserved_encoded_bytes": reserved_bytes + encoded,
            "reservation_phase": "before_python_materialization",
        }
