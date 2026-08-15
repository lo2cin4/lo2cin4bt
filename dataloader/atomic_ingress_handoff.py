"""Closed, descriptor-only handoff from market-data connectors to Rust sealing."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Mapping, Sequence

from jsonschema import Draft202012Validator  # type: ignore[import-untyped]
from referencing import Registry, Resource  # type: ignore[import-untyped]

from dataloader.market_data_bundle import (
    ExecutionIngressArtifact,
    ReferenceIngressArtifact,
    SessionWindow,
)
from runtime_contracts.provider_authority import MarketDataContractError


def _validate_v3_atomic_ingress_payload(payload: Mapping[str, Any]) -> None:
    """Validate the closed handoff before deriving a Rust draft manifest."""

    contracts = (
        Path(__file__).resolve().parents[1] / "backtester" / "contracts" / "runtime"
    )
    handoff = json.loads(
        (
            contracts / "market-data-loader-v3-reference-handoff-v1.schema.json"
        ).read_text(encoding="utf-8")
    )
    external_feature = json.loads(
        (contracts / "external-feature-time-v1.schema.json").read_text(encoding="utf-8")
    )
    payload_schema = {
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "$ref": "#/$defs/atomicSealPayload",
        "$defs": handoff["$defs"],
    }
    registry = Registry().with_resource(
        str(external_feature["$id"]), Resource.from_contents(external_feature)
    )
    Draft202012Validator(payload_schema, registry=registry).validate(dict(payload))


def _atomic_json_bytes(value: Any) -> int:
    return len(
        json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
    )


def _atomic_thaw(value: Any) -> Any:
    """Convert frozen descriptor mappings/tuples into detached JSON values."""

    if isinstance(value, Mapping):
        return {str(key): _atomic_thaw(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_atomic_thaw(item) for item in value]
    return value


def _atomic_session_manifest(window: SessionWindow) -> Dict[str, str]:
    return window.to_manifest()


class IngressHandoffMetadataBudget:
    """Checked running metadata budget shared by all raw ingress producers."""

    def __init__(self, *, max_rows: int, max_encoded_bytes: int) -> None:
        self.max_rows = max_rows
        self.max_encoded_bytes = max_encoded_bytes
        self.reserved_rows = 0
        self.reserved_encoded_bytes = 0

    def reserve_before_materialize(
        self,
        *,
        rows: int,
        encoded_bytes: int,
        item_kind: str,
        canonical_source_id: str,
    ) -> None:
        if rows <= 0 or encoded_bytes <= 0:
            raise MarketDataContractError(
                "ingress_handoff_metadata_limit_exceeded",
                "raw ingress metadata reservation must be positive",
                provider="market_data",
                details={
                    "item_kind": item_kind,
                    "canonical_source_id": canonical_source_id,
                },
            )
        next_rows = self.reserved_rows + rows
        next_bytes = self.reserved_encoded_bytes + encoded_bytes
        if next_rows > self.max_rows or next_bytes > self.max_encoded_bytes:
            raise MarketDataContractError(
                "ingress_handoff_metadata_limit_exceeded",
                "raw ingress descriptor metadata exceeds the configured aggregate limit",
                provider="market_data",
                details={
                    "item_kind": item_kind,
                    "canonical_source_id": canonical_source_id,
                    "reserved_rows": next_rows,
                    "reserved_encoded_bytes": next_bytes,
                    "max_rows": self.max_rows,
                    "max_encoded_bytes": self.max_encoded_bytes,
                },
            )
        self.reserved_rows = next_rows
        self.reserved_encoded_bytes = next_bytes


@dataclass(frozen=True)
class _AtomicIngressHandoff:
    execution_artifact: ExecutionIngressArtifact
    reference_artifacts: tuple[ReferenceIngressArtifact, ...]
    request: Dict[str, Any]
    owned_roots: tuple[Path, ...]


def _atomic_artifact_descriptor(artifact: Any, *, role: str) -> Dict[str, Any]:
    """Serialize one validated artifact without reading its table bytes."""

    root = Path(artifact.artifact_root).resolve()
    relative = Path(artifact.artifact_relative_path)
    descriptor: Dict[str, Any] = {
        "artifact_root": str(root),
        "artifact_relative_path": relative.as_posix(),
        "content_hash": str(artifact.content_hash),
        "capability": dict(artifact.capability),
        "metadata_accounting": dict(artifact.metadata_accounting or {}),
        "source_identity": dict(artifact.source_identity),
        "session_windows": [
            _atomic_session_manifest(window) for window in artifact.session_windows
        ],
        "calendar_rules_version": str(artifact.calendar_rules_version),
    }
    if role == "execution":
        descriptor["provider_id"] = str(artifact.provider_id)
        descriptor["connector_id"] = str(artifact.connector_id)
    elif role == "reference":
        descriptor["connector_id"] = str(artifact.connector_id)
        descriptor["feature_spec"] = json.loads(
            json.dumps(dict(artifact.feature_spec), ensure_ascii=False)
        )
    else:
        raise ValueError(f"unknown atomic ingress role: {role}")
    if not descriptor["metadata_accounting"]:
        without_accounting = dict(descriptor)
        without_accounting.pop("metadata_accounting", None)
        descriptor["metadata_accounting"] = {
            "reserved_rows": 1 + len(descriptor["session_windows"]),
            "reserved_encoded_bytes": _atomic_json_bytes(without_accounting)
            + sum(_atomic_json_bytes(item) for item in descriptor["session_windows"]),
            "reservation_phase": "before_python_materialization",
        }
    return descriptor


def build_v3_atomic_ingress_seal_request(
    execution_artifact: Any,
    reference_artifacts: Sequence[Any] = (),
    *,
    max_rows: int = 32_768,
    max_encoded_bytes: int = 64 * 1024 * 1024,
) -> Dict[str, Any]:
    """Build the closed descriptor-only request for the Rust seal route."""

    if isinstance(execution_artifact, Mapping) and {
        "schema_version",
        "execution_artifact",
        "reference_artifacts",
        "aggregate_metadata",
    }.issubset(execution_artifact):
        if reference_artifacts:
            raise TypeError(
                "reference_artifacts must not be supplied with an atomic request"
            )
        return _atomic_thaw(execution_artifact)

    execution = _atomic_artifact_descriptor(execution_artifact, role="execution")
    references = [
        _atomic_artifact_descriptor(artifact, role="reference")
        for artifact in reference_artifacts
    ]
    descriptors = [execution, *references]
    reserved_rows = sum(
        int(item["metadata_accounting"]["reserved_rows"]) for item in descriptors
    )
    reserved_bytes = sum(
        int(item["metadata_accounting"]["reserved_encoded_bytes"])
        for item in descriptors
    )
    if reserved_rows > max_rows or reserved_bytes > max_encoded_bytes:
        raise MarketDataContractError(
            "ingress_handoff_metadata_limit_exceeded",
            "raw ingress descriptor metadata exceeds the configured aggregate limit",
            provider="market_data",
            details={
                "reserved_rows": reserved_rows,
                "reserved_encoded_bytes": reserved_bytes,
                "max_rows": max_rows,
                "max_encoded_bytes": max_encoded_bytes,
            },
        )
    return {
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": execution,
        "reference_artifacts": references,
        "aggregate_metadata": {
            "reserved_rows": reserved_rows,
            "reserved_encoded_bytes": reserved_bytes,
            "max_rows": max_rows,
            "max_encoded_bytes": max_encoded_bytes,
            "reservation_mode": "streaming_before_materialize",
        },
    }


def materialize_v3_atomic_ingress_seal_request(
    request: Mapping[str, Any],
) -> Dict[str, Any]:
    """Return a detached request after the descriptor-only boundary check."""

    payload = json.loads(json.dumps(_atomic_thaw(request), ensure_ascii=False))
    if (
        payload.get("schema_version")
        != "market_data_loader_v3_atomic_ingress_seal_request.v1"
    ):
        raise ValueError("unsupported v3 atomic ingress seal request schema")
    execution = payload.get("execution_artifact")
    references = payload.get("reference_artifacts")
    aggregate = payload.get("aggregate_metadata")
    if (
        not isinstance(execution, dict)
        or not isinstance(references, list)
        or not isinstance(aggregate, dict)
    ):
        raise ValueError("v3 atomic ingress seal request descriptors are incomplete")
    descriptors = [execution, *references]
    tokens: list[str] = []
    reserved_rows = 0
    reserved_bytes = 0
    for item in descriptors:
        if not isinstance(item, dict):
            raise ValueError("v3 atomic ingress artifact descriptor must be an object")
        capability = item.get("capability")
        accounting = item.get("metadata_accounting")
        if not isinstance(capability, dict) or not isinstance(accounting, dict):
            raise MarketDataContractError(
                "ingress_artifact_descriptor_invalid",
                "v3 atomic ingress descriptors require capability and reservation metadata",
                provider="market_data",
            )
        token = str(capability.get("ownership_token") or "")
        tokens.append(token)
        try:
            reserved_rows += int(accounting["reserved_rows"])
            reserved_bytes += int(accounting["reserved_encoded_bytes"])
        except (KeyError, TypeError, ValueError) as exc:
            raise MarketDataContractError(
                "ingress_handoff_metadata_invalid",
                "v3 atomic ingress reservation metadata is not numeric",
                provider="market_data",
            ) from exc
        raw_root = str(item.get("artifact_root") or "").strip()
        raw_relative = str(item.get("artifact_relative_path") or "").strip()
        if not raw_root or not raw_relative:
            raise MarketDataContractError(
                "ingress_artifact_path_invalid",
                "v3 atomic ingress artifact root and relative path are required",
                provider="market_data",
            )
        root = Path(raw_root).resolve()
        relative = Path(raw_relative)
        if relative.is_absolute() or any(part == ".." for part in relative.parts):
            raise MarketDataContractError(
                "ingress_artifact_path_invalid",
                "v3 atomic ingress artifact path escapes its owned root",
                provider="market_data",
            )
        capability_root = Path(str(capability.get("allocator_root") or "")).resolve()
        if (
            capability_root != root
            or str(capability.get("artifact_relative_path")) != relative.as_posix()
        ):
            raise MarketDataContractError(
                "ingress_artifact_capability_mismatch",
                "v3 atomic ingress capability does not bind the artifact path",
                provider="market_data",
            )
        if str(capability.get("expected_hash") or "") != str(
            item.get("content_hash") or ""
        ):
            raise MarketDataContractError(
                "ingress_artifact_capability_mismatch",
                "v3 atomic ingress capability does not bind the artifact hash",
                provider="market_data",
            )
    if any(not token or token == "None" for token in tokens) or len(tokens) != len(
        set(tokens)
    ):
        raise MarketDataContractError(
            "ingress_artifact_ownership_capability_invalid",
            "v3 atomic ingress descriptors require unique allocator capabilities",
            provider="market_data",
        )
    try:
        declared_rows = int(aggregate["reserved_rows"])
        declared_bytes = int(aggregate["reserved_encoded_bytes"])
        max_rows = int(aggregate["max_rows"])
        max_bytes = int(aggregate["max_encoded_bytes"])
    except (KeyError, TypeError, ValueError) as exc:
        raise MarketDataContractError(
            "ingress_handoff_metadata_invalid",
            "v3 atomic ingress aggregate reservation is not numeric",
            provider="market_data",
        ) from exc
    if (
        declared_rows != reserved_rows
        or declared_bytes != reserved_bytes
        or reserved_rows > max_rows
        or reserved_bytes > max_bytes
    ):
        raise MarketDataContractError(
            "ingress_handoff_metadata_limit_exceeded",
            "v3 atomic ingress aggregate reservation does not match its descriptors",
            provider="market_data",
        )
    return payload


def build_v3_atomic_ingress_seal_request_after_all_reservations(
    execution_artifact: Any,
    reference_artifacts: Sequence[Any] = (),
    *,
    max_rows: int = 32_768,
    max_encoded_bytes: int = 64 * 1024 * 1024,
) -> Dict[str, Any]:
    """Named boundary used after every connector reservation is issued."""

    return build_v3_atomic_ingress_seal_request(
        execution_artifact,
        reference_artifacts,
        max_rows=max_rows,
        max_encoded_bytes=max_encoded_bytes,
    )


def materialize_v3_atomic_ingress_seal_request_after_budget_snapshot(
    request: Mapping[str, Any],
) -> Dict[str, Any]:
    """Named boundary that freezes the aggregate budget snapshot."""

    return materialize_v3_atomic_ingress_seal_request(request)
