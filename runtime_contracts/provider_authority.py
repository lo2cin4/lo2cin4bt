"""Neutral authority for provider and file-source connector identity."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Mapping, Optional, Tuple

from jsonschema import (  # type: ignore[import-untyped]
    Draft202012Validator,
    ValidationError,
)


_RUNTIME_ROOT = (
    Path(__file__).resolve().parents[1] / "backtester" / "contracts" / "runtime"
)
_AUTHORITY_PATH = _RUNTIME_ROOT / "provider-connector-authority-v1.json"
_SCHEMA_PATH = _RUNTIME_ROOT / "provider-connector-authority-v1.schema.json"


class MarketDataContractError(ValueError):
    """Fail-closed provider/data error with one frontend and AI-readable shape."""

    def __init__(
        self,
        error_code: str,
        message: str,
        *,
        provider: str,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.error_code = error_code
        self.provider = provider
        self.details = details or {}

    @property
    def code(self) -> str:
        """Stable short alias used by connector and UI contract checks."""

        return self.error_code

    def to_payload(self) -> Dict[str, Any]:
        return {
            "schema_version": "run_failure.v1",
            "error_code": self.error_code,
            "stage": "dataloader",
            "provider": self.provider,
            "message": str(self),
            "details": self.details,
            "action": "fix_data_or_config",
        }


def load_provider_connector_authority() -> Dict[str, Any]:
    """Load and validate the production registry; blueprints can never execute."""

    payload = json.loads(_AUTHORITY_PATH.read_text(encoding="utf-8"))
    schema = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    try:
        Draft202012Validator(schema).validate(payload)
    except ValidationError as exc:
        raise RuntimeError(
            f"provider connector runtime registry is invalid: {exc.message}"
        ) from exc
    if payload.get("registry_role") != "active_runtime":
        raise RuntimeError(
            "provider connector runtime registry must have registry_role=active_runtime; "
            "target_blueprint is not executable"
        )
    connectors = payload["connectors"]
    connector_ids = [item["connector_id"] for item in connectors.values()]
    if len(connector_ids) != len(set(connector_ids)):
        raise RuntimeError(
            "provider connector runtime registry has duplicate connector_id"
        )
    provider_ids = {"binance", "coinbase", "yfinance", "futu", "ibkr"}
    file_ids = {"csv", "parquet", "xlsx"}
    if set(connectors) != provider_ids | file_ids:
        raise RuntimeError(
            "provider connector runtime registry has an invalid canonical set"
        )
    for source_id, connector in connectors.items():
        expected_kind = "provider" if source_id in provider_ids else "file_source"
        if connector["source_kind"] != expected_kind:
            raise RuntimeError(
                f"{source_id} connector source_kind must be {expected_kind}"
            )
        expected_scopes = (
            ["execution", "reference"]
            if source_id in file_ids
            or payload["bundle_contract"] == "market_data_bundle.v3"
            else ["execution"]
        )
        if connector["supported_scopes"] != expected_scopes:
            raise RuntimeError(
                f"{source_id} connector scopes do not match the active runtime"
            )
        language = connector["language"]
        if f"_{language}_" not in connector["connector_id"]:
            raise RuntimeError(
                f"{source_id} connector_id must bind its declared language"
            )
        output_contract = connector["output_contract"]
        transport_shape = connector["transport_shape"]
        if output_contract is None and transport_shape not in {
            "python_dict_of_wide_dataframes",
            "python_reference_dataframe",
        }:
            raise RuntimeError(f"{source_id} internal transport shape is invalid")
        if (
            output_contract == "market_data_ingress_batch.v1"
            and transport_shape != "arrow_record_batch"
        ):
            raise RuntimeError(f"{source_id} ingress v1 transport must be Arrow")
    for alias, binding in payload["aliases"].items():
        canonical = binding["canonical_source_id"]
        if alias in connectors or canonical not in connectors:
            raise RuntimeError("provider connector alias canonical target is invalid")
        if binding["source_kind"] != connectors[canonical]["source_kind"]:
            raise RuntimeError("provider connector alias source_kind is invalid")
        if binding["executable"] is not False or binding["connector_id"] is not None:
            raise RuntimeError("provider connector aliases cannot execute")
    return payload


def evaluate_provider_atomic_cutover(
    target: Mapping[str, Any],
    *,
    certifications: Optional[Mapping[str, Mapping[str, Any]]] = None,
    resolved_prerequisites: Optional[set[str]] = None,
) -> Dict[str, Any]:
    """Report whether a target registry is ready for an atomic cutover.

    This function is deliberately a preflight only: it never writes the
    active registry and never changes a connector dispatch.  Every target
    connector must have matching evidence, and every explicitly blocked
    migration prerequisite must be resolved before a caller may perform an
    atomic versioned activation.
    """

    active = load_provider_connector_authority()
    schema = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(target)
    certifications = certifications or {}
    resolved_prerequisites = resolved_prerequisites or set()
    blockers: list[Dict[str, Any]] = []

    if target.get("registry_role") != "target_blueprint":
        blockers.append(
            {
                "code": "target_registry_role_invalid",
                "message": "cutover target must be registry_role=target_blueprint",
            }
        )
    if target.get("migration_policy") != "atomic_cutover":
        blockers.append(
            {
                "code": "migration_policy_invalid",
                "message": "provider activation requires migration_policy=atomic_cutover",
            }
        )
    if target.get("fallback_policy") != "forbidden":
        blockers.append(
            {
                "code": "fallback_policy_invalid",
                "message": "provider activation cannot enable fallback policy",
            }
        )

    active_connectors = active.get("connectors", {})
    target_connectors = target.get("connectors", {})
    if set(active_connectors) != set(target_connectors):
        blockers.append(
            {
                "code": "connector_set_mismatch",
                "message": "active and target registries must cover the same canonical sources",
                "active": sorted(active_connectors),
                "target": sorted(target_connectors),
            }
        )

    connector_report: Dict[str, Any] = {}
    for source_id in sorted(target_connectors):
        target_connector = target_connectors[source_id]
        active_connector = active_connectors.get(source_id, {})
        evidence = certifications.get(source_id)
        evidence_status = str((evidence or {}).get("status") or "missing")
        target_connector_id = str(target_connector.get("connector_id") or "")
        evidence_connector_id = str((evidence or {}).get("connector_id") or "")
        connector_report[source_id] = {
            "active_connector_id": active_connector.get("connector_id"),
            "target_connector_id": target_connector_id,
            "certification_status": evidence_status,
        }
        if evidence_status != "passed":
            blockers.append(
                {
                    "code": "target_connector_not_certified",
                    "source_id": source_id,
                    "connector_id": target_connector_id,
                    "message": "target connector needs passing fixture, identity and lifecycle evidence",
                }
            )
        elif evidence_connector_id != target_connector_id:
            blockers.append(
                {
                    "code": "certification_connector_mismatch",
                    "source_id": source_id,
                    "expected_connector_id": target_connector_id,
                    "actual_connector_id": evidence_connector_id,
                    "message": "certification evidence must name the exact target connector",
                }
            )

    for prerequisite in target.get("activation_prerequisites", []):
        prerequisite_id = str(prerequisite.get("prerequisite_id") or "")
        status = str(prerequisite.get("status") or "")
        if (
            status not in {"pass", "passed"}
            and prerequisite_id not in resolved_prerequisites
        ):
            blockers.append(
                {
                    "code": "activation_prerequisite_blocked",
                    "prerequisite_id": prerequisite_id,
                    "message": str(
                        prerequisite.get("required_resolution")
                        or "activation prerequisite is unresolved"
                    ),
                }
            )

    return {
        "schema_version": "provider_cutover_preflight.v1",
        "migration_policy": target.get("migration_policy"),
        "fallback_policy": target.get("fallback_policy"),
        "status": "ready" if not blockers else "blocked",
        "active_registry_role": active.get("registry_role"),
        "target_registry_role": target.get("registry_role"),
        "connectors": connector_report,
        "blockers": blockers,
        "activation": {"performed": False, "mode": "preflight_only"},
    }


def _canonical_source_id(raw: str, *, source_kind: str) -> str:
    value = str(raw or "").strip().lower()
    authority = load_provider_connector_authority()
    connector = authority["connectors"].get(value)
    if connector is not None and connector["source_kind"] == source_kind:
        return value
    alias = authority["aliases"].get(value)
    if alias is not None and alias["source_kind"] == source_kind:
        return str(alias["canonical_source_id"])
    label = "provider" if source_kind == "provider" else "file-source"
    raise ValueError(f"{value or '<missing>'} is not a {label} identity")


def canonical_provider_id(raw: str) -> str:
    return _canonical_source_id(raw, source_kind="provider")


def canonical_file_source_id(raw: str) -> str:
    value = str(raw or "").strip().lower()
    if value and not value.startswith(".") and value not in {"csv", "parquet", "xlsx"}:
        value = f".{value}"
    return _canonical_source_id(value, source_kind="file_source")


def is_file_route_selector(raw: str) -> bool:
    value = str(raw or "").strip().lower()
    return value in load_provider_connector_authority()["file_route_selectors"]


def provider_connector_authority(raw: str) -> Dict[str, Any]:
    canonical = canonical_provider_id(raw)
    return dict(load_provider_connector_authority()["connectors"][canonical])


def require_explicit_provider_window(
    spec: Mapping[str, Any],
    *,
    provider: str,
) -> Tuple[Any, Any]:
    """Return the fixed provider window or fail before connector-specific work."""

    canonical = canonical_provider_id(provider)
    connector_id = provider_connector_authority(canonical)["connector_id"]
    start = spec.get("start") or spec.get("start_date")
    end = spec.get("end") or spec.get("end_date")
    if not start:
        raise MarketDataContractError(
            "missing_request_start",
            f"{canonical} production request requires start",
            provider=canonical,
            details={"connector_id": connector_id},
        )
    if not end:
        raise MarketDataContractError(
            "missing_request_end",
            f"{canonical} production request requires end",
            provider=canonical,
            details={"connector_id": connector_id},
        )
    return start, end


def file_connector_authority(raw: str) -> Dict[str, Any]:
    canonical = canonical_file_source_id(raw)
    return dict(load_provider_connector_authority()["connectors"][canonical])
