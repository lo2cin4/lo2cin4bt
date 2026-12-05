"""Cheap fail-closed admission gate for declared execution capabilities.

Rust ``runtime_route.rs`` remains the sole runtime route classifier and result
engine.  This module only checks declarations and artifact contracts before
expensive or externally visible work begins.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from pathlib import Path
from typing import Any, Mapping

from backtester.ops.registry import build_registry
from backtester.ops.support_checker import SUPPORTED_TIMELINE_ACTIONS


REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_AUTHORITY_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "execution-capability-authority-v1.json"
)


class ExecutionCapabilityPreflightError(ValueError):
    """Stable fail-closed rejection raised before data or engine work."""

    def __init__(self, code: str, message: str, *, details: Mapping[str, Any]):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.details = dict(details)

    def to_payload(self) -> dict[str, Any]:
        return {
            "schema_version": "run_failure.v1",
            "error_code": self.code,
            "stage": "execution_capability_preflight",
            "message": self.message,
            "details": dict(self.details),
            "action": "complete_execution_capability_contract",
        }


@dataclass(frozen=True)
class ExecutionCapabilityPreflightResult:
    schema_version: str
    profile_id: str
    workflow_id: str
    candidate_count: int
    result_materialization: str
    output_capability_id: str
    route_authority: dict[str, Any]
    detail_index_contract: dict[str, Any]
    building_block_usages: tuple[dict[str, str], ...]
    account_model: str = "legacy"
    native_plan: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "schema_version": self.schema_version,
            "account_model": self.account_model,
            "profile_id": self.profile_id,
            "workflow_id": self.workflow_id,
            "candidate_count": self.candidate_count,
            "result_materialization": self.result_materialization,
            "output_capability_id": self.output_capability_id,
            "route_authority": dict(self.route_authority),
            "detail_index_contract": dict(self.detail_index_contract),
            "building_block_usages": [
                dict(item) for item in self.building_block_usages
            ],
        }


def _native(command: str, payload: dict[str, Any]) -> dict[str, Any]:
    from runtime_transport.engine_service_client import EngineServiceError
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    try:
        result = _ENGINE_SERVICE_CLIENT.request(command, payload)
    except EngineServiceError as exc:
        diagnostics = exc.context.get("diagnostics") or []
        details = dict(diagnostics[0]) if diagnostics else {}
        details["diagnostics"] = diagnostics
        field = details.get("field_path")
        if exc.code == "execution_capability_undeclared_building_block_usage":
            details["op"] = exc.message
        message = f"{field}: {exc.message}" if field else exc.message
        raise ExecutionCapabilityPreflightError(exc.code, message, details=details) from exc
    if not isinstance(result, dict) or not result.get("plan_hash"):
        raise ExecutionCapabilityPreflightError("invalid_preflight_response",
            "Rust preflight returned no plan identity", details={"command": command})
    return result


def prepare_native(request: Mapping[str, Any], **options: Any) -> dict[str, Any]:
    count = options.get("candidate_count")
    if count is not None and not isinstance(count, (str, int, float, bool, list, dict)):
        raise ExecutionCapabilityPreflightError("execution_capability_invalid_candidate_count",
            "candidate_count must be a JSON integer", details={"field_path": "candidate_count"})
    return _native("prepare", {"request": dict(request), "rules_version": "engine_preflight.v1",
                               "options": options})


def bind_sealed_native(request: Mapping[str, Any], plan: Mapping[str, Any],
                       manifest: Mapping[str, Any], root: Path, **options: Any) -> dict[str, Any]:
    return _native("bind_sealed", {"request": dict(request), "rules_version": plan["rules_version"],
        "plan_hash": plan["plan_hash"], "sealed_manifest": dict(manifest),
        "bundle_root": str(root), "options": options})


def preflight_execution_capability(engine_request: Mapping[str, Any], *,
                                  candidate_count: int | None = None, direct_artifacts_enabled: bool = True,
                                  requested_materialization: str | None = None,
                                  new_account_only: bool = False,
                                  authority_path: Path | str | None = None) -> ExecutionCapabilityPreflightResult:
    authority = _load_authority(authority_path)
    _validate_authority_contract(authority)
    options = {"candidate_count": candidate_count, "direct_artifacts_enabled": direct_artifacts_enabled,
               "requested_materialization": requested_materialization}
    if new_account_only:
        options["new_account_only"] = True
    if authority_path is not None:
        options["authority"] = authority
    plan = prepare_native(engine_request, **options)
    summary = dict(plan["capability_summary"])
    _verify_selected_artifact_evidence(authority, summary["output_capability_id"])
    summary["building_block_usages"] = tuple(summary["building_block_usages"])
    return ExecutionCapabilityPreflightResult(**summary, native_plan=plan)


def validate_validation_input_capability(engine_request: Mapping[str, Any], *, authority_path: Path | str | None = None) -> None:
    prepare_validation_input(engine_request, authority_path=authority_path)


def prepare_validation_input(engine_request: Mapping[str, Any], *, authority_path: Path | str | None = None) -> dict[str, Any]:
    authority = _load_authority(authority_path)
    _validate_authority_contract(authority)
    options: dict[str, Any] = {"input_validation": True, "requested_materialization": "full"}
    if authority_path is not None:
        options["authority"] = authority
    plan = prepare_native(engine_request, **options)
    _verify_selected_artifact_evidence(authority, plan["capability_summary"]["output_capability_id"])
    return plan


def _load_authority(authority_path: Path | str | None) -> dict[str, Any]:
    path = (
        Path(authority_path) if authority_path is not None else DEFAULT_AUTHORITY_PATH
    )
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        _reject(
            "execution_capability_authority_unavailable",
            "execution capability authority cannot be loaded",
            path=str(path),
            reason=str(exc),
        )
    if not isinstance(payload, dict):
        _reject(
            "execution_capability_authority_invalid",
            "execution capability authority must be an object",
            path=str(path),
        )
    return payload


def _validate_authority_contract(authority: Mapping[str, Any]) -> None:
    route = _mapping(authority.get("route_authority"))
    if route != {
        "owner": "rust_only",
        "path": "rust/lo2cin4bt_core/src/runtime_route.rs",
        "symbol": "classify_runtime_route",
    }:
        _reject(
            "execution_capability_route_authority_invalid",
            "Rust runtime route authority declaration is missing or changed",
            declaration=dict(route),
        )
    _require_evidence_path(route["path"], route["symbol"])

    action_authority = _mapping(authority.get("timeline_action_authority"))
    _require_evidence_path(
        str(action_authority.get("path") or ""),
        str(action_authority.get("symbol") or ""),
        error_code="execution_capability_action_authority_invalid",
    )
    for profile_id, profile in _mapping(authority.get("profiles")).items():
        allowed_actions = set(_mapping(profile).get("allowed_actions") or [])
        unknown_actions = sorted(allowed_actions - SUPPORTED_TIMELINE_ACTIONS)
        if unknown_actions:
            _reject(
                "execution_capability_action_authority_invalid",
                "profile action declaration is absent from the canonical compiler contract",
                profile_id=profile_id,
                actions=unknown_actions,
            )
    _validate_operation_usage_authority(authority)
    _validate_alignment_policy_authority(authority)

    detail = authority.get("candidate_detail_contract")
    if not isinstance(detail, Mapping):
        _reject(
            "execution_capability_missing_artifact_contract",
            "canonical candidate-detail artifact contract is required",
            required="candidate_detail_contract",
        )
    if (
        detail.get("index_schema") != "candidate_detail_index.v1"
        or detail.get("cardinality") != "one_index_per_run"
        or detail.get("path_array_policy") != "forbidden"
        or set(detail.get("required_for_materializations") or [])
        != {"full", "summary_only"}
    ):
        _reject(
            "execution_capability_missing_artifact_contract",
            "candidate-detail index contract is incomplete",
            contract=dict(detail),
        )
    required_tables = detail.get("required_table_alternatives")
    canonical_equity = (
        required_tables.get("canonical_equity_curve")
        if isinstance(required_tables, Mapping)
        else None
    )
    if not isinstance(canonical_equity, list) or set(canonical_equity) != {
        "execution_equity_curve",
        "equity_curve",
    }:
        _reject(
            "execution_capability_missing_artifact_contract",
            "candidate-detail contract must declare a canonical equity table",
            required_table_alternatives=required_tables,
        )
    readers = detail.get("reader_evidence")
    writers = detail.get("writer_evidence")
    if (
        not isinstance(readers, list)
        or not readers
        or not isinstance(writers, list)
        or not writers
    ):
        _reject(
            "execution_capability_missing_reader_writer_evidence",
            "candidate-detail contract requires reader and writer evidence",
            reader_evidence=readers,
            writer_evidence=writers,
        )
    for evidence in [*readers, *writers]:
        item = _mapping(evidence)
        _require_evidence_path(
            str(item.get("path") or ""), str(item.get("symbol") or "")
        )
    tests = detail.get("acceptance_tests")
    if not isinstance(tests, list) or not tests:
        _reject(
            "execution_capability_missing_acceptance_tests",
            "candidate-detail contract requires acceptance-test evidence",
            acceptance_tests=tests,
        )
    for evidence in tests:
        item = _mapping(evidence)
        _require_evidence_path(str(item.get("path") or ""), str(item.get("test") or ""))


def _require_evidence_path(
    relative_path: str,
    symbol: str,
    *,
    error_code: str = "execution_capability_missing_reader_writer_evidence",
) -> None:
    path = REPO_ROOT / relative_path
    if not relative_path or not path.is_file() or not symbol:
        _reject(
            error_code,
            "declared implementation or test evidence is unavailable",
            path=relative_path,
            symbol=symbol,
        )
    if symbol not in path.read_text(encoding="utf-8"):
        _reject(
            error_code,
            "declared evidence symbol is unavailable",
            path=relative_path,
            symbol=symbol,
        )


def _validate_alignment_policy_authority(authority: Mapping[str, Any]) -> None:
    declarations = authority.get("reference_alignment_policies")
    if not isinstance(declarations, Mapping):
        _reject(
            "execution_capability_alignment_authority_invalid",
            "reference alignment policy declarations are required",
            required="reference_alignment_policies",
        )
    expected = {
        "legacy_strict": {
            "policy_version": None,
            "session_relation": "same_official_session_label",
            "carry_policy": "forbidden",
            "status": "active",
        },
        "asof_available.v1": {
            "policy_version": "asof_available.v1",
            "session_relation": "latest_available_at_destination_cutoff",
            "carry_policy": "bounded_by_max_age",
            "status": "active",
            "support": "supported_rust_v3_sealed_route",
        },
    }
    if set(declarations) != set(expected):
        _reject(
            "execution_capability_alignment_authority_invalid",
            "reference alignment policy declarations must be canonical and complete",
            declared=sorted(str(key) for key in declarations),
            required=sorted(expected),
        )
    for policy_name, required in expected.items():
        declaration = declarations.get(policy_name)
        if not isinstance(declaration, Mapping) or dict(declaration) != required:
            _reject(
                "execution_capability_alignment_authority_invalid",
                "reference alignment policy declaration is malformed",
                policy=policy_name,
                declaration=dict(declaration)
                if isinstance(declaration, Mapping)
                else declaration,
                required=required,
            )


def _asof_feature_ids(engine_request: Mapping[str, Any]) -> list[str]:
    requirements = _mapping(engine_request.get("data_requirements"))
    raw_features = requirements.get("external_features")
    if raw_features in (None, []):
        return []
    if not isinstance(raw_features, list):
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "external feature declarations must be a list",
            feature_id="",
        )
    asof_feature_ids = []
    for raw_feature in raw_features:
        feature = _mapping(raw_feature)
        alignment = _mapping(feature.get("alignment"))
        if alignment.get("policy_version") in {
            "asof_available.v1",
            "asof_available_v1",
        }:
            asof_feature_ids.append(str(feature.get("feature_id") or ""))
    return asof_feature_ids


def validate_asof_execution_request(engine_request: Mapping[str, Any]) -> None:
    """Reject missing request fields without requiring a market-data bundle."""
    if _asof_feature_ids(engine_request):
        prepare_native(engine_request)


def validate_sealed_v3_execution_route(
    engine_request: Mapping[str, Any],
    sealed_v3_manifest: Mapping[str, Any] | None,
) -> None:
    """Check the Python route envelope; Rust remains the route authority."""
    asof_feature_ids = _asof_feature_ids(engine_request)
    if not asof_feature_ids:
        return
    if not isinstance(sealed_v3_manifest, Mapping):
        _reject(
            "execution_capability_sealed_v3_context_required",
            "actual asof execution requires a sealed v3 manifest",
            feature_ids=asof_feature_ids,
        )
    prepare_native(engine_request)
    for feature_id in asof_feature_ids:
        _validate_sealed_v3_route_context(
            sealed_v3_manifest,
            requested_feature_id=feature_id,
        )


def _validate_sealed_v3_route_context(
    manifest: Mapping[str, Any] | None,
    *,
    requested_feature_id: str,
) -> None:
    """Check envelope shape only; Rust owns content and eligibility facts."""
    if not isinstance(manifest, Mapping):
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed v3 route context must be a manifest object",
            feature_id=requested_feature_id,
        )
    if manifest.get("schema_version") != "market_data_bundle.v3":
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed route context must use market_data_bundle.v3",
            feature_id=requested_feature_id,
        )
    seal = _mapping(manifest.get("seal"))
    content_hash = str(seal.get("content_hash") or "")
    from backtester.RustEffectiveContext_backtester import _HASH_RE

    if seal.get("state") != "sealed" or not _HASH_RE.fullmatch(content_hash):
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed route context must contain a sealed lowercase SHA-256 identity",
            feature_id=requested_feature_id,
        )
    reference_ids = {
        str(item.get("feature_id") or "")
        for item in manifest.get("reference_streams") or []
        if isinstance(item, Mapping)
    }
    if requested_feature_id not in reference_ids:
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed route context does not declare the requested feature identity",
            feature_id=requested_feature_id,
        )


def _validate_operation_usage_authority(authority: Mapping[str, Any]) -> None:
    allowed_sites = set(
        _mapping(authority.get("building_block_authority")).get("allowed_usage_sites")
        or []
    )
    declaration = _mapping(authority.get("operation_usage_capabilities"))
    by_site = _mapping(declaration.get("pairs_by_usage_site"))
    if set(by_site) != allowed_sites:
        _reject(
            "execution_capability_authority_invalid",
            "operation usage declarations must cover exactly the allowed runtime sites",
            allowed_usage_sites=sorted(allowed_sites),
            declared_usage_sites=sorted(by_site),
        )
    registry_evidence = _mapping(declaration.get("registry_evidence"))
    _require_evidence_path(
        str(registry_evidence.get("path") or ""),
        str(registry_evidence.get("symbol") or ""),
        error_code="execution_capability_authority_invalid",
    )
    acceptance_tests = declaration.get("acceptance_tests")
    if not isinstance(acceptance_tests, list) or not acceptance_tests:
        _reject(
            "execution_capability_authority_invalid",
            "operation usage authority requires parity-test evidence",
            acceptance_tests=acceptance_tests,
        )
    for evidence in acceptance_tests:
        item = _mapping(evidence)
        _require_evidence_path(
            str(item.get("path") or ""),
            str(item.get("test") or ""),
            error_code="execution_capability_authority_invalid",
        )

    declared_pairs_list: list[tuple[str, str]] = []
    for site, operations in by_site.items():
        if (
            not isinstance(operations, list)
            or not operations
            or not all(isinstance(op, str) and op.strip() for op in operations)
        ):
            _reject(
                "execution_capability_authority_invalid",
                "operation usage declarations must be non-empty canonical op strings",
                usage_site=site,
            )
        declared_pairs_list.extend((str(op), str(site)) for op in operations)
    declared_pairs = set(declared_pairs_list)
    if len(declared_pairs) != len(declared_pairs_list):
        _reject(
            "execution_capability_authority_invalid",
            "operation usage capability declarations contain duplicates",
            declared_pair_count=len(declared_pairs_list),
            unique_pair_count=len(declared_pairs),
        )
    registry_pairs = _registry_supported_operation_usage_pairs(
        build_registry(), allowed_sites
    )
    unsupported_declarations = sorted(declared_pairs - registry_pairs)
    if unsupported_declarations:
        _reject(
            "execution_capability_authority_invalid",
            "operation usage authority declares pairs not supported by the canonical registry",
            unsupported_pairs=[list(pair) for pair in unsupported_declarations],
        )


def _registry_supported_operation_usage_pairs(
    registry: Any,
    allowed_sites: set[str],
) -> set[tuple[str, str]]:
    return {
        (str(spec.get("canonical_id") or ""), str(usage.get("site") or ""))
        for spec in registry.all_ops()
        for usage in spec.get("usage_sites", [])
        if usage.get("site") in allowed_sites and usage.get("support") == "supported"
    }


def _declared_operation_usage_pairs(
    authority: Mapping[str, Any],
) -> set[tuple[str, str]]:
    by_site = _mapping(
        _mapping(authority.get("operation_usage_capabilities")).get(
            "pairs_by_usage_site"
        )
    )
    return {
        (str(op), str(site))
        for site, operations in by_site.items()
        if isinstance(operations, list)
        for op in operations
    }


def _verify_selected_artifact_evidence(authority: Mapping[str, Any], capability_id: str) -> None:
    detail_contract = _mapping(authority.get("candidate_detail_contract"))
    matches = [cap for cap in authority.get("output_capabilities", ()) if cap.get("capability_id") == capability_id]
    if len(matches) != 1:
        _reject("execution_capability_missing_output_combination_evidence",
                "native output capability has no unique evidence", capability_id=capability_id)
    capability = matches[0]
    capability_id = str(capability.get("capability_id") or "")
    if not capability_id or capability.get(
        "artifact_contract_id"
    ) != detail_contract.get("contract_id"):
        _reject(
            "execution_capability_missing_output_combination_evidence",
            "selected output capability is not bound to the canonical detail contract",
            capability_id=capability_id,
            artifact_contract_id=capability.get("artifact_contract_id"),
        )
    _validate_output_evidence(
        capability.get("producer_evidence"),
        code="execution_capability_missing_output_producer_evidence",
        message="selected output combination requires producer evidence",
        symbol_field="symbol",
        capability_id=capability_id,
    )
    if "usdt_perpetual" in (capability.get("account_models") or ()):
        _validate_output_evidence(
            capability.get("validator_evidence"),
            code="execution_capability_missing_output_validator_evidence",
            message="perpetual output requires complete native source and financial validator evidence",
            symbol_field="symbol",
            capability_id=capability_id,
        )
    readers = capability.get("reader_evidence")
    writers = capability.get("writer_evidence")
    if (
        not isinstance(readers, list)
        or not readers
        or not isinstance(writers, list)
        or not writers
    ):
        _reject(
            "execution_capability_missing_output_reader_writer_evidence",
            "selected output combination requires reader and writer evidence",
            capability_id=capability_id,
            reader_evidence=readers,
            writer_evidence=writers,
        )
    for evidence in [*readers, *writers]:
        item = _mapping(evidence)
        _require_evidence_path(
            str(item.get("path") or ""),
            str(item.get("symbol") or ""),
            error_code="execution_capability_missing_output_reader_writer_evidence",
        )
    _validate_output_evidence(
        capability.get("acceptance_tests"),
        code="execution_capability_missing_output_acceptance_tests",
        message="selected output combination requires focused acceptance tests",
        symbol_field="test",
        capability_id=capability_id,
    )


def _validate_output_evidence(
    evidence_list: Any,
    *,
    code: str,
    message: str,
    symbol_field: str,
    capability_id: str,
) -> None:
    if not isinstance(evidence_list, list) or not evidence_list:
        _reject(code, message, capability_id=capability_id, evidence=evidence_list)
    for evidence in evidence_list:
        item = _mapping(evidence)
        _require_evidence_path(
            str(item.get("path") or ""),
            str(item.get(symbol_field) or ""),
            error_code=code,
        )


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _reject(code: str, message: str, **details: Any) -> None:
    raise ExecutionCapabilityPreflightError(code, message, details=details)
