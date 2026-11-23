"""Cheap fail-closed admission gate for declared execution capabilities.

Rust ``runtime_route.rs`` remains the sole runtime route classifier and result
engine.  This module only checks declarations and artifact contracts before
expensive or externally visible work begins.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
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


def preflight_execution_capability(
    engine_request: Mapping[str, Any],
    *,
    candidate_count: int | None = None,
    direct_artifacts_enabled: bool = True,
    requested_materialization: str | None = None,
    authority_path: Path | str | None = None,
) -> ExecutionCapabilityPreflightResult:
    """Validate static capability declarations before data or engine work."""
    result = _preflight_capability(engine_request, candidate_count=candidate_count,
        direct_artifacts_enabled=direct_artifacts_enabled,
        requested_materialization=requested_materialization, authority_path=authority_path,
        input_validation=False)
    assert result is not None
    return result


def validate_validation_input_capability(engine_request: Mapping[str, Any], *, authority_path: Path | str | None = None) -> None:
    """Check only WFA data-input capability; this does not admit execution."""
    workflow = _mapping(engine_request.get("workflow"))
    if (workflow.get("workflow_id") not in {"walk_forward_analysis", "rolling_validation"}
            or workflow.get("run_scope") != "single" or workflow.get("window") is not None):
        _reject("execution_capability_invalid_validation_input", "validation input requires single scope and no window")
    _preflight_capability(engine_request, candidate_count=None, direct_artifacts_enabled=True,
        requested_materialization="full", authority_path=authority_path, input_validation=True)


def _preflight_capability(engine_request: Mapping[str, Any], *, candidate_count: int | None,
                          direct_artifacts_enabled: bool, requested_materialization: str | None,
                          authority_path: Path | str | None, input_validation: bool) -> ExecutionCapabilityPreflightResult | None:
    simulation = _mapping(engine_request.get("simulation"))
    account_model = (
        "usdt_perpetual"
        if "perpetual_execution_spec" in simulation
        else "stock_margin"
        if _mapping(simulation.get("cash_quantity_capability")).get("schema_version")
        == "cash_quantity_execution.v5"
        else "cash_spot"
        if "cash_quantity_capability" in simulation
        else "legacy"
    )
    if account_model in {"cash_spot", "stock_margin"}:
        _unused_cash = _mapping(simulation.get("cash_quantity_capability"))
        workflow = _mapping(engine_request.get("workflow"))
        admitted = (
            workflow.get("workflow_id") == "single_backtest"
            and workflow.get("run_scope") == "single"
        ) or (
            workflow.get("workflow_id") == "parameter_matrix"
            and workflow.get("run_scope") in {"matrix_batch", "single"}
        )
        validation_window = (
            workflow.get("workflow_id") in {"walk_forward_analysis", "rolling_validation"}
            and workflow.get("run_scope") in {"validation_train_window", "validation_test_window"}
            and isinstance(workflow.get("window"), Mapping)
            and all(_mapping(workflow.get("window")).get(key) for key in ("history_start", "start", "end"))
            and _unused_cash.get("schema_version") in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}
        )
        if input_validation:
            validation_window = _unused_cash.get("schema_version") in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}
        if validation_window:
            version = _unused_cash.get("schema_version")
            if version == "cash_quantity_execution.v3" and _mapping(_unused_cash.get("execution_timing")).get("mode") != "next_bar_open_proxy":
                _reject("cash_output_not_admitted", "cash validation timing is not admitted")
            features = _mapping(engine_request.get("data_requirements")).get("external_features") or []
            if any(_mapping(_mapping(feature).get("alignment")).get("policy_version") in {"asof_available.v1", "asof_available_v1"} for feature in features):
                _reject("cash_output_not_admitted", "cash validation with as-of features is not admitted")
        admitted = admitted or validation_window
        if not admitted or requested_materialization not in (None, "full"):
            _reject(
                "cash_output_not_admitted",
                "cash supports single or parameter matrix with retained Full artifacts",
            )
    if account_model == "usdt_perpetual":
        from backtester.PerpetualConfig_backtester import validate_request_binding

        validate_request_binding(engine_request)

    authority = _load_authority(authority_path)
    _validate_authority_contract(authority)
    _validate_reference_alignment_policies(authority, engine_request)

    strategy = _mapping(engine_request.get("strategy"))
    workflow = _mapping(engine_request.get("workflow"))
    decision_plan = _mapping(strategy.get("decision_plan"))
    profile_id = str(strategy.get("strategy_profile_id") or "").strip()
    workflow_id = str(workflow.get("workflow_id") or "").strip()
    profile = _mapping(_mapping(authority.get("profiles")).get(profile_id))
    if not profile or profile.get("status") != "active":
        _reject(
            "execution_capability_unknown_profile",
            "strategy profile has no active execution capability declaration",
            profile_id=profile_id,
        )
    workflow_declaration = _mapping(
        _mapping(authority.get("workflows")).get(workflow_id)
    )
    if not workflow_declaration or workflow_declaration.get("status") != "active":
        _reject(
            "execution_capability_unknown_workflow",
            "workflow has no active execution capability declaration",
            workflow_id=workflow_id,
        )

    count = _candidate_count(candidate_count, workflow)
    if account_model == "usdt_perpetual":
        metrics = _mapping(
            _mapping(engine_request.get("outputs")).get("metricstracker")
        )
        shape_supported = (
            (
                workflow_id == "single_backtest"
                and workflow.get("run_scope") == "single"
                and count == 1
            )
            or (
                workflow_id == "parameter_matrix"
                and workflow.get("run_scope") == "matrix_batch"
                and count >= 1
            )
            or (
                workflow_id in {"walk_forward_analysis", "rolling_validation"}
                and workflow.get("run_scope")
                in {"validation_train_window", "validation_test_window"}
                and count >= 1
            )
        )
        summary_scope = workflow.get("run_scope") in {
            "matrix_batch",
            "validation_train_window",
        }
        if (
            not (shape_supported or input_validation)
            or requested_materialization not in {None, "full", "summary_only"}
            or (requested_materialization == "summary_only" and not summary_scope)
            or metrics.get("benchmark_symbol")
            or metrics.get("benchmark_parquet_path")
        ):
            _reject(
                "execution_capability_unsupported_account_model_combination",
                "perpetual workflow/materialization/benchmark has no completed native output integration",
                account_model=account_model,
                workflow_id=workflow_id,
                candidate_count=count,
                materialization=requested_materialization,
            )
    usages = _validate_building_block_usages(decision_plan, authority)
    _validate_actions(decision_plan, profile, profile_id, engine_request)
    selected = _select_materialization(
        authority=authority,
        profile=profile,
        profile_id=profile_id,
        workflow_id=workflow_id,
        engine_request=engine_request,
        candidate_count=count,
        direct_artifacts_enabled=bool(direct_artifacts_enabled),
        requested_materialization=requested_materialization if (
            account_model != "usdt_perpetual"
            or (workflow_id in {"walk_forward_analysis", "rolling_validation"} and workflow.get("run_scope") == "validation_train_window")
        ) else (
            requested_materialization
            or (
                "summary_only"
                if summary_scope
                and _mapping(simulation.get("perpetual_execution_spec")).get(
                    "schema_version"
                )
                != "perpetual_execution_request.v2"
                else "full"
            )
        ),
    )
    detail_contract = dict(_mapping(authority.get("candidate_detail_contract")))
    if selected not in set(detail_contract.get("required_for_materializations") or []):
        _reject(
            "execution_capability_missing_artifact_contract",
            "selected materialization is not covered by the candidate-detail contract",
            materialization=selected,
        )
    output_capability = _validate_output_combination(
        authority=authority,
        detail_contract=detail_contract,
        account_model=account_model,
        profile_id=profile_id,
        workflow_id=workflow_id,
        materialization=selected,
    )

    if input_validation:
        return None
    return ExecutionCapabilityPreflightResult(
        schema_version="execution_capability_preflight.v1",
        profile_id=profile_id,
        workflow_id=workflow_id,
        candidate_count=count,
        result_materialization=selected,
        output_capability_id=str(output_capability["capability_id"]),
        route_authority=dict(_mapping(authority.get("route_authority"))),
        detail_index_contract=detail_contract,
        building_block_usages=tuple(usages),
        account_model=account_model,
    )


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


def _validate_reference_alignment_policies(
    authority: Mapping[str, Any], engine_request: Mapping[str, Any]
) -> None:
    declarations = authority["reference_alignment_policies"]
    raw_features = _mapping(engine_request.get("data_requirements")).get(
        "external_features"
    )
    if raw_features in (None, []):
        return
    if not isinstance(raw_features, list):
        _reject(
            "execution_capability_alignment_policy_invalid",
            "external feature declarations must be a list",
            feature_id="",
            policy=None,
        )
    for raw_feature in raw_features:
        feature = _mapping(raw_feature)
        feature_id = str(feature.get("feature_id") or "")
        alignment = feature.get("alignment")
        if not isinstance(alignment, Mapping):
            _reject(
                "execution_capability_alignment_policy_invalid",
                "external feature alignment declaration is required",
                feature_id=feature_id,
                policy=None,
            )
        has_policy = "policy_version" in alignment
        policy = alignment.get("policy_version")
        relation = alignment.get("session_relation")
        carry_policy = alignment.get("carry_policy")
        if not has_policy:
            if relation != "same_official_session_label" or carry_policy != "forbidden":
                _reject(
                    "execution_capability_alignment_policy_invalid",
                    "legacy alignment must use strict same-session and forbidden carry policy",
                    feature_id=feature_id,
                    policy=None,
                    session_relation=relation,
                    carry_policy=carry_policy,
                )
            continue
        if not isinstance(policy, str) or policy not in declarations:
            _reject(
                "execution_capability_unknown_alignment_policy",
                "external feature alignment policy is not declared",
                feature_id=feature_id,
                policy=policy,
            )
        declaration = declarations[policy]
        if declaration.get("policy_version") != policy:
            _reject(
                "execution_capability_unknown_alignment_policy",
                "external feature alignment policy is not a public policy version",
                feature_id=feature_id,
                policy=policy,
            )
        selection = (relation, carry_policy)
        default_selection = (declaration["session_relation"], declaration["carry_policy"])
        calendar_selection = policy == "asof_available.v1" and selection == (
            "previous_source_session", "forbidden",
        )
        if selection != default_selection and not calendar_selection:
            _reject(
                "execution_capability_alignment_policy_invalid",
                "external feature alignment policy does not match its declared relation and carry mode",
                feature_id=feature_id,
                policy=policy,
                session_relation=relation,
                carry_policy=carry_policy,
            )
        if declaration["status"] != "active":
            _reject(
                "execution_capability_reserved_alignment_policy",
                "external feature alignment policy is reserved until runtime evidence exists",
                feature_id=feature_id,
                policy=policy,
                status=declaration["status"],
                support=declaration.get("support"),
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
    feature_ids = _asof_feature_ids(engine_request)
    if feature_ids:
        _validate_asof_request_window(engine_request, feature_ids[0])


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
    for feature_id in asof_feature_ids:
        _validate_sealed_v3_route_context(
            sealed_v3_manifest,
            engine_request=engine_request,
            requested_feature_id=feature_id,
        )


def _validate_sealed_v3_route_context(
    manifest: Mapping[str, Any] | None,
    *,
    engine_request: Mapping[str, Any],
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
    _validate_asof_request_window(engine_request, requested_feature_id)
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


def _validate_asof_request_window(
    engine_request: Mapping[str, Any], requested_feature_id: str
) -> None:
    if engine_request.get("schema_version") != "engine_request.v2":
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed v3 route requires engine_request.v2",
            feature_id=requested_feature_id,
        )
    evaluation_policy = _mapping(
        _mapping(engine_request.get("data_requirements")).get("evaluation_policy")
    )
    if evaluation_policy.get(
        "contract_version"
    ) != "evaluation-policy.v1" or evaluation_policy.get("start_mode") not in {
        "cold_start",
        "prehistory",
    }:
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed v3 route requires the supported evaluation-policy request shape",
            feature_id=requested_feature_id,
        )
    window = _mapping(_mapping(engine_request.get("workflow")).get("window"))
    if set(window) != {"history_start", "start", "end"}:
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed v3 route requires an explicit history/start/end window",
            feature_id=requested_feature_id,
        )
    try:
        history_start = date.fromisoformat(str(window["history_start"]))
        start = date.fromisoformat(str(window["start"]))
        end = date.fromisoformat(str(window["end"]))
    except (TypeError, ValueError):
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed v3 route window must use ISO dates",
            feature_id=requested_feature_id,
        )
    if not history_start <= start <= end:
        _reject(
            "execution_capability_sealed_v3_context_invalid",
            "sealed v3 route window ordering is invalid",
            feature_id=requested_feature_id,
        )


def _candidate_count(value: Any, workflow: Mapping[str, Any]) -> int:
    raw = value
    if raw is None:
        combo_guard = _mapping(workflow.get("combo_guard"))
        estimated = combo_guard.get(
            "selected_count", combo_guard.get("estimated_total_combos")
        )
        raw = estimated if estimated not in (None, 0, "") else 1
    if type(raw) is not int or raw < 1:
        _reject(
            "execution_capability_invalid_candidate_count",
            "candidate_count must be a positive integer",
            candidate_count=(
                raw
                if isinstance(raw, (str, int, float, bool, type(None)))
                else repr(raw)
            ),
            candidate_count_type=type(raw).__name__,
        )
    return raw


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


def _validate_building_block_usages(
    decision_plan: Mapping[str, Any],
    authority: Mapping[str, Any],
) -> list[dict[str, str]]:
    usage_authority = _mapping(authority.get("building_block_authority"))
    allowed_sites = set(usage_authority.get("allowed_usage_sites") or [])
    registry = build_registry()
    declared_pairs = _declared_operation_usage_pairs(authority)
    usages: list[dict[str, str]] = []
    observed_ops: set[str] = set()
    for path, op in _operation_nodes(decision_plan):
        usage_site = _usage_site(path)
        if usage_site not in allowed_sites:
            _reject(
                "execution_capability_undeclared_usage",
                "building-block usage site has no execution capability declaration",
                path=".".join(path),
                op=op,
            )
        report = registry.support_report(op, usage_site=usage_site)
        if not report.get("supported"):
            code = (
                "execution_capability_undeclared_building_block"
                if report.get("canonical_id") is None
                else "execution_capability_unsupported_building_block_usage"
            )
            _reject(
                code,
                "building block is not supported at the declared usage site",
                path=".".join(path),
                op=op,
                usage_site=usage_site,
                reason=report.get("reason"),
            )
        canonical = str(report.get("canonical_id") or op)
        if (canonical, usage_site) not in declared_pairs:
            _reject(
                "execution_capability_undeclared_building_block_usage",
                "registry support does not imply execution capability admission",
                path=".".join(path),
                op=canonical,
                requested_op=op,
                usage_site=usage_site,
            )
        observed_ops.add(canonical)
        observed_ops.add(op)
        usages.append(
            {"op": canonical, "usage_site": usage_site, "path": ".".join(path)}
        )
    required = {
        str(item) for item in list(decision_plan.get("required_operations") or [])
    }
    missing_nodes = sorted(required - observed_ops)
    if missing_nodes:
        _reject(
            "execution_capability_missing_building_block_usage_evidence",
            "required operations lack an executable usage node",
            operations=missing_nodes,
        )
    return usages


def _operation_nodes(
    value: Any, path: tuple[str, ...] = ()
) -> list[tuple[tuple[str, ...], str]]:
    found: list[tuple[tuple[str, ...], str]] = []
    if isinstance(value, Mapping):
        op = value.get("op")
        if isinstance(op, str) and op.strip():
            found.append((path, op.strip()))
        for key, child in value.items():
            if key in {"required_operations", "required_actions"}:
                continue
            found.extend(_operation_nodes(child, (*path, str(key))))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            found.extend(_operation_nodes(child, (*path, str(index))))
    return found


def _usage_site(path: tuple[str, ...]) -> str:
    root = path[0] if path else ""
    if root == "computed_fields":
        return "multi_asset.indicators"
    if root in {"selection", "signals"}:
        return "multi_asset.condition"
    if path[:2] == ("rebalance", "trigger"):
        return "multi_asset.rebalance_trigger"
    return ""


def _validate_actions(
    decision_plan: Mapping[str, Any],
    profile: Mapping[str, Any],
    profile_id: str,
    engine_request: Mapping[str, Any],
) -> None:
    required = {str(item) for item in list(decision_plan.get("required_actions") or [])}
    allowed = {str(item) for item in list(profile.get("allowed_actions") or [])}
    undeclared = sorted(required - allowed)
    if undeclared:
        _reject(
            "execution_capability_undeclared_action",
            "runtime action has no profile capability declaration",
            profile_id=profile_id,
            actions=undeclared,
        )
    if profile_id == "selection_timing_portfolio" and "set_target_weights" in required:
        from backtester.EngineRequest_backtester import strategy_run_from_engine_request
        from backtester.ops.support_checker import timeline_action_has_deferred_asof_reference_dependency
        simulation = _mapping(engine_request.get("simulation"))
        strategy = _mapping(engine_request.get("strategy"))
        binding = _mapping(strategy.get("stream_binding"))
        symbols = list(_mapping(engine_request.get("data_requirements")).get("symbols") or [])
        actions = list(_mapping(simulation.get("fill_model")).get("actions") or [])
        workflow = _mapping(engine_request.get("workflow"))
        if workflow.get("workflow_id") != "single_backtest" or workflow.get("run_scope") != "single":
            _reject("execution_capability_unsupported_route", "preopen reference signal batches require sequential candidate index and audit aggregation; matrix summary-only and WFA IS/OOS publication are not integrated", profile_id=profile_id)
        allowed = len(symbols) == 1 and len(actions) == 2 and not simulation.get("cash_quantity_capability") and not simulation.get("perpetual_execution_spec")
        allowed = allowed and binding.get("execution_stream_id") == binding.get("decision_stream_id")
        allowed = allowed and _mapping(decision_plan.get("allocation")).get("target_weight", 1.0) == 1.0
        for signal, weight in (("entry", 1.0), ("exit", 0.0)):
            matches = [action for action in actions if isinstance(action, Mapping) and action.get("signal") == signal]
            allowed = allowed and len(matches) == 1
            if len(matches) == 1:
                action = matches[0]
                allowed = allowed and action.get("action") == "set_target_weights" and action.get("offset_bars") == 0 and action.get("price") == "open"
                allowed = allowed and action.get("weights") == {symbols[0]: weight} if symbols else False
        if allowed:
            config = strategy_run_from_engine_request(engine_request)
            allowed = all(timeline_action_has_deferred_asof_reference_dependency(action, config) for action in actions)
        if not allowed:
            _reject("execution_capability_unsupported_route", "selection target weights require reference-only preopen entry/exit and one normalized-equity asset", profile_id=profile_id)


def _validate_output_combination(
    *,
    authority: Mapping[str, Any],
    detail_contract: Mapping[str, Any],
    account_model: str,
    profile_id: str,
    workflow_id: str,
    materialization: str,
) -> Mapping[str, Any]:
    capabilities = authority.get("output_capabilities")
    matches = (
        [
            item
            for item in capabilities
            if isinstance(item, Mapping)
            and account_model in set(item.get("account_models") or ["legacy"])
            and profile_id in set(item.get("profile_ids") or [])
            and workflow_id in set(item.get("workflow_ids") or [])
            and item.get("materialization") == materialization
        ]
        if isinstance(capabilities, list)
        else []
    )
    if len(matches) != 1:
        _reject(
            "execution_capability_missing_output_combination_evidence",
            "selected profile/workflow/materialization has no unique output capability evidence",
            profile_id=profile_id,
            workflow_id=workflow_id,
            materialization=materialization,
            match_count=len(matches),
        )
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
    if account_model == "usdt_perpetual":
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
    return capability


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


def _select_materialization(
    *,
    authority: Mapping[str, Any],
    profile: Mapping[str, Any],
    profile_id: str,
    workflow_id: str,
    engine_request: Mapping[str, Any],
    candidate_count: int,
    direct_artifacts_enabled: bool,
    requested_materialization: str | None,
) -> str:
    summary = _mapping(authority.get("summary_only_contract"))
    decision = _mapping(_mapping(engine_request.get("strategy")).get("decision_plan"))
    signals = _mapping(decision.get("signals"))
    allocation = _mapping(decision.get("allocation"))
    symbols = list(
        _mapping(engine_request.get("data_requirements")).get("symbols") or []
    )
    summary_supported = (
        profile_id == summary.get("profile_id")
        and workflow_id in set(summary.get("workflow_ids") or [])
        and candidate_count >= int(summary.get("minimum_candidate_count") or 0)
        and len(symbols) == int(summary.get("symbol_count") or 0)
        and allocation.get("method") == summary.get("allocation_method")
        and all(
            isinstance(signals.get(name), Mapping)
            for name in summary.get("required_signal_nodes") or []
        )
        and (direct_artifacts_enabled or not summary.get("requires_direct_artifacts"))
    )
    if "perpetual_execution_spec" in _mapping(engine_request.get("simulation")):
        model = _mapping(
            _mapping(engine_request.get("simulation")).get("perpetual_execution_spec")
        )
        scope = _mapping(engine_request.get("workflow")).get("run_scope")
        if scope == "validation_train_window" and workflow_id in {"walk_forward_analysis", "rolling_validation"}:
            declared = authority.get("output_capabilities")
            summary_supported = candidate_count >= 1 and direct_artifacts_enabled and isinstance(declared, list) and any(
                isinstance(item, Mapping)
                and "usdt_perpetual" in (item.get("account_models") or [])
                and profile_id in (item.get("profile_ids") or [])
                and workflow_id in (item.get("workflow_ids") or [])
                and item.get("materialization") == "summary_only"
                for item in declared
            )
        else:
            summary_supported = (
                model.get("schema_version") != "perpetual_execution_request.v2"
                and profile_id == "selection_timing_portfolio"
                and scope == "matrix_batch"
                and workflow_id == "parameter_matrix"
                and candidate_count >= 1
                and direct_artifacts_enabled
            )
    if "cash_quantity_capability" in _mapping(engine_request.get("simulation")):
        summary_supported = False
    selected = requested_materialization or (
        "summary_only" if summary_supported else "full"
    )
    if selected not in {"full", "summary_only"}:
        _reject(
            "execution_capability_unknown_materialization",
            "result materialization is not declared",
            materialization=selected,
        )
    if selected not in set(profile.get("materializations") or []) or (
        selected == "summary_only" and not summary_supported
    ):
        _reject(
            "execution_capability_unsupported_combination",
            "profile, workflow, request shape, and materialization combination is unsupported",
            profile_id=profile_id,
            workflow_id=workflow_id,
            candidate_count=candidate_count,
            materialization=selected,
        )
    return selected


def _mapping(value: Any) -> Mapping[str, Any]:
    return value if isinstance(value, Mapping) else {}


def _reject(code: str, message: str, **details: Any) -> None:
    raise ExecutionCapabilityPreflightError(code, message, details=details)
