"""Pure validation of Rust effective-context metadata at a WFA fold boundary.

This module deliberately consumes already-produced candidate records.  It does
not create EngineRequests, recalculate request hashes, sign metadata, merge
folds, or evaluate financial metrics.  The Rust effective-context validator is
the schema authority; this adapter only adds the comparisons needed when a
single training candidate set is consumed together.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
import json
import re
from typing import Any, Optional

from backtester.RustEffectiveContext_backtester import (
    RustEffectiveContextCompatibilityError,
    validate_effective_scoring_context,
)


_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
_CONTEXT_KEY = "effective_scoring_context.v1"
_IDENTITY_FIELDS = frozenset(
    {
        "candidate_id",
        "engine_request_hash",
        "market_data_bundle_content_hash",
        "bar_time_contract_hash",
        "stream_graph_hash",
        "execution_stream_id",
        "decision_stream_id",
    }
)
_COMMON_CONTEXT_FIELDS = (
    "schema_version",
    "bundle_id",
    "bundle_content_hash",
    "planner_identity_hash",
    "requested_start",
    "requested_end",
    "effective_score_start",
    "effective_score_end",
    "batch_plan_hash",
    "common_effective_score_start",
    "common_effective_score_end",
)


class WFAEffectiveContextValidationError(ValueError):
    """A WFA fold cannot safely consume the supplied producer metadata."""


class WFAEffectiveContextUnsupportedError(WFAEffectiveContextValidationError):
    """The supported route cannot preserve one complete comparison batch."""


@dataclass(frozen=True)
class WFAFoldEffectiveContextValidation:
    """Immutable validation evidence for one fold's candidate comparison set."""

    fold_id: str
    candidate_ids: tuple[str, ...]
    request_hashes: tuple[str, ...]
    context_schema_version: str
    context_mode: str
    common_score_grid: tuple[str, str]
    observation_status: str
    unverified_observations: tuple[str, ...]


def _error(message: str) -> WFAEffectiveContextValidationError:
    return WFAEffectiveContextValidationError(
        f"WFA effective-context validation error: {message}"
    )


def _require_non_empty_string(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise _error(f"{field} must be a non-empty string")
    return value


def _require_hash(value: Any, field: str) -> str:
    value = _require_non_empty_string(value, field)
    if not _HASH_RE.fullmatch(value):
        raise _error(f"{field} must be a lowercase SHA-256 hex string")
    return value


def _stable(value: Any, field: str) -> str:
    """Canonicalize an observation without changing the producer object."""
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=True
        )
    except (TypeError, ValueError) as exc:
        raise _error(f"{field} is not JSON-compatible") from exc


def _request_bindings(
    expected_requests: Optional[Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]]],
) -> tuple[dict[str, Mapping[str, Any]], Optional[tuple[str, ...]]]:
    if expected_requests is None:
        return {}, None
    bindings: dict[str, Mapping[str, Any]] = {}
    ordered_ids: list[str] = []
    if isinstance(expected_requests, Mapping):
        entries = list(expected_requests.items())
        for candidate_id, request in entries:
            if not isinstance(candidate_id, str) or not candidate_id.strip():
                raise _error("expected request mapping has an invalid candidate id")
            if not isinstance(request, Mapping):
                raise _error("expected request must be an object")
            candidate_id = candidate_id.strip()
            ordered_ids.append(candidate_id)
            if candidate_id in bindings:
                raise _error(f"duplicate expected request for candidate {candidate_id}")
            bindings[candidate_id] = request
    elif isinstance(expected_requests, Sequence) and not isinstance(
        expected_requests, (str, bytes, bytearray)
    ):
        for request in expected_requests:
            if not isinstance(request, Mapping):
                raise _error("expected request must be an object")
            strategy = request.get("strategy")
            strategy_id = strategy.get("strategy_id") if isinstance(strategy, Mapping) else None
            candidate_id = request.get("candidate_id") or strategy_id
            candidate_id = _require_non_empty_string(candidate_id, "expected request candidate_id")
            if candidate_id in bindings:
                raise _error(f"duplicate expected request for candidate {candidate_id}")
            ordered_ids.append(candidate_id)
            bindings[candidate_id] = request
    else:
        raise _error("expected_requests must be a sequence or mapping")
    if not bindings:
        raise _error("expected_requests must not be empty")
    return bindings, tuple(ordered_ids)


def _validate_identity(
    item: Mapping[str, Any],
    *,
    candidate_id: str,
    expected_request: Optional[Mapping[str, Any]],
    expected_identity: Optional[Mapping[str, Any]],
) -> str:
    identity = item.get("execution_identity")
    if not isinstance(identity, Mapping):
        raise _error(f"candidate {candidate_id} execution_identity is missing")
    unknown = set(identity) - _IDENTITY_FIELDS
    missing = _IDENTITY_FIELDS - set(identity)
    if unknown:
        raise _error(f"candidate {candidate_id} execution_identity has unknown fields: {sorted(unknown)}")
    if missing:
        raise _error(f"candidate {candidate_id} execution_identity is missing fields: {sorted(missing)}")
    if identity.get("candidate_id") != candidate_id:
        raise _error(f"candidate {candidate_id} execution_identity candidate_id mismatch")
    request_hash = _require_hash(
        identity.get("engine_request_hash"),
        f"candidate {candidate_id} execution_identity.engine_request_hash",
    )
    for field in (
        "market_data_bundle_content_hash",
        "bar_time_contract_hash",
        "stream_graph_hash",
    ):
        _require_hash(identity.get(field), f"candidate {candidate_id} execution_identity.{field}")
    _require_non_empty_string(identity.get("execution_stream_id"), f"candidate {candidate_id} execution_stream_id")
    _require_non_empty_string(identity.get("decision_stream_id"), f"candidate {candidate_id} decision_stream_id")
    if expected_request is not None:
        expected_hash = _require_hash(
            expected_request.get("request_hash"),
            f"expected request for candidate {candidate_id}.request_hash",
        )
        if expected_hash != request_hash:
            raise _error(f"candidate {candidate_id} engine_request_hash does not match the original request")
        strategy = expected_request.get("strategy")
        if isinstance(strategy, Mapping) and strategy.get("strategy_id") not in (None, candidate_id):
            raise _error(f"candidate {candidate_id} original request candidate identity mismatch")
    if expected_identity is not None:
        if not isinstance(expected_identity, Mapping):
            raise _error(f"expected execution identity for candidate {candidate_id} must be an object")
        if _stable(dict(identity), "execution_identity") != _stable(dict(expected_identity), "expected execution_identity"):
            raise _error(f"candidate {candidate_id} execution_identity does not match the sealed expectation")
    return request_hash


def _common_context_signature(context: Mapping[str, Any]) -> tuple[Any, ...]:
    return tuple(context.get(field) for field in _COMMON_CONTEXT_FIELDS)


def validate_wfa_fold_effective_contexts(
    candidates: Sequence[Mapping[str, Any]],
    *,
    fold_id: str,
    expected_requests: Optional[
        Sequence[Mapping[str, Any]] | Mapping[str, Mapping[str, Any]]
    ] = None,
    expected_candidate_order: Optional[Sequence[str]] = None,
    expected_score_grid: Any = None,
    expected_execution_identities: Optional[Mapping[str, Mapping[str, Any]]] = None,
    require_batch_plan: bool = True,
    independently_planned: bool = False,
) -> WFAFoldEffectiveContextValidation:
    """Validate one fold's candidate metadata and common score interval.

    ``candidates`` is intentionally a single-fold sequence.  No state is held
    between calls, so records from later folds cannot be silently unioned into
    this fold.  Optional score-grid observations remain ``unverified`` when a
    producer did not publish them; known supplied expectations still fail on a
    mismatch.
    """
    fold_id = _require_non_empty_string(fold_id, "fold_id")
    if independently_planned and require_batch_plan:
        raise _error("independent plans cannot stand in for a required batch plan")
    if not isinstance(candidates, Sequence) or isinstance(candidates, (str, bytes, bytearray)):
        raise _error("candidates must be a sequence")
    if not candidates:
        raise _error("candidate comparison set must not be empty")
    if expected_requests is None:
        raise _error("expected_requests must preserve the original immutable request descriptors")
    expected_order = None
    if expected_candidate_order is not None:
        if not isinstance(expected_candidate_order, Sequence) or isinstance(expected_candidate_order, (str, bytes, bytearray)):
            raise _error("expected_candidate_order must be a sequence")
        expected_order = tuple(_require_non_empty_string(value, "expected candidate id") for value in expected_candidate_order)
        if len(set(expected_order)) != len(expected_order):
            raise _error("expected candidate order contains duplicates")
        if len(expected_order) != len(candidates):
            raise _error("expected candidate order cardinality mismatch")
    requests, request_order = _request_bindings(expected_requests)
    if request_order is not None:
        if expected_order is not None and request_order != expected_order:
            raise _error("expected request order does not match the candidate order expectation")
        if expected_order is None:
            expected_order = request_order
    if expected_order is not None and len(expected_order) != len(candidates):
        raise _error("candidate order cardinality mismatch")
    if expected_execution_identities is not None and not isinstance(expected_execution_identities, Mapping):
        raise _error("expected_execution_identities must be a mapping")
    if expected_score_grid is not None:
        if not isinstance(expected_score_grid, (Mapping, list, tuple)):
            raise _error("expected_score_grid must be an object or array")
        expected_grid_json = _stable(expected_score_grid, "expected_score_grid")
    else:
        expected_grid_json = None

    candidate_ids: list[str] = []
    request_hashes: list[str] = []
    baseline_signature: Optional[tuple[Any, ...]] = None
    baseline_context: Optional[Mapping[str, Any]] = None
    observed_modes: list[str] = []
    baseline_grid_json: Optional[str] = None
    unverified: list[str] = []
    for index, item in enumerate(candidates):
        if not isinstance(item, Mapping):
            raise _error(f"candidate at index {index} must be an object")
        if "fold_id" in item and item.get("fold_id") != fold_id:
            raise _error(f"candidate at index {index} belongs to a different fold")
        candidate_id = _require_non_empty_string(item.get("candidate_id"), "candidate_id")
        if candidate_id in candidate_ids:
            raise _error(f"duplicate candidate_id {candidate_id}")
        candidate_ids.append(candidate_id)
        if expected_order is not None and candidate_id != expected_order[index]:
            raise _error("candidate order does not match the sealed expectation")
        if "candidate_index" in item:
            candidate_index = item.get("candidate_index")
            if isinstance(candidate_index, bool) or not isinstance(candidate_index, int) or candidate_index != index:
                raise _error(f"candidate {candidate_id} has an invalid candidate order index")
        request_hash = _validate_identity(
            item,
            candidate_id=candidate_id,
            expected_request=requests.get(candidate_id),
            expected_identity=(expected_execution_identities or {}).get(candidate_id),
        )
        request_hashes.append(request_hash)
        context = item.get(_CONTEXT_KEY)
        if not isinstance(context, dict):
            raise _error(f"candidate {candidate_id} effective_scoring_context.v1 is missing or malformed")
        try:
            validate_effective_scoring_context(
                dict(item),
                expected_request_hash=request_hash,
                expected_candidate_id=candidate_id,
                require_batch_plan=require_batch_plan,
            )
        except RustEffectiveContextCompatibilityError as exc:
            raise _error(f"candidate {candidate_id}: {exc}") from exc
        if item["execution_identity"]["market_data_bundle_content_hash"] != context["bundle_content_hash"]:
            raise _error(
                f"candidate {candidate_id} execution identity bundle hash does not match effective context"
            )
        if independently_planned:
            if context.get("batch_plan_hash") is not None:
                raise _error("expected independent candidate plans")
            admission = item.get("projection_admission")
            identity_fields = (
                "request_hash", "bundle_id", "bundle_content_hash", "coverage_facts_hash",
                "roles_identity_hash", "planner_identity_hash", "requested_start", "requested_end",
            )
            if (not isinstance(admission, Mapping)
                    or any(admission.get(field) != context[field] for field in identity_fields)
                    or admission.get("proposed_projection_start") != context["effective_score_start"]
                    or admission.get("proposed_projection_end") != context["effective_score_end"]):
                raise _error(f"candidate {candidate_id} projection proof does not match its own plan")
            # Both planner and role hashes include the candidate request hash.
            # Prove each one above, then compare the actual source graph and score range.
            signature = tuple(
                context.get(field)
                for field in _COMMON_CONTEXT_FIELDS
                if field != "planner_identity_hash"
            ) + tuple(
                context.get(field)
                for field in ("mode", "history_start", "computation_start",
                              "removed_leading", "removed_trailing")
            ) + tuple(
                item["execution_identity"][field]
                for field in ("bar_time_contract_hash", "stream_graph_hash", "execution_stream_id",
                              "decision_stream_id")
            )
        else:
            signature = _common_context_signature(context)
        if baseline_signature is None:
            baseline_signature = signature
            baseline_context = context
        elif signature != baseline_signature:
            raise _error("candidates do not share a common effective scoring interval/context")
        observed_modes.append(str(context["mode"]))
        admission = item.get("projection_admission")
        if admission is not None:
            if not isinstance(admission, Mapping):
                raise _error(f"candidate {candidate_id} projection_admission must be an object")
            if admission.get("strict_coverage_status") == "unverified_expectations":
                if "projection_expectations" not in unverified:
                    unverified.append("projection_expectations")
        if "score_grid" in item:
            grid = item.get("score_grid")
            if not isinstance(grid, (Mapping, list, tuple)):
                raise _error(f"candidate {candidate_id} score_grid must be an object or array")
            grid_json = _stable(grid, f"candidate {candidate_id} score_grid")
            if expected_grid_json is not None and grid_json != expected_grid_json:
                raise _error(f"candidate {candidate_id} score_grid does not match the sealed expectation")
            if baseline_grid_json is None:
                baseline_grid_json = grid_json
            elif grid_json != baseline_grid_json:
                raise _error("candidates do not share a common score_grid")
        else:
            if "score_grid" not in unverified:
                unverified.append("score_grid")
    if baseline_context is None or baseline_signature is None:
        raise _error("candidate comparison set has no validated context")
    if expected_grid_json is not None and baseline_grid_json is None:
        unverified.append("score_grid")
    if baseline_grid_json is None and "score_grid" not in unverified:
        unverified.append("score_grid")
    common_start = baseline_context.get("common_effective_score_start") or baseline_context.get("effective_score_start")
    common_end = baseline_context.get("common_effective_score_end") or baseline_context.get("effective_score_end")
    return WFAFoldEffectiveContextValidation(
        fold_id=fold_id,
        candidate_ids=tuple(candidate_ids),
        request_hashes=tuple(request_hashes),
        context_schema_version=str(baseline_context["schema_version"]),
        context_mode=(observed_modes[0] if len(set(observed_modes)) == 1 else "mixed"),
        common_score_grid=(str(common_start), str(common_end)),
        observation_status="unverified" if unverified else "verified",
        unverified_observations=tuple(unverified),
    )


# Short alias for callers that use the adapter as a fold validator.
validate_wfa_fold = validate_wfa_fold_effective_contexts


__all__ = [
    "WFAEffectiveContextValidationError",
    "WFAEffectiveContextUnsupportedError",
    "WFAFoldEffectiveContextValidation",
    "validate_wfa_fold",
    "validate_wfa_fold_effective_contexts",
]
