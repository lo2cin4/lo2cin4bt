"""Strict consumer validation for Rust effective-scoring metadata.

The Rust runtime is the authority for the score interval.  This module only
validates the response metadata and never derives or repairs an interval.
"""

from __future__ import annotations

from datetime import date
import re
from typing import Any, Dict


EFFECTIVE_CONTEXT_KEY = "effective_scoring_context.v1"
_SCHEMA_VERSION = EFFECTIVE_CONTEXT_KEY
_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_HASH_RE = re.compile(r"^[0-9a-f]{64}$")
_REQUIRED_FIELDS = {
    "schema_version", "request_hash", "bundle_id", "bundle_content_hash",
    "coverage_facts_hash", "roles_identity_hash", "planner_identity_hash",
    "requested_start", "requested_end", "effective_score_start",
    "effective_score_end", "history_start", "mode", "computation_start",
    "removed_leading", "removed_trailing",
}
_OPTIONAL_FIELDS = {
    "batch_plan_hash", "common_effective_score_start",
    "common_effective_score_end", "candidate_proposed_score_start",
    "candidate_proposed_score_end",
}
_ALLOWED_FIELDS = _REQUIRED_FIELDS | _OPTIONAL_FIELDS


class RustEffectiveContextCompatibilityError(ValueError):
    """The response cannot be safely consumed by the Python accounting layer."""


def _invalid(message: str) -> RustEffectiveContextCompatibilityError:
    return RustEffectiveContextCompatibilityError(
        f"Rust effective scoring context compatibility error: {message}"
    )


def _required_string(context: Dict[str, Any], field: str) -> str:
    value = context.get(field)
    if not isinstance(value, str) or not value.strip():
        raise _invalid(f"{field} must be a non-empty string")
    return value


def _hash(context: Dict[str, Any], field: str) -> str:
    value = _required_string(context, field)
    if not _HASH_RE.fullmatch(value):
        raise _invalid(f"{field} must be a lowercase SHA-256 hex string")
    return value


def _date(context: Dict[str, Any], field: str) -> date:
    value = _required_string(context, field)
    if not _DATE_RE.fullmatch(value):
        raise _invalid(f"{field} must use YYYY-MM-DD")
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise _invalid(f"{field} is not a calendar date") from exc


def _validate_descriptor(
    item: Dict[str, Any], *, expected_request_hash: str, expected_candidate_id: str
) -> None:
    if not isinstance(item, dict):
        raise _invalid("result candidate must be an object")
    if item.get("candidate_id") != expected_candidate_id:
        raise _invalid("candidate_id does not match the existing result descriptor")
    identity = item.get("execution_identity")
    if not isinstance(identity, dict):
        raise _invalid("execution_identity is missing")
    if identity.get("candidate_id") != expected_candidate_id:
        raise _invalid("execution_identity candidate_id mismatch")
    if identity.get("engine_request_hash") != expected_request_hash:
        raise _invalid("execution_identity engine_request_hash mismatch")


def validate_effective_scoring_context(
    item: Dict[str, Any], *, expected_request_hash: str, expected_candidate_id: str,
    require_batch_plan: bool = False,
) -> Dict[str, Any]:
    """Validate and return immutable Rust effective-scoring context metadata."""
    if not isinstance(expected_request_hash, str) or not _HASH_RE.fullmatch(
        expected_request_hash
    ):
        raise _invalid("expected_request_hash is not a SHA-256 hex string")
    if not isinstance(expected_candidate_id, str) or not expected_candidate_id.strip():
        raise _invalid("expected_candidate_id must be non-empty")
    _validate_descriptor(
        item,
        expected_request_hash=expected_request_hash,
        expected_candidate_id=expected_candidate_id,
    )
    context = item.get(EFFECTIVE_CONTEXT_KEY)
    if not isinstance(context, dict):
        raise _invalid("missing effective_scoring_context.v1")
    unknown = set(context) - _ALLOWED_FIELDS
    if unknown:
        raise _invalid(f"unknown fields: {sorted(unknown)}")
    missing = _REQUIRED_FIELDS - set(context)
    if missing:
        raise _invalid(f"missing fields: {sorted(missing)}")
    if context.get("schema_version") != _SCHEMA_VERSION:
        raise _invalid("schema_version is unsupported")
    if context.get("request_hash") != expected_request_hash:
        raise _invalid("request_hash does not match the request descriptor")
    _hash(context, "request_hash")
    bundle_id = _required_string(context, "bundle_id")
    if not bundle_id.startswith("mdbv3-sha256-") or not _HASH_RE.fullmatch(
        bundle_id.removeprefix("mdbv3-sha256-")
    ):
        raise _invalid("bundle_id is not a sealed bundle identity")
    for field in (
        "bundle_content_hash", "coverage_facts_hash", "roles_identity_hash",
        "planner_identity_hash",
    ):
        _hash(context, field)
    requested_start = _date(context, "requested_start")
    requested_end = _date(context, "requested_end")
    effective_start = _date(context, "effective_score_start")
    effective_end = _date(context, "effective_score_end")
    history_start = _date(context, "history_start")
    computation_start = _date(context, "computation_start")
    if requested_start > requested_end:
        raise _invalid("bounds requested_start is after requested_end")
    if not requested_start <= effective_start <= effective_end <= requested_end:
        raise _invalid("bounds effective score interval is outside requested interval")
    if history_start > requested_start:
        raise _invalid("bounds history_start is after requested_start")
    if context["mode"] not in {"cold_start", "prehistory"}:
        raise _invalid("mode is unsupported")
    expected_computation_start = (
        effective_start if context["mode"] == "cold_start" else history_start
    )
    if computation_start != expected_computation_start:
        raise _invalid("computation_start does not match mode")
    for field in ("removed_leading", "removed_trailing"):
        if not isinstance(context[field], list) or any(
            not isinstance(entry, dict) for entry in context[field]
        ):
            raise _invalid(f"{field} must be a list of removal records")
    batch_fields = (
        "batch_plan_hash", "common_effective_score_start",
        "common_effective_score_end", "candidate_proposed_score_start",
        "candidate_proposed_score_end",
    )
    if require_batch_plan:
        for field in batch_fields:
            if field not in context or context[field] is None:
                raise _invalid(f"{field} is required for a grouped batch")
        _hash(context, "batch_plan_hash")
        common_start = _date(context, "common_effective_score_start")
        common_end = _date(context, "common_effective_score_end")
        candidate_start = _date(context, "candidate_proposed_score_start")
        candidate_end = _date(context, "candidate_proposed_score_end")
        if not common_start <= common_end:
            raise _invalid("bounds common effective interval is inverted")
        if common_start != effective_start or common_end != effective_end:
            raise _invalid("bounds context does not use the batch common interval")
        if candidate_start > candidate_end:
            raise _invalid("bounds candidate proposed interval is inverted")
    else:
        for field in batch_fields:
            if field in context and context[field] is not None:
                if field == "batch_plan_hash":
                    _hash(context, field)
                else:
                    _date(context, field)
    return context
