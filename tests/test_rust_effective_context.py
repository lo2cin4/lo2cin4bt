from __future__ import annotations

import copy

import pytest

from backtester.RustEffectiveContext_backtester import (
    RustEffectiveContextCompatibilityError,
    validate_effective_scoring_context,
)


def _candidate() -> dict:
    return {
        "candidate_id": "strategy:parameter_matrix:short_10",
        "execution_identity": {
            "candidate_id": "strategy:parameter_matrix:short_10",
            "engine_request_hash": "a" * 64,
        },
        "effective_scoring_context.v1": {
            "schema_version": "effective_scoring_context.v1",
            "request_hash": "a" * 64,
            "bundle_id": "mdbv3-sha256-" + "b" * 64,
            "bundle_content_hash": "c" * 64,
            "coverage_facts_hash": "d" * 64,
            "roles_identity_hash": "e" * 64,
            "planner_identity_hash": "f" * 64,
            "requested_start": "2024-03-08",
            "requested_end": "2024-07-08",
            "effective_score_start": "2024-03-11",
            "effective_score_end": "2024-07-05",
            "history_start": "2024-03-01",
            "mode": "cold_start",
            "computation_start": "2024-03-11",
            "removed_leading": [],
            "removed_trailing": [],
            "batch_plan_hash": "1" * 64,
            "common_effective_score_start": "2024-03-11",
            "common_effective_score_end": "2024-07-05",
            "candidate_proposed_score_start": "2024-03-08",
            "candidate_proposed_score_end": "2024-07-08",
        },
    }


def test_effective_context_uses_existing_descriptor_for_candidate_identity() -> None:
    context = validate_effective_scoring_context(
        _candidate(),
        expected_request_hash="a" * 64,
        expected_candidate_id="strategy:parameter_matrix:short_10",
        require_batch_plan=True,
    )
    assert context["schema_version"] == "effective_scoring_context.v1"
    assert "candidate_id" not in context


@pytest.mark.parametrize(
    "mutate, message",
    [
        (lambda item: item.pop("effective_scoring_context.v1"), "missing"),
        (
            lambda item: item["effective_scoring_context.v1"].update(
                {"schema_version": "wrong.v1"}
            ),
            "schema_version",
        ),
        (
            lambda item: item["effective_scoring_context.v1"].update(
                {"request_hash": "0" * 64}
            ),
            "request_hash",
        ),
        (
            lambda item: item["effective_scoring_context.v1"].update(
                {"effective_score_start": "2024-07-06"}
            ),
            "bounds",
        ),
        (
            lambda item: item["effective_scoring_context.v1"].update(
                {"batch_plan_hash": None}
            ),
            "batch_plan_hash",
        ),
    ],
)
def test_effective_context_rejects_missing_or_forged_supported_metadata(
    mutate, message: str
) -> None:
    item = copy.deepcopy(_candidate())
    mutate(item)
    with pytest.raises(RustEffectiveContextCompatibilityError, match=message):
        validate_effective_scoring_context(
            item,
            expected_request_hash="a" * 64,
            expected_candidate_id="strategy:parameter_matrix:short_10",
            require_batch_plan=True,
        )
