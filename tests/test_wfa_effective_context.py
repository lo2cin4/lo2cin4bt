from __future__ import annotations

import copy

import pytest

from validation_workflow.WFAEffectiveContext_validation_workflow import (
    WFAEffectiveContextValidationError,
    validate_wfa_fold_effective_contexts,
)


def _context(*, request_hash: str, mode: str = "cold_start", start: str = "2024-03-11") -> dict:
    computation_start = start if mode == "cold_start" else "2024-03-01"
    return {
        "schema_version": "effective_scoring_context.v1",
        "request_hash": request_hash,
        "bundle_id": "mdbv3-sha256-" + "b" * 64,
        "bundle_content_hash": "c" * 64,
        "coverage_facts_hash": "d" * 64,
        "roles_identity_hash": "e" * 64,
        "planner_identity_hash": "f" * 64,
        "requested_start": "2024-03-08",
        "requested_end": "2024-07-08",
        "effective_score_start": start,
        "effective_score_end": "2024-07-05",
        "history_start": "2024-03-01",
        "mode": mode,
        "computation_start": computation_start,
        "removed_leading": [],
        "removed_trailing": [],
        "batch_plan_hash": "1" * 64,
        "common_effective_score_start": start,
        "common_effective_score_end": "2024-07-05",
        "candidate_proposed_score_start": "2024-03-08",
        "candidate_proposed_score_end": "2024-07-08",
    }


def _candidate(index: int, *, mode: str = "cold_start") -> dict:
    request_hash = f"{index:064x}"
    candidate_id = f"strategy:parameter_matrix:candidate_{index}"
    return {
        "candidate_id": candidate_id,
        "execution_identity": {
            "candidate_id": candidate_id,
            "engine_request_hash": request_hash,
            "market_data_bundle_content_hash": "c" * 64,
            "bar_time_contract_hash": "a" * 64,
            "stream_graph_hash": "b" * 64,
            "execution_stream_id": "execution_1d",
            "decision_stream_id": "decision_1d",
        },
        "effective_scoring_context.v1": _context(
            request_hash=request_hash, mode=mode
        ),
        "score_grid": {"score_start": 0, "score_end": 1, "step": 1},
    }


def _requests(candidates: list[dict]) -> list[dict]:
    return [
        {
            "request_hash": item["execution_identity"]["engine_request_hash"],
            "strategy": {"strategy_id": item["candidate_id"]},
        }
        for item in candidates
    ]


def test_validates_one_fold_without_mutating_candidates_or_requests() -> None:
    candidates = [_candidate(1), _candidate(2)]
    requests = _requests(candidates)
    original_candidates = copy.deepcopy(candidates)
    original_requests = copy.deepcopy(requests)

    result = validate_wfa_fold_effective_contexts(
        candidates,
        fold_id="fold-1",
        expected_requests=requests,
        expected_candidate_order=[item["candidate_id"] for item in candidates],
        expected_score_grid=candidates[0]["score_grid"],
    )

    assert result.fold_id == "fold-1"
    assert result.candidate_ids == tuple(item["candidate_id"] for item in candidates)
    assert result.request_hashes == tuple(
        item["execution_identity"]["engine_request_hash"] for item in candidates
    )
    assert result.observation_status == "verified"
    assert candidates == original_candidates
    assert requests == original_requests


def test_rejects_forged_or_incomplete_execution_identity() -> None:
    candidates = [_candidate(1), _candidate(2)]
    candidates[1]["execution_identity"].pop("stream_graph_hash")
    with pytest.raises(WFAEffectiveContextValidationError, match="execution_identity"):
        validate_wfa_fold_effective_contexts(
            candidates, fold_id="fold-1", expected_requests=_requests(candidates)
        )

    candidates = [_candidate(1), _candidate(2)]
    candidates[0]["execution_identity"]["market_data_bundle_content_hash"] = "0" * 64
    with pytest.raises(WFAEffectiveContextValidationError, match="bundle hash"):
        validate_wfa_fold_effective_contexts(
            candidates, fold_id="fold-1", expected_requests=_requests(candidates)
        )


def test_rejects_order_hash_and_common_score_bounds_mismatch() -> None:
    candidates = [_candidate(1), _candidate(2)]
    with pytest.raises(WFAEffectiveContextValidationError, match="candidate order"):
        validate_wfa_fold_effective_contexts(
            candidates,
            fold_id="fold-1",
            expected_requests=_requests(candidates),
            expected_candidate_order=[candidates[1]["candidate_id"], candidates[0]["candidate_id"]],
        )

    candidates = [_candidate(1), _candidate(2)]
    candidates[1]["effective_scoring_context.v1"]["effective_score_end"] = "2024-07-04"
    candidates[1]["effective_scoring_context.v1"]["common_effective_score_end"] = "2024-07-04"
    with pytest.raises(WFAEffectiveContextValidationError, match="common effective"):
        validate_wfa_fold_effective_contexts(
            candidates, fold_id="fold-1", expected_requests=_requests(candidates)
        )


def test_cold_and_prehistory_computation_starts_follow_rust_schema() -> None:
    cold = [_candidate(1), _candidate(2)]
    result = validate_wfa_fold_effective_contexts(
        cold, fold_id="fold-cold", expected_requests=_requests(cold)
    )
    assert result.context_mode == "cold_start"

    prehistory = [_candidate(1, mode="prehistory"), _candidate(2, mode="prehistory")]
    result = validate_wfa_fold_effective_contexts(
        prehistory, fold_id="fold-prehistory", expected_requests=_requests(prehistory)
    )
    assert result.context_mode == "prehistory"
    prehistory[1]["effective_scoring_context.v1"]["computation_start"] = "2024-03-11"
    with pytest.raises(WFAEffectiveContextValidationError, match="computation_start"):
        validate_wfa_fold_effective_contexts(
            prehistory, fold_id="fold-prehistory", expected_requests=_requests(prehistory)
        )


def test_mixed_cold_and_prehistory_candidates_keep_local_history_unioned_grid() -> None:
    candidates = [_candidate(1, mode="cold_start"), _candidate(2, mode="prehistory")]
    candidates[0]["projection_admission"] = {
        "strict_coverage_status": "unverified_expectations"
    }
    result = validate_wfa_fold_effective_contexts(
        candidates, fold_id="fold-mixed", expected_requests=_requests(candidates)
    )
    assert result.context_mode == "mixed"
    assert result.common_score_grid == ("2024-03-11", "2024-07-05")
    assert result.observation_status == "unverified"
    assert "projection_expectations" in result.unverified_observations


def test_missing_observation_grid_remains_unverified_not_rejected() -> None:
    candidates = [_candidate(1), _candidate(2)]
    candidates[1].pop("score_grid")
    result = validate_wfa_fold_effective_contexts(
        candidates,
        fold_id="fold-1",
        expected_requests=_requests(candidates),
        expected_score_grid=None,
    )
    assert result.observation_status == "unverified"
    assert "score_grid" in result.unverified_observations


def test_one_fold_adapter_does_not_silently_union_different_folds() -> None:
    candidates = [_candidate(1), _candidate(2)]
    candidates[1]["fold_id"] = "fold-2"
    with pytest.raises(WFAEffectiveContextValidationError, match="fold"):
        validate_wfa_fold_effective_contexts(
            candidates, fold_id="fold-1", expected_requests=_requests(candidates)
        )



def test_independent_native_plans_require_the_same_roles_and_scoring_bounds() -> None:
    candidates = [_candidate(1), _candidate(2)]
    for index, candidate in enumerate(candidates):
        context = candidate["effective_scoring_context.v1"]
        context.update(dict.fromkeys((
            "batch_plan_hash", "common_effective_score_start", "common_effective_score_end",
            "candidate_proposed_score_start", "candidate_proposed_score_end",
        )))
        context["planner_identity_hash"] = str(index + 3) * 64
        context["roles_identity_hash"] = str(index + 5) * 64
        candidate["projection_admission"] = {
            **context, "proposed_projection_start": context["effective_score_start"],
            "proposed_projection_end": context["effective_score_end"],
        }
    options = dict(fold_id="cash-fold", expected_requests=_requests(candidates), require_batch_plan=False)
    with pytest.raises(WFAEffectiveContextValidationError, match="common effective"):
        validate_wfa_fold_effective_contexts(candidates, **options)
    result = validate_wfa_fold_effective_contexts(candidates, independently_planned=True, **options)
    assert result.common_score_grid == ("2024-03-11", "2024-07-05")
    assert result.observation_status == "verified"
    candidates[1]["effective_scoring_context.v1"]["roles_identity_hash"] = "8" * 64
    with pytest.raises(WFAEffectiveContextValidationError, match="projection proof"):
        validate_wfa_fold_effective_contexts(candidates, independently_planned=True, **options)
    candidates[1]["projection_admission"]["roles_identity_hash"] = "8" * 64
    candidates[1]["execution_identity"]["stream_graph_hash"] = "9" * 64
    with pytest.raises(WFAEffectiveContextValidationError, match="common effective"):
        validate_wfa_fold_effective_contexts(candidates, independently_planned=True, **options)
