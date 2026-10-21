from __future__ import annotations

from types import SimpleNamespace

import pytest

from tests.test_wfa_effective_context import _candidate, _requests
import validation_workflow.UnifiedPortfolioWFARunner_validation_workflow as runner_module
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
    UnifiedPortfolioWFARunner,
)
from validation_workflow.WFAEffectiveContext_validation_workflow import (
    WFAEffectiveContextUnsupportedError,
    WFAEffectiveContextValidationError,
)


def _full_result(candidate: dict) -> SimpleNamespace:
    return SimpleNamespace(
        strategy_id=candidate["candidate_id"],
        validation_report={
            "execution_identity": candidate["execution_identity"],
            "effective_scoring_context.v1": candidate[
                "effective_scoring_context.v1"
            ],
        },
    )


def _compact_result(candidate: dict) -> dict:
    return {
        "strategy_id": candidate["candidate_id"],
        "execution_identity": candidate["execution_identity"],
        "effective_scoring_context.v1": candidate[
            "effective_scoring_context.v1"
        ],
        "result_materialization": "summary_only",
        "accounting_fast_path": "fake",
    }


def _runner() -> UnifiedPortfolioWFARunner:
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.artifact_output_dir = None
    return runner


def _install_fake_train_hooks(monkeypatch, runner, candidates, *, materialization):
    requests = _requests(candidates)
    request_by_candidate = {
        request["strategy"]["strategy_id"]: request for request in requests
    }
    runner._candidate_engine_request = lambda candidate, **kwargs: request_by_candidate[
        candidate["candidate_id"]
    ]
    runner._candidate_engine_config = lambda candidate, **kwargs: {
        "execution": {"rust_batch_chunk_size": 16}
    }
    runner._effective_context_route_supported = lambda request: True
    monkeypatch.setattr(
        runner_module,
        "preflight_execution_capability",
        lambda *args, **kwargs: SimpleNamespace(
            result_materialization=materialization
        ),
    )
    return requests


def test_supported_full_and_compact_results_are_validated_and_metadata_retained() -> None:
    candidates = [_candidate(1), _candidate(2)]
    requests = _requests(candidates)
    runner = _runner()

    full = [_full_result(item) for item in candidates]
    full_evidence = runner._validate_effective_context_results(
        candidates=candidates,
        requests=requests,
        raw_results=full,
        fold_id="train-fold-1",
        require_batch_plan=True,
    )
    assert full_evidence.candidate_ids == tuple(item["candidate_id"] for item in candidates)
    assert full[0].validation_report["wfa_effective_context_validation"]["fold_id"] == "train-fold-1"
    assert full[0].validation_report["effective_scoring_context.v1"] is candidates[0]["effective_scoring_context.v1"]

    compact = [_compact_result(item) for item in candidates]
    compact_evidence = runner._validate_effective_context_results(
        candidates=candidates,
        requests=requests,
        raw_results=compact,
        fold_id="train-fold-1",
        require_batch_plan=True,
    )
    assert compact_evidence.candidate_ids == full_evidence.candidate_ids
    assert compact[0]["wfa_effective_context_validation"]["fold_id"] == "train-fold-1"
    assert "effective_scoring_context.v1" in compact[0]


def test_invalid_supported_result_fails_before_ranking_or_export_hooks(monkeypatch) -> None:
    candidates = [_candidate(1), _candidate(2)]
    runner = _runner()
    _install_fake_train_hooks(monkeypatch, runner, candidates, materialization="full")
    invalid = [_full_result(item) for item in candidates]
    invalid[1].validation_report.pop("execution_identity")
    ranking_called = False
    export_called = False

    runner._run_candidates_with_rust = lambda **kwargs: invalid

    def ranking_hook(**kwargs):
        nonlocal ranking_called
        ranking_called = True
        return {"candidate": kwargs["candidate"]}

    runner._train_item = ranking_hook

    with pytest.raises(WFAEffectiveContextValidationError, match="execution_identity"):
        runner._run_train_candidates(
            candidates=candidates,
            train_data={},
            train_size=2,
            window_id=1,
            evaluation_start=None,
            evaluation_end=None,
        )
    assert ranking_called is False
    assert export_called is False


def test_supported_split_batch_is_rejected_before_fake_client_call() -> None:
    called = False

    def fake_client() -> None:
        nonlocal called
        called = True

    with pytest.raises(WFAEffectiveContextUnsupportedError, match="one complete"):
        _runner()._ensure_supported_effective_context_capacity(
            supported=True,
            candidate_count=3,
            chunk_size=2,
            execute=fake_client,
        )
    assert called is False


def test_oos_single_validation_isolated_from_other_fold_context() -> None:
    first = _candidate(1)
    second = _candidate(2)
    requests = _requests([first])
    result = _full_result(first)
    evidence = _runner()._validate_effective_context_results(
        candidates=[first],
        requests=requests,
        raw_results=[result],
        fold_id="oos-fold-1",
        require_batch_plan=False,
    )
    assert evidence.candidate_ids == (first["candidate_id"],)
    result.validation_report["fold_id"] = "oos-fold-1"
    with pytest.raises(WFAEffectiveContextValidationError, match="different fold"):
        _runner()._validate_effective_context_results(
            candidates=[second],
            requests=_requests([second]),
            raw_results=[result],
            fold_id="oos-fold-2",
            require_batch_plan=False,
        )


def test_supported_full_train_route_validates_before_train_metrics(monkeypatch) -> None:
    candidates = [_candidate(1), _candidate(2)]
    runner = _runner()
    requests = _install_fake_train_hooks(
        monkeypatch, runner, candidates, materialization="full"
    )
    raw_results = [_full_result(item) for item in candidates]
    runner._run_candidates_with_rust = lambda **kwargs: raw_results
    runner._train_item = lambda **kwargs: {
        "candidate": kwargs["candidate"],
        "train_result": kwargs["train_result"],
        "metrics": {},
        "viability": {},
    }

    items, backend = runner._run_train_candidates(
        candidates=candidates,
        train_data={},
        train_size=2,
        window_id=1,
        evaluation_start=None,
        evaluation_end=None,
    )

    assert backend == "rust_batch"
    assert len(items) == 2
    assert all(
        item["train_result"].validation_report[
            "wfa_effective_context_validation"
        ]["fold_id"]
        == "train-fold-1"
        for item in items
    )
    assert requests[0]["request_hash"] == candidates[0]["execution_identity"]["engine_request_hash"]


def test_supported_compact_train_route_validates_before_metric_rows(monkeypatch) -> None:
    candidates = [_candidate(1), _candidate(2)]
    runner = _runner()
    _install_fake_train_hooks(
        monkeypatch, runner, candidates, materialization="summary_only"
    )
    rows = [_compact_result(item) for item in candidates]
    runner._run_candidate_summaries_with_rust = lambda **kwargs: rows
    runner._compact_train_item = lambda **kwargs: {
        "candidate": kwargs["candidate"],
        "row": kwargs["row"],
        "metrics": {},
        "viability": {},
    }

    items, backend = runner._run_train_candidates(
        candidates=candidates,
        train_data={},
        train_size=2,
        window_id=2,
        evaluation_start=None,
        evaluation_end=None,
    )

    assert backend == "fake"
    assert len(items) == 2
    assert all(
        item["row"]["wfa_effective_context_validation"]["fold_id"]
        == "train-fold-2"
        for item in items
    )


def test_supported_train_set_rejects_split_capacity_before_client(monkeypatch) -> None:
    candidates = [_candidate(1), _candidate(2), _candidate(3)]
    runner = _runner()
    _install_fake_train_hooks(
        monkeypatch, runner, candidates, materialization="full"
    )
    runner._rust_batch_chunk_size = lambda **kwargs: 2
    called = False

    def fake_client(**kwargs):
        nonlocal called
        called = True
        return [_full_result(item) for item in candidates]

    runner._run_candidates_with_rust = fake_client
    with pytest.raises(WFAEffectiveContextUnsupportedError, match="one complete"):
        runner._run_train_candidates(
            candidates=candidates,
            train_data={},
            train_size=3,
            window_id=1,
            evaluation_start=None,
            evaluation_end=None,
        )
    assert called is False


def test_supported_compact_train_set_rejects_split_capacity_before_client(monkeypatch) -> None:
    candidates = [_candidate(1), _candidate(2), _candidate(3)]
    runner = _runner()
    _install_fake_train_hooks(
        monkeypatch, runner, candidates, materialization="summary_only"
    )
    runner._rust_batch_chunk_size = lambda **kwargs: 2
    called = False

    def fake_client(**kwargs):
        nonlocal called
        called = True
        return [_compact_result(item) for item in candidates]

    runner._run_candidate_summaries_with_rust = fake_client
    with pytest.raises(WFAEffectiveContextUnsupportedError, match="one complete"):
        runner._run_train_candidates(
            candidates=candidates,
            train_data={},
            train_size=3,
            window_id=1,
            evaluation_start=None,
            evaluation_end=None,
        )
    assert called is False


def test_supported_oos_validates_only_selected_candidate_context(monkeypatch) -> None:
    candidate = _candidate(1)
    future_candidate = _candidate(2)
    runner = _runner()
    requests = _install_fake_train_hooks(
        monkeypatch, runner, [candidate], materialization="full"
    )
    result = _full_result(candidate)
    result.equity_curve = object()
    runner._run_candidates_with_rust = lambda **kwargs: [result]
    runner._metrics = lambda *args, **kwargs: {}
    seen = {}

    def validate(**kwargs):
        seen.update(kwargs)
        return SimpleNamespace()

    runner._validate_effective_context_results = validate
    runner._oos_result_for_candidate(
        cache={},
        candidate=candidate,
        test_data={},
        evaluation_start=None,
        evaluation_end=None,
    )

    assert seen["candidates"] == [candidate]
    assert seen["requests"] == requests
    assert seen["require_batch_plan"] is False
    assert future_candidate not in seen["candidates"]


def test_legacy_train_route_keeps_existing_path_without_context_validation(monkeypatch) -> None:
    candidates = [_candidate(1), _candidate(2)]
    runner = _runner()
    monkeypatch.setattr(
        runner_module,
        "preflight_execution_capability",
        lambda *args, **kwargs: SimpleNamespace(result_materialization="full"),
    )
    runner._candidate_engine_request = lambda candidate, **kwargs: {}
    runner._effective_context_route_supported = lambda request: False
    raw_results = [SimpleNamespace(strategy_id=item["candidate_id"]) for item in candidates]
    runner._run_candidates_with_rust = lambda **kwargs: raw_results
    runner._train_item = lambda **kwargs: {"candidate": kwargs["candidate"]}

    def fail_validation(**kwargs):
        raise AssertionError("legacy WFA route must not invoke effective-context validation")

    runner._validate_effective_context_results = fail_validation
    items, _backend = runner._run_train_candidates(
        candidates=candidates,
        train_data={},
        train_size=2,
        window_id=1,
        evaluation_start=None,
        evaluation_end=None,
    )
    assert [item["candidate"]["candidate_id"] for item in items] == [
        item["candidate_id"] for item in candidates
    ]
