from __future__ import annotations

import copy
from types import SimpleNamespace

import pytest

import backtester.UnifiedBacktestRunner_backtester as runner_module
from backtester.RustEffectiveContext_backtester import RustEffectiveContextCompatibilityError
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from tests.test_wfa_effective_context import _candidate, _requests


class _ManifestBundle:
    def read_manifest(self) -> dict:
        return {}


def _runner(monkeypatch: pytest.MonkeyPatch) -> UnifiedBacktestRunnerBacktester:
    runner = object.__new__(UnifiedBacktestRunnerBacktester)
    monkeypatch.setattr(
        runner_module,
        '_supports_rust_effective_context_route',
        lambda *_args, **_kwargs: True,
    )
    runner._capture_shared_artifact_metadata = lambda **_kwargs: None
    runner._build_multi_asset_rust_direct_bundle_outputs = (
        lambda **_kwargs: ([SimpleNamespace()], [{}], [])
    )
    return runner


def _variants(candidates: list[dict]) -> list[dict]:
    return [
        {
            'candidate_id': candidate['candidate_id'],
            'config': {'strategy_id': candidate['candidate_id']},
        }
        for candidate in candidates
    ]


def _wrapper(
    candidate: dict,
    *,
    wrapper_request_id: str = '',
    wrapper_candidate_id: str | None = None,
    include_context: bool = True,
) -> dict:
    item = copy.deepcopy(candidate)
    if not include_context:
        item.pop('effective_scoring_context.v1', None)
    return {
        'request_id': wrapper_request_id,
        'strategy_id': wrapper_candidate_id or candidate['candidate_id'],
        'result': {
            'artifact_bundle': {'schema_version': 'test-artifact-bundle.v1'},
            'results': [item],
        },
    }


def _materialize(
    runner: UnifiedBacktestRunnerBacktester,
    *,
    candidates: list[dict],
    requests: list[dict],
    wrappers: list[dict],
):
    return runner._materialize_sequential_engine_request_batch(
        batch={'results': wrappers},
        variants=_variants(candidates),
        requests=requests,
        engine_request={},
        market_data_bundle=_ManifestBundle(),
        symbols=['AAA'],
        cost_rate=0.0,
        run_id_base='resume-a-fail-closed',
        storage_run_id='resume-a-fail-closed',
        output_dir_raw=None,
        temporary_output=True,
    )


def test_sequential_wrapper_missing_context_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    candidate = _candidate(1)
    with pytest.raises(RustEffectiveContextCompatibilityError, match='effective'):
        _materialize(
            _runner(monkeypatch),
            candidates=[candidate],
            requests=_requests([candidate]),
            wrappers=[_wrapper(candidate, include_context=False)],
        )


@pytest.mark.parametrize(
    'kwargs',
    [
        {'wrapper_request_id': 'wrong-request'},
        {'wrapper_candidate_id': 'strategy:parameter_matrix:candidate_2'},
    ],
)
def test_sequential_wrapper_identity_mismatch_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
    kwargs: dict,
) -> None:
    candidate = _candidate(1)
    assert (
        _materialize(
            _runner(monkeypatch),
            candidates=[candidate],
            requests=_requests([candidate]),
            wrappers=[_wrapper(candidate, **kwargs)],
        )
        is None
    )


def test_sequential_wrapper_partial_fullset_fails_closed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    candidates = [_candidate(1), _candidate(2)]
    assert (
        _materialize(
            _runner(monkeypatch),
            candidates=candidates,
            requests=_requests(candidates),
            wrappers=[_wrapper(candidates[0])],
        )
        is None
    )
