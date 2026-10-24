import json
from types import SimpleNamespace

import pytest
from fastapi.testclient import TestClient

from app.api.app import create_app
from app.api.service import AppAPIService
from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.candidate_detail_contract import CandidateDetailContractError
from app.api.backtest_detail_contract import BacktestDetailUnavailableError
from app.runtime.registry import AppRegistry


@pytest.fixture
def route_case(tmp_path, monkeypatch):
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    index = snapshot / "backtest_result_index.json"
    rows = [
        {
            "backtest_id": "arbitrary:parameter_matrix:candidate",
            "result_type": "usdt_perpetual",
        }
    ]
    index.write_text(json.dumps({"backtests": rows}))
    api = object.__new__(AppAPIService)
    api.registry = AppRegistry(tmp_path)
    api.product_root = tmp_path

    def paths(run):
        if run != "run":
            raise FileNotFoundError("run not found")
        return {"snapshot_dir": snapshot}

    api.registry.resolve_run_paths = paths
    canonical = []

    def canonicalize(run, candidate):
        canonical.append((run, candidate))
        return rows[0]["backtest_id"] if candidate == "legacy" else candidate

    api._canonical_backtest_id = canonicalize
    metadata = {
        "schema_version": "shared_matrix_artifact_metadata.v2",
        "index_path": "verified-index",
    }
    api.payloads = SimpleNamespace(
        load_committed_candidate_index_metadata=lambda run: metadata
    )
    state = SimpleNamespace(
        calls=[],
        rows=rows,
        index=index,
        error=None,
        response={
            "schema_version": "market_price_reference.v1",
            "run_id": "run",
            "candidate_id": "arbitrary:parameter_matrix:candidate",
            "valuation_source_hash": "a" * 64,
            "reference_source_hash": "b" * 64,
            "tradable": False,
            "base": 100,
            "available": True,
        },
        canonical=canonical,
        metadata=metadata,
    )

    def report(*args, **kwargs):
        state.calls.append((args, kwargs))
        if state.error:
            raise state.error
        return state.response

    api.perpetual_detail_contract = SimpleNamespace(load_market_price_reference=report)
    monkeypatch.setattr("app.api.app.AppAPIService", lambda root, **kwargs: api)
    state.client = TestClient(create_app(tmp_path), base_url="http://127.0.0.1")
    state.get = lambda run="run", candidate="legacy": state.client.get(
        f"/api/app/backtests/{run}/{candidate}/market-price-reference"
    )
    return state


def test_lazy_route_forwards_only_canonical_candidate_and_metadata(route_case):
    r = route_case
    assert not r.calls
    assert r.get().status_code == 200
    assert r.canonical == [("run", "legacy")]
    assert r.calls == [
        (("run", "arbitrary:parameter_matrix:candidate"), {"metadata": r.metadata})
    ]
    response = r.get(candidate="arbitrary:parameter_matrix:candidate")
    assert response.status_code == 200 and response.json() == r.response
    assert response.json()["base"] == 100 and response.json()["tradable"] is False
    assert response.json()["valuation_source_hash"] == "a" * 64
    assert response.json()["reference_source_hash"] == "b" * 64
    assert r.calls[-1][0] == ("run", "arbitrary:parameter_matrix:candidate")


@pytest.mark.parametrize(
    "error,code",
    [
        (CashFinancialDetailError("artifact_hash", "changed bytes"), "artifact_hash"),
        (
            CandidateDetailContractError("summary_mismatch", "saved summary differs"),
            "summary_mismatch",
        ),
        (
            BacktestDetailUnavailableError.for_contract(
                "detail_unavailable", "not available"
            ),
            "detail_unavailable",
        ),
    ],
)
def test_contract_failures_remain_typed_409(route_case, error, code):
    r = route_case
    r.error = error
    response = r.get()
    assert response.status_code == 409 and response.json()["error"]["code"] == code


@pytest.mark.parametrize(
    "reason",
    [
        "summary_only_replay_required",
        "benchmark_not_configured",
        "sealed_reference_missing",
    ],
)
def test_unavailable_is_200_without_fabricated_curve(route_case, reason):
    r = route_case
    r.response = {
        "schema_version": "market_price_reference.v1",
        "available": False,
        "reason": reason,
        "tradable": False,
        "base": 100,
        "display_points": [],
    }
    response = r.get()
    assert response.status_code == 200 and response.json() == r.response


def test_missing_run_or_candidate_and_wrong_type_are_explicit(route_case):
    r = route_case
    assert r.get(run="absent").status_code == 404
    assert r.get(candidate="missing").status_code == 409
    r.rows[0]["result_type"] = "cash_spot"
    r.index.write_text(json.dumps({"backtests": r.rows}))
    assert r.get().status_code == 409 and not r.calls
