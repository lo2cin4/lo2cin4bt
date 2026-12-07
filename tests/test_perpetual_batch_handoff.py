"""Transport/ownership tests; native financial validation is never replaced in production."""

import copy
import json
import pytest
import backtester.PerpetualResult_backtester as adapter


def test_summary_matrix_row_reads_native_terminal_nav_without_detail(tmp_path):
    result = {
        "candidate_id": "generic:parameter_matrix:n_20",
        "result_materialization": "summary_only",
        "detail_available": False,
        "artifacts": {},
        "summary": {
            "final_equity": 987.25,
            "performance": {"Total_return": -0.01275},
            "actual_fills": 2,
            "closed_trade_statistics_available": False,
        },
    }
    row = adapter.matrix_row(result, {"status": "valid"}, {})
    assert row["final_equity"] == 987.25
    assert row["total_return"] == -0.01275
    assert row["fill_count"] == 2
    assert row["detail_available"] is False
    assert row["result_materialization"] == "summary_only"


@pytest.mark.parametrize("bad_nav", [None, float("nan"), float("inf")])
def test_summary_matrix_row_rejects_missing_native_nav(bad_nav):
    result = {
        "candidate_id": "generic:parameter_matrix:n_20",
        "result_materialization": "summary_only",
        "detail_available": False,
        "artifacts": {},
        "summary": {"final_equity": bad_nav, "performance": {}, "actual_fills": 0},
    }
    with pytest.raises(ValueError, match="native final equity"):
        adapter.matrix_row(result, {}, {})


@pytest.mark.parametrize(
    "forbidden", [None, "period.sqlite", "perpetual_fills.parquet"]
)
def test_summary_saved_coverage_excludes_full_artifacts(tmp_path, forbidden):
    roles = (
        "execution_equity_curve",
        "perpetual_account_history",
        "perpetual_fills",
        "perpetual_valuation_series",
    )
    result = {
        "result_materialization": "summary_only",
        "detail_available": False,
        "artifacts": {},
        "table_row_counts": {role: 0 for role in roles},
        "locator_path": str(tmp_path / "candidate_detail_locator.json"),
    }
    (tmp_path / "perpetual_backtest_result.v1.json").write_text(json.dumps(result))
    report = {"table_row_counts": result["table_row_counts"]}
    if forbidden:
        (tmp_path / forbidden).write_bytes(b"forbidden retained detail")
        with pytest.raises(ValueError, match="forbidden Full artifacts"):
            adapter._verify_artifact_files(result, report, tmp_path)
    else:
        adapter._verify_artifact_files(result, report, tmp_path)
        report["table_row_counts"] = {}
        with pytest.raises(ValueError, match="coverage differs"):
            adapter._verify_artifact_files(result, report, tmp_path)


def fixture(tmp_path, monkeypatch):
    run = "matrix_transport"
    root = tmp_path / ("perpetual_batch_" + run)
    root.mkdir()
    requests = [
        {
            "strategy": {"strategy_id": f"config:parameter_matrix:n_{n}"},
            "request_id": f"request-{n}",
        }
        for n in (20, 50)
    ]
    refs = [
        {
            "execution_equity_curve": {
                "path": str(root / f"candidate-{n}.parquet"),
                "row_count": 2,
                "sha256": "sha256:" + str(n) * 32,
            }
        }
        for n in (20, 50)
    ]
    envelopes = [
        {
            "perpetual_backtest_result": {
                "candidate_id": r["strategy"]["strategy_id"],
                "run_id": f"{run}_candidate_{i:06}",
                "artifacts": refs[i],
            },
            "result_validation": {"transport_fixture": i},
        }
        for i, r in enumerate(requests)
    ]
    locator = {
        "schema_version": "candidate_detail_locator_manifest.v1",
        "run_id": run,
        "candidate_count": 2,
        "table_paths": {
            "execution_equity_curve": [
                ref["execution_equity_curve"]["path"] for ref in refs
            ]
        },
        "candidates": [
            {
                "candidate_id": r["strategy"]["strategy_id"],
                "candidate_index": i,
                "tables": copy.deepcopy(refs[i]),
            }
            for i, r in enumerate(requests)
        ],
    }
    path = root / "candidate_detail_locator.json"
    path.write_text(json.dumps(locator))
    response = {
        "schema_version": "perpetual_batch_execution.v1",
        "candidate_count": 2,
        "accounting_backend": "rust_perpetual_account",
        "result_table_kernel": "rust_arrow_parquet_bundle.v1",
        "results": envelopes,
        "artifact_bundle": {
            "schema_version": "shared_result_artifact_bundle.v1",
            "run_id": run,
            "candidate_count": 2,
            "locator_path": str(path),
        },
    }
    called = []

    def native(envelope, request, manifest, managed_root, run_id):
        called.append((request, managed_root, run_id))
        result = envelope["perpetual_backtest_result"]
        assert result["candidate_id"] == request["strategy"]["strategy_id"]
        assert result["run_id"] == run_id
        return (
            result,
            envelope["result_validation"],
            managed_root / ("perpetual_" + run_id),
        )

    monkeypatch.setattr("runtime_contracts.perpetual_result.validated_response", native)
    return run, root, requests, response, locator, path, called


def test_batch_handoff_validates_every_candidate_and_exact_native_owner(
    tmp_path, monkeypatch
):
    run, root, requests, response, locator, path, called = fixture(
        tmp_path, monkeypatch
    )
    results, reports, owned = adapter.validated_batch_response(
        response, requests, {}, tmp_path, run
    )
    assert len(results) == len(reports) == len(called) == 2
    assert owned == root
    assert [entry[1] for entry in called] == [root, root]
    assert [entry[2] for entry in called] == [
        run + "_candidate_000000",
        run + "_candidate_000001",
    ]
    assert path.exists()


@pytest.mark.parametrize(
    "mutation",
    [
        "count",
        "duplicate",
        "wrong_root",
        "child_identity",
        "locator_candidate",
        "locator_table",
        "locator_count",
        "locator_schema",
    ],
)
def test_batch_handoff_rejects_incomplete_or_forged_coverage(
    tmp_path, monkeypatch, mutation
):
    run, root, requests, response, locator, path, called = fixture(
        tmp_path, monkeypatch
    )
    if mutation == "count":
        response["candidate_count"] = 1
    elif mutation == "duplicate":
        requests[1] = copy.deepcopy(requests[0])
    elif mutation == "wrong_root":
        response["artifact_bundle"]["locator_path"] = str(tmp_path / "outside.json")
    elif mutation == "child_identity":
        response["results"][1]["perpetual_backtest_result"]["run_id"] = "alien"
    elif mutation == "locator_candidate":
        locator["candidates"][1]["candidate_id"] = "alien"
    elif mutation == "locator_table":
        locator["candidates"][1]["tables"]["execution_equity_curve"]["row_count"] = 3
    elif mutation == "locator_count":
        locator["candidate_count"] = 1
    else:
        locator["schema_version"] = "alien"
    path.write_text(json.dumps(locator))
    with pytest.raises((ValueError, AssertionError), match="perpetual|^$"):
        adapter.validated_batch_response(response, requests, {}, tmp_path, run)
