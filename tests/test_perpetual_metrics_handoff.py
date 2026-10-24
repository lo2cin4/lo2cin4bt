"""Transport tests, not a financial oracle; native source proof is separate."""

import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from autorunner.MetricsRunner_autorunner import MetricsRunnerAutorunner
from metricstracker import MetricsArtifactWriter_metricstracker as writer


@pytest.fixture
def handoff(tmp_path, monkeypatch):
    source = tmp_path / "perpetual_transport" / "execution_equity_curve.parquet"
    source.parent.mkdir()
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Backtest_id": "generic_candidate",
                    "Time": "2025-01-01T00:00:00Z",
                    "Equity_value": 1.0,
                }
            ]
        ),
        source,
    )
    result = {
        "run_id": "transport",
        "candidate_id": "generic_candidate",
        "artifacts": {"execution_equity_curve": {"path": str(source)}},
        "summary": {
            "actual_fills": 2,
            "performance": {
                "Total_return": 0.25,
                "periods_per_year": 365,
                "risk_free_rate_annual": 0.04,
                "valuation_projection": "last_account_equity_per_source_session_with_opening_cash_anchor.v1",
            },
        },
    }
    report = {"result_hash": "a" * 64}
    bundle = {
        "result_hashes": ["a" * 64],
        "candidates": [
            {
                "strategy_id": "generic_candidate",
                "run_validation": {"result_validation": report},
            }
        ],
        "bundle_paths": {"execution_equity_curve": str(source)},
    }
    proof = []

    def validate(r, v, root):
        proof.append((r, v, root))
        return r["candidate_id"], {}

    monkeypatch.setattr(
        "backtester.PerpetualResult_backtester.publication_artifacts", validate
    )
    return result, report, bundle, source, proof


def export(handoff, **kwargs):
    result, report, bundle, _, _ = handoff
    return writer.export_perpetual_metrics_artifacts(
        result,
        report,
        bundle,
        time_unit=kwargs.get("time_unit", 365),
        risk_free_rate=0.04,
        benchmark_parquet_path=kwargs.get("benchmark"),
    )


def test_metrics_handoff_preserves_native_bytes_and_values(handoff):
    result, report, _, source, proof = handoff
    paths = export(handoff)
    from pathlib import Path

    assert Path(paths["parquet_path"]).read_bytes() == source.read_bytes()
    row = json.loads(Path(paths["metadata_path"]).read_text())[0]
    assert row["Perpetual_performance"] == result["summary"]["performance"]
    assert row["Total_return"] == result["summary"]["performance"]["Total_return"]
    assert row["Trade_count"] is None and row["Fill_count"] == 2
    assert row["result_type"] == "usdt_perpetual"
    assert (
        "Annualization" not in row
    )  # Never impersonate the legacy kernel's time basis.
    assert row["Native_result_hash"] == report["result_hash"]
    assert len(proof) == 1
    with pytest.raises(FileExistsError):
        export(handoff)


@pytest.mark.parametrize(
    "change", ["periods", "hash", "candidate", "source", "disabled"]
)
def test_metrics_handoff_rejects_mismatched_context_before_writes(handoff, change):
    result, _, bundle, source, _ = handoff
    kwargs = {}
    if change == "periods":
        kwargs["time_unit"] = 252
    if change == "hash":
        bundle["result_hashes"] = ["b" * 64]
    if change == "candidate":
        bundle["candidates"][0]["strategy_id"] = "other"
    if change == "source":
        bundle["bundle_paths"]["execution_equity_curve"] = str(
            source.parent / "other.parquet"
        )
    if change == "disabled":
        result["summary"]["performance"] = None
    with pytest.raises(ValueError, match="perpetual_metrics"):
        export(handoff, **kwargs)
    assert not (source.parent.parent / "metricstracker").exists()


def test_optional_benchmark_preserves_strategy_and_declares_unavailable(handoff):
    result, report, _, source, _ = handoff
    paths = export(handoff, benchmark="unsupported-reference.parquet")
    row = json.loads(Path(paths["metadata_path"]).read_text())[0]
    assert Path(paths["parquet_path"]).read_bytes() == source.read_bytes()
    assert row["Perpetual_performance"] == result["summary"]["performance"]
    assert row["Native_result_hash"] == report["result_hash"]
    assert row["Benchmark_available"] is False
    assert (
        row["Benchmark_unavailable_reason"]
        == "independent_benchmark_projection_not_supported"
    )
    assert not any(key in row for key in ("Benchmark_return", "Benchmark_curve"))


def test_original_metrics_runner_dispatches_typed_perpetual_result(
    handoff, monkeypatch
):
    result, report, bundle, source, _ = handoff
    runner = MetricsRunnerAutorunner()
    monkeypatch.setattr(runner, "_load_validated_canonical_bundle", lambda _: bundle)
    monkeypatch.setattr(runner, "_benchmark_context", lambda _: (None, None))
    monkeypatch.setattr(
        runner,
        "_process_single_file",
        lambda **_: pytest.fail("legacy metrics recomputation"),
    )
    response = runner.run(
        {
            "result_type": "usdt_perpetual",
            "perpetual_backtest_result": result,
            "perpetual_result_validation": report,
            "validated_canonical_bundle_path": str(
                source.parent / "canonical_result_bundle.json"
            ),
        },
        {"enable_metrics_analysis": True, "time_unit": 365, "risk_free_rate": 0.04},
    )
    assert response["success"] == 1 and response["failed"] == 0 and response["executed"]
    assert response["result_type"] == "usdt_perpetual"
    assert len(response["tasks"]) == 1
    assert response["tasks"][0]["metadata_path"]


@pytest.mark.skipif(os.name != "nt", reason="Windows managed path regression")
def test_original_chart_projection_accepts_long_managed_paths(tmp_path, monkeypatch):
    from app.runtime.runtime import AppRuntimeService
    from runtime_contracts.windows_path_io import io_path

    root = tmp_path
    while len(str(root)) < 290:
        root /= "managed_artifact_component"
    root /= "metricstracker"
    Path(io_path(root)).mkdir(parents=True)
    table_path = root / "transport_metrics.parquet"
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "Backtest_id": "generic_candidate",
                    "Time": "2025-01-01T00:00:00Z",
                    "Equity_value": 1.0,
                }
            ]
        ),
        io_path(table_path),
    )
    canonical = root.parent / "canonical_result_bundle.json"
    with open(io_path(canonical), "x", encoding="utf-8") as stream:
        json.dump(
            {
                "schema_version": "canonical_result_bundle.v1",
                "validation": {"status": "valid"},
                "result_hashes": ["a" * 64],
            },
            stream,
        )

    def project(payload, **_):
        assert payload["series"][0]["y"] == [1.0]
        return {"schema_version": "plot_bundle.v1", **payload}

    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_plot_bundle_via_cli", project
    )
    runtime = AppRuntimeService(tmp_path / "app")
    assert (
        len(
            runtime._write_backtest_chart_payloads(
                "long_projection", [table_path, canonical]
            )
        )
        == 1
    )
