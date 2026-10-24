"""Overview transport and identity checks; actual native HTTP acceptance is separate."""

import copy
import json
import os
from pathlib import Path

import pytest

from app.api.metrics_contract_payload import MetricsContractPayloadService
from app.runtime.registry import AppRegistry


@pytest.fixture
def context(tmp_path, monkeypatch):
    service = MetricsContractPayloadService(AppRegistry(tmp_path))
    candidate = "generic:single_backtest:fixed"
    performance = {
        "Total_return": 0.125,
        "periods_per_year": 365,
        "risk_free_rate_annual": 0.04,
        "valuation_projection": "last_account_equity_per_source_session_with_opening_cash_anchor.v1",
    }
    row = {
        **performance,
        "Backtest_id": candidate,
        "result_type": "usdt_perpetual",
        "Metrics_kernel": "rust_perpetual_nav_performance.v1",
        "Native_result_hash": "a" * 64,
        "Perpetual_performance": copy.deepcopy(performance),
        "Fill_count": 2,
        "Trade_count": None,
        "Closed_trade_statistics_available": False,
    }
    canonical = {
        "candidates": [
            {
                "strategy_id": candidate,
                "run_validation": {"result_validation": {"result_hash": "a" * 64}},
            }
        ]
    }
    plot = {"source_hashes": ["a" * 64], "series": [{"series_id": candidate}]}
    metadata = {"index_path": "original_index"}
    monkeypatch.setattr(
        "app.api.payloads.AppPayloadService.load_committed_candidate_index_metadata",
        lambda self, run: metadata,
    )

    def summary(self, run, cand, *, metadata):
        assert cand == candidate and metadata["index_path"] == "original_index"
        return {
            "summary": {
                "performance": performance,
                "actual_fills": 2,
                "closed_trade_statistics_available": False,
            }
        }

    monkeypatch.setattr(
        "app.api.perpetual_detail_contract.PerpetualDetailContractService.load_summary",
        summary,
    )
    return service, row, canonical, plot


def test_native_overview_time_basis_is_explicit_and_values_are_unchanged(context):
    service, row, canonical, plot = context
    basis = service._perpetual_annualization("run", [row], canonical, plot)
    assert basis["schema_version"] == "perpetual_nav_annualization.v1"
    assert (
        basis["projection_policy"]
        == row["Perpetual_performance"]["valuation_projection"]
    )
    assert (
        MetricsContractPayloadService._annualization_contract(
            [{"Annualization": basis}]
        )
        == basis
    )
    projected = service._metric_row(row)
    assert projected["result_type"] == "usdt_perpetual"
    assert projected["total_return"] == 0.125 and projected["fill_count"] == 2
    assert (
        projected["trade_count"] is None
        and not projected["closed_trade_statistics_available"]
    )


@pytest.mark.parametrize(
    "field",
    [
        "flat_value",
        "native_value",
        "hash",
        "fills",
        "trade_count",
        "mixed",
        "plot_candidate",
    ],
)
def test_native_overview_rejects_context_changes(context, field):
    service, row, canonical, plot = context
    rows = [row]
    if field == "flat_value":
        row["Total_return"] = -777
    if field == "native_value":
        row["Perpetual_performance"]["Total_return"] = -777
    if field == "hash":
        row["Native_result_hash"] = "b" * 64
    if field == "fills":
        row["Fill_count"] = 999
    if field == "trade_count":
        row["Trade_count"] = 0
    if field == "mixed":
        rows.append({"Backtest_id": "legacy", "result_type": "single_asset"})
    if field == "plot_candidate":
        plot["series"][0]["series_id"] = "other"
    with pytest.raises(ValueError, match="perpetual_metrics"):
        service._perpetual_annualization("run", rows, canonical, plot)


@pytest.mark.skipif(os.name != "nt", reason="Windows schema I/O regression")
def test_long_canonical_json_keeps_its_real_schema(tmp_path):
    from app.runtime.artifact_store import _ArtifactStoreMixin
    from runtime_contracts.windows_path_io import io_path

    root = tmp_path
    while len(str(root)) < 290:
        root /= "managed_snapshot_component"
    Path(io_path(root)).mkdir(parents=True)
    path = root / "canonical_result_bundle.json"
    with open(io_path(path), "x", encoding="utf-8") as stream:
        json.dump({"schema_version": "canonical_result_bundle.v1"}, stream)
    assert (
        _ArtifactStoreMixin._result_artifact_schema(
            path, "canonical_result_bundle_json"
        )
        == "canonical_result_bundle.v1"
    )
