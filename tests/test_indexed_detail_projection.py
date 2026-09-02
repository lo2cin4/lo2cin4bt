"""System regression gates: no filename discovery, truncation, or unit guessing."""

import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

from app.runtime.detail_sources import (
    complete_projection,
    load_indexed_detail_frames,
    session_asset_input,
)
from app.runtime.detail_projection import _DetailProjectionMixin
from app.runtime.registry import AppRegistry
from app.api.backtest_detail_contract import (
    BacktestDetailContractService,
    BacktestDetailUnavailableError,
)

CID = "s:single_backtest:fixed"


def _indexed(tmp_path, *, count=2, candidate=CID, name="unrelated_name.parquet"):
    frame = pd.DataFrame(
        {
            "Backtest_id": [candidate] * 2,
            "Time": ["2026-06-01", "2026-06-02"],
            "Session_label": ["2026-06-01", "2026-06-02"],
            "Equity_value": [100.0, 90.0],
            "Weight_BTC": [1.0, 0.0],
            "Contribution_BTC": [0.0, -0.1],
        }
    )
    path = tmp_path / name
    frame.to_parquet(path)
    index = tmp_path / "roles.parquet"
    pd.DataFrame(
        [
            {
                "schema_version": "candidate_detail_index.v1",
                "storage_run_id": "storage",
                "candidate_id": CID,
                "candidate_count": 1,
                "candidate_index": 0,
                "table_name": "equity_curve",
                "path": str(path),
                "row_count": count,
            }
        ]
    ).to_parquet(index)
    return {
        "schema_version": "shared_matrix_artifact_metadata.v2",
        "storage_run_id": "storage",
        "candidate_count": 1,
        "index_schema": "candidate_detail_index.v1",
        "index_path": str(index),
        "index_content_hash": "sha256:"
        + hashlib.sha256(index.read_bytes()).hexdigest(),
        "hash_algorithm": "sha256",
    }


@pytest.mark.parametrize(
    "name", ["holdings.parquet", "renamed.data.parquet", "part-00023.parquet"]
)
def test_index_roles_not_file_names_and_source_verification(tmp_path, name):
    metadata = _indexed(tmp_path, name=name)
    checked = []
    frames, refs = load_indexed_detail_frames(
        metadata, managed_root=tmp_path, candidate_id=CID, verify_path=checked.append
    )
    assert checked == refs
    assert len(frames["equity_curve"]) == 2
    assert session_asset_input(frames["equity_curve"])["contribution_series"][
        "BTC"
    ] == [0.0, -0.1]


@pytest.mark.parametrize("fault", ["count", "identity", "hash", "duplicate", "escape"])
def test_indexed_projection_fails_closed(tmp_path, fault):
    metadata = _indexed(
        tmp_path,
        count=9 if fault == "count" else 2,
        candidate="other:single_backtest:fixed" if fault == "identity" else CID,
    )
    if fault == "hash":
        metadata["index_content_hash"] = "sha256:" + "0" * 64
    if fault in {"duplicate", "escape"}:
        path = Path(metadata["index_path"])
        index = pd.read_parquet(path)
        if fault == "duplicate":
            index = pd.concat([index, index])
        else:
            index.loc[0, "path"] = str(tmp_path.parent / "outside.parquet")
        index.to_parquet(path)
        metadata["index_content_hash"] = (
            "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
        )
    expected = {
        "count": "row count mismatch",
        "identity": "row count mismatch",
        "hash": "hash does not match",
        "duplicate": "duplicate candidate table",
        "escape": "escapes managed",
    }[fault]
    with pytest.raises(ValueError, match=expected):
        load_indexed_detail_frames(metadata, managed_root=tmp_path, candidate_id=CID)


def test_matrix_and_fixed_projector_keep_execution_and_session_data_distinct(
    monkeypatch,
):
    daily = [
        {
            "Time": "2026-06-01",
            "Session_label": "2026-06-01",
            "Equity_value": 90.0,
            "Weight_BTC": 1.0,
            "Contribution_BTC": -0.1,
        }
    ]
    minute = [
        {
            "Time": f"2026-06-01T00:0{i}:00Z",
            "Session_label": "2026-06-01",
            "Equity_value": 100.0 - i,
            "Selected_count": i,
        }
        for i in range(2)
    ]
    captured = []

    def project(payload, **kwargs):
        captured.append(payload)
        return {
            "schema_version": "backtest_detail_bundle.v3",
            "asset_contribution_rows": [{"asset": "BTC"}],
            "equity_series": [
                {"time": time, "value": value}
                for time, value in zip(payload["time"], payload["equity"])
            ],
        }

    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_backtest_detail_bundle_via_cli", project
    )
    kwargs = dict(
        run_id="run",
        candidate_id=CID,
        matrix_row={},
        strategy_summary={},
        source_hashes=["a" * 64],
        artifact_source_refs=["canonical.json"],
        generated_at="now",
    )
    tables = {"equity_curve": daily, "execution_equity_curve": minute}
    _DetailProjectionMixin.project_candidate_detail_bundle(
        candidate_api_payload={"timeline": {"result_tables": tables}}, **kwargs
    )
    assert captured[0]["equity"] == [100.0, 99.0]
    assert captured[0]["selected_count"] == [0.0, 1.0]
    assert captured[0]["contribution_series"]["BTC"] == [-0.1]
    assert captured[0]["asset_session_labels"] == ["2026-06-01"]
    _DetailProjectionMixin.project_candidate_detail_bundle(
        candidate_api_payload={
            "timeline": {"result_tables": {**tables, "settlements": []}},
            "table_row_counts": {"settlements": 99},
        },
        **kwargs,
    )
    with pytest.raises(ValueError, match="complete candidate table"):
        _DetailProjectionMixin.project_candidate_detail_bundle(
            candidate_api_payload={
                "timeline": {"result_tables": tables},
                "table_row_counts": {"execution_equity_curve": 999},
            },
            **kwargs,
        )


def test_old_portfolio_projection_cannot_silently_serve_empty_panels():
    index = {"payload": {"result_type": "portfolio"}}
    with pytest.raises(BacktestDetailUnavailableError) as error:
        BacktestDetailContractService._require_current_projection(index)
    assert error.value.reason_code == "projection_stale"
    index["payload"]["projection_revision"] = "indexed_detail.v1"
    BacktestDetailContractService._require_current_projection(index)


def test_projection_must_preserve_all_events_before_paging():
    with pytest.raises(ValueError, match="lost persisted rows: holdings"):
        complete_projection({"holding_rows": []}, table_counts={"holdings": 2409})
    with pytest.raises(ValueError, match="lost persisted asset attribution"):
        complete_projection({}, table_counts={}, attribution_assets={"BTC"})
    with pytest.raises(ValueError, match="lost persisted rows: execution_equity_curve"):
        complete_projection(
            {"equity_series": [{}]}, table_counts={"execution_equity_curve": 43200}
        )


def test_detail_join_never_silently_drops_unmatched_times():
    with pytest.raises(ValueError, match="not lossless"):
        _DetailProjectionMixin._detail_alignment_keys(
            pd.DataFrame({"Time": ["a", "b"]}), pd.DataFrame({"Time": ["a"]})
        )


def test_allocation_chart_spans_entire_result_not_first_page_and_preserves_asset_groups():
    rows = [
        {"time": f"2026-{i:05}", "asset": asset, "target_weight": 0.5}
        for i in range(3000)
        for asset in ["A", "B"]
    ]
    result = complete_projection(
        {"holding_rows": rows}, table_counts={"holdings": 6000}
    )
    timeline = result["allocation_timeline"]
    assert timeline["source_row_count"] == 6000
    assert len(timeline["rows"]) <= 5000
    assert timeline["rows"][:2] == rows[:2]
    assert timeline["rows"][-2:] == rows[-2:]
    assert all(
        timeline["rows"][i]["time"] == timeline["rows"][i + 1]["time"]
        for i in range(0, len(timeline["rows"]), 2)
    )
    assert result["holding_rows"] == rows


def test_allocation_chart_rejects_an_oversized_single_timestamp_group():
    rows = [{"time": "2026-06-01", "asset": str(i)} for i in range(5001)]
    with pytest.raises(ValueError, match="asset-group response budget"):
        complete_projection({"holding_rows": rows}, table_counts={"holdings": 5001})


@pytest.mark.parametrize(
    "artifact_type", ["backtest_detail_bundle_json", "backtest_detail_index"]
)
def test_reprojection_replaces_the_published_role_without_duplicate_locators(
    tmp_path, artifact_type
):
    registry = AppRegistry(tmp_path)
    folder = registry.build_run_paths("run")["chart_payload_dir"]
    old = folder / "old.json"
    new = folder / "versioned.json"
    content = json.dumps({"schema_version": "backtest_detail_index.v2"})
    old.write_text(content, encoding="utf-8")
    new.write_text(content, encoding="utf-8")
    registry.result_packages.publish(
        run_id="run",
        workflow="single",
        candidates=[{"candidate_id": CID}],
        artifacts=[
            {
                "path": old,
                "artifact_type": artifact_type,
                "candidate_id": CID,
                "schema_version": "backtest_detail_index.v2",
                "row_count": 1,
            }
        ],
    )

    class Projection(_DetailProjectionMixin):
        @staticmethod
        def _read_json_artifact(path):
            return json.loads(path.read_text(encoding="utf-8"))

        def _write_backtest_detail_payloads(self, *args, **kwargs):
            assert kwargs["versioned"] is True
            return [{"path": str(new)}]

    projection = Projection()
    projection.registry = registry
    assert projection._materialize_backtest_detail_locked("run", CID) == new
    record, path = registry.result_packages.require_candidate_artifact(
        "run", CID, ("backtest_detail_bundle_json", "backtest_detail_index")
    )
    assert record["artifact_type"] == artifact_type
    assert path == new
    assert old.read_text(encoding="utf-8") == content
