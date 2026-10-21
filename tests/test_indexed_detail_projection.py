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


@pytest.mark.parametrize("candidate, expected", [
    (CID, "ordinary"),
    ("s:parameter_matrix:n_3", "matrix"),
    ("invalid", "invalid"),
])
def test_detail_workflow_boundary_keeps_ordinary_and_matrix_contracts(candidate, expected):
    from types import SimpleNamespace
    from app.api.service import AppAPIService
    from app.runtime.result_package import ResultPackageError

    calls = []

    def matrix_read(run_id):
        calls.append(run_id)
        raise ResultPackageError("artifact_identity_mismatch", "sentinel strict matrix failure")

    service = SimpleNamespace(payloads=SimpleNamespace(load_persisted_parameter_matrix_payload=matrix_read))
    if expected == "ordinary":
        assert AppAPIService._matrix_detail_state(service, "run", candidate) == (False, False)
        assert calls == []
    elif expected == "matrix":
        with pytest.raises(ResultPackageError, match="sentinel strict matrix failure"):
            AppAPIService._matrix_detail_state(service, "run", candidate)
        assert calls == ["run"]
    else:
        with pytest.raises(ValueError, match="candidate_id"):
            AppAPIService._matrix_detail_state(service, "run", candidate)
        assert calls == []


def test_bounded_columnar_pages_skip_before_python_records_and_keep_verified_refs(tmp_path, monkeypatch):
    from types import SimpleNamespace
    from app.api.candidate_detail_contract import CandidateDetailContractService
    from app.runtime.result_package import ResultPackageStore

    managed = tmp_path / "managed_artifacts"
    managed.mkdir()
    count = 8300
    other = "other:single_backtest:fixed"
    times = pd.date_range("2026-06-01", periods=count * 2, freq="min", tz="UTC") + pd.Timedelta(17, unit="ns")
    frame = pd.DataFrame({"Backtest_id": [CID] * count + [other] * count,
        "Time": times, "Equity_value": [100.0] * (count * 2)})
    source = managed / "curve.parquet"
    frame.to_parquet(source)
    index = managed / "index.parquet"
    pd.DataFrame([{"schema_version": "candidate_detail_index.v1", "storage_run_id": "storage",
        "candidate_id": candidate, "candidate_count": 2, "candidate_index": ordinal,
        "table_name": "equity_curve", "path": str(source), "row_count": count}
        for ordinal, candidate in enumerate([CID, other])]).to_parquet(index)
    metadata = {"schema_version": "shared_matrix_artifact_metadata.v2", "storage_run_id": "storage",
        "candidate_count": 2, "index_schema": "candidate_detail_index.v1", "index_path": str(index),
        "index_content_hash": "sha256:" + hashlib.sha256(index.read_bytes()).hexdigest(), "hash_algorithm": "sha256"}
    store = ResultPackageStore(tmp_path)
    store.publish(run_id="storage", workflow="matrix", candidates=[{"candidate_id": value} for value in [CID, other]],
        artifacts=[{"path": path, "artifact_type": role, "schema_version": schema, "row_count": rows}
            for path, role, schema, rows in [(index, "candidate_detail_index", "candidate_detail_index.v1", 2),
                (source, "shared_result_table", "rust_shared_result_table.v1", count * 2)]])
    registry = SimpleNamespace(result_packages=store, resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    service = CandidateDetailContractService(registry)
    original_read = pd.read_parquet

    def forbid_full_source(path, *args, **kwargs):
        assert Path(path) != source, "page reader must not materialize the complete shared source"
        return original_read(path, *args, **kwargs)

    monkeypatch.setattr(pd, "read_parquet", forbid_full_source)
    descriptor = {"index_schema": "candidate_detail_index.v1", "storage_mode": "shared_columnar"}
    matrix = {"shared_artifact_metadata": metadata}
    page = service._load_shared_columnar("storage", CID, {}, descriptor, matrix,
        table_ranges={"equity_curve": (8190, 8210)})
    values = page["timeline"]["result_tables"]["equity_curve"]
    assert len(values) == 20
    assert [row["Time"] for row in values] == [value.isoformat() for value in times[8190:8210]]
    assert page["table_row_counts"]["equity_curve"] == count
    refs = service._load_shared_columnar("storage", CID, {}, descriptor, matrix,
        table_limits={"equity_curve": None}, columnar_projection=True)
    assert refs["timeline"]["result_tables"]["equity_curve"] == []
    reference = refs["columnar_source"]["tables"]["equity_curve"][0]
    assert reference["row_count"] == count and reference["total_row_count"] == count * 2
    assert reference["content_hash"] == store.verify_artifact_path("storage", source)["content_hash"]


def test_native_bounded_counts_and_derived_trade_pages_remain_truthful():
    from app.api.static_result_projections import project_candidate_artifact_detail

    rows = [{"rank": rank} for rank in range(100, 123)]
    rich = {"trade_rows": rows, "projection_section_counts": {"trade_rows": 123},
        "projection_section_page": {"section": "trade_rows", "page": 3, "page_size": 50}}
    result = project_candidate_artifact_detail(run_id="run", candidate_id=CID,
        candidate_api_payload={}, matrix_row={}, strategy_summary={}, benchmark_series=None,
        benchmark_status={}, rich_detail_payload=rich, section_page=("trade_rows", 3, 50))
    assert result["rows"] == rows and result["total_rows"] == 123 and not result["has_next"]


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
    with pytest.raises(BacktestDetailUnavailableError) as error:
        BacktestDetailContractService._require_current_projection(index)
    assert error.value.reason_code == "projection_stale"
    index["payload"]["projection_revision"] = "indexed_detail.v2"
    with pytest.raises(BacktestDetailUnavailableError) as error:
        BacktestDetailContractService._require_current_projection(index)
    assert error.value.reason_code == "projection_stale"
    index["payload"]["projection_revision"] = "indexed_detail.v3"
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
def test_columnar_initial_uses_actual_persisted_benchmark_count():
    from app.api.static_result_projections import project_candidate_artifact_detail

    result = project_candidate_artifact_detail(
        run_id="run", candidate_id="candidate",
        candidate_api_payload={"columnar_source": {}, "table_row_counts": {}},
        matrix_row={}, strategy_summary={},
        benchmark_series={"x": ["2020-01-01", "2020-01-02"], "y": [100.0, 101.0]},
        benchmark_status={},
        rich_detail_payload={"benchmark_series": [], "projection_section_counts": {"benchmark_series": 0}},
    )
    assert result["benchmark_series"] == [
        {"time": "2020-01-01", "value": 100.0},
        {"time": "2020-01-02", "value": 101.0},
    ]
    assert result["data_delivery"]["sections"]["benchmark_series"]["total_rows"] == 2
