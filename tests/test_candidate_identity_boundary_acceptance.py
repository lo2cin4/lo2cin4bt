"""Bounded local engine-to-contract acceptance for candidate identity boundaries.

This test uses a tiny sealed fixture and two SingleAssetSignal candidates. It
does not call a provider, start the web app, or represent exact-400 or
performance acceptance.
"""

from __future__ import annotations

from dataclasses import replace
import hashlib
import json
import os
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.api.candidate_detail_contract import CandidateDetailContractService
from app.runtime.registry import AppRegistry
from backtester.EngineRequest_backtester import (
    build_engine_request,
    strategy_run_from_engine_request,
)
from runtime_transport import rust_core_bridge as bridge
from tests.support.app_api_contract_fixtures import publish_test_result_package
from tests.support.market_data_v3_fixtures import (
    _execution_rows_schema,
    _long_form_rows,
)
from dataloader.market_data_bundle import (
    MarketDataBundleV3,
    SessionWindow,
    _execution_ingress_artifact_from_published_path,
    _atomic_seal_request_from_artifacts,
    build_v3_atomic_draft_manifest,
)
from dataloader.market_data_loader import market_data_spec_from_requirements
from utils.filename_utils import artifact_run_id_from_canonical_id
from runtime_contracts.windows_path_io import io_path, read_bytes as io_read_bytes


REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = (
    REPO_ROOT
    / "tests"
    / "fixtures"
    / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
)


def _requests() -> list[dict]:
    base = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    base["platform"]["workflow_id"] = "parameter_matrix"
    base["parameter_domains"] = {"short_ma": [2, 3], "long_ma": [3, 4]}
    base["computed_fields"][0]["period"] = {"param_ref": "short_ma"}
    base["computed_fields"][1]["period"] = {"param_ref": "long_ma"}
    base["data"]["provider_options"]["account_inputs"]["mark_interval"] = "1m"
    base["data"].pop("benchmark", None)
    base["data"]["start_date"] = "2026-06-01"
    base["data"]["end_date"] = "2026-06-02"
    base["data"]["evaluation_window"] = {
        "history_start": "2026-06-01",
        "score_start": "2026-06-01",
        "score_end": "2026-06-01",
    }
    return [
        build_engine_request(
            base,
            request_id=f"fixture-{n}",
            run_scope="matrix_batch",
            resolved_parameters={"short_ma": n, "long_ma": n + 1},
        )
        for n in (2, 3)
    ]


def _seal_synthetic_perpetual_fixture(request: dict, root: Path) -> MarketDataBundleV3:
    """Seal eight synthetic bars and account inputs; this is not provider data."""
    ingress = root / "ingress"
    ingress.mkdir(parents=True)
    start = int(pd.Timestamp("2026-06-01T00:00:00Z").value // 1_000_000)
    end = start + 8 * 60_000
    times = pd.date_range("2026-06-01T00:01:00Z", periods=8, freq="min")
    prices = [100.0, 101.0, 99.0, 102.0, 98.0, 103.0, 97.0, 104.0]
    close = pd.DataFrame({"BTCUSDT": prices}, index=times)
    opening = close.shift(1).fillna(close.iloc[0])
    frames = {
        "open": opening,
        "high": opening.where(opening >= close, close),
        "low": opening.where(opening <= close, close),
        "close": close,
        "volume": pd.DataFrame({"BTCUSDT": [10.0] * 8}, index=times),
    }
    rows = _long_form_rows(
        frames=frames,
        symbols=["BTCUSDT"],
        execution_stream_id="execution_1m",
        labels=["2026-06-01"] * 8,
        event_times=times,
        available_times=times,
    )
    path = ingress / "execution_rows.parquet"
    schema = _execution_rows_schema().with_metadata({b"market_type": b"usdt_perpetual"})
    pq.write_table(pa.Table.from_pydict(rows, schema=schema), path)
    marks = [
        {
            "symbol": "BTCUSDT",
            "open_time_ms": start + i * 60_000,
            "close_time_ms": start + (i + 1) * 60_000 - 1,
            "available_at_proxy_ms": start + (i + 1) * 60_000,
            "open": "100",
            "high": "100",
            "low": "100",
            "close": "100",
        }
        for i in range(8)
    ]
    pack = {
        "schema_version": "perpetual_account_inputs.v1",
        "provider_id": "binance",
        "market_type": "usdt_perpetual",
        "symbols": ["BTCUSDT"],
        "start_ms": start,
        "end_exclusive_ms": end,
        "mark_interval": "1m",
        "retrieved_at_ms": end + 1,
        "strategy_access": "forbidden",
        "funding_time_policy": "exchange_settlement_time",
        "mark_time_policy": "bar_end_proxy",
        "publication_time_evidence": "not_provided_by_historical_api",
        "source_response_hash": hashlib.sha256(
            b"synthetic test fixture, not provider data"
        ).hexdigest(),
        "funding": [
            {
                "symbol": "BTCUSDT",
                "funding_time_ms": start + 300_000,
                "rate": "0.01",
                "settlement_mark": "100",
                "rate_type": None,
            }
        ],
        "marks": marks,
    }
    encoded = json.dumps(pack, separators=(",", ":")).encode("utf8")
    (ingress / "perpetual_account_inputs.json").write_bytes(encoded)
    desc = {
        "schema_version": pack["schema_version"],
        "path": "perpetual_account_inputs.json",
        "content_hash": hashlib.sha256(encoded).hexdigest(),
        "byte_count": len(encoded),
        "event_count": len(marks) + len(pack["funding"]),
        "start_ms": start,
        "end_exclusive_ms": end,
        "mark_interval": "1m",
    }
    window = SessionWindow(
        session_label="2026-06-01",
        open_timestamp="2026-06-01T00:00:00Z",
        close_timestamp="2026-06-02T00:00:00Z",
    )
    artifact = _execution_ingress_artifact_from_published_path(
        ingress_path=path,
        session_windows=[window],
        provider_id="binance",
        connector_id="synthetic_fixture",
        stream_id="execution_1m",
    )
    artifact = replace(
        artifact,
        source_identity=dict(
            artifact.source_identity,
            market_type="usdt_perpetual",
            account_inputs=desc,
            archived_contract_spec_sha256=request["data_requirements"]["provider_config"]["provider_options"]["archived_contract_spec_sha256"],
        ),
        metadata_accounting=dict(
            artifact.metadata_accounting,
            reserved_encoded_bytes=artifact.metadata_accounting[
                "reserved_encoded_bytes"
            ]
            + len(encoded)
            + 4096,
        ),
    )
    seal = json.loads(
        json.dumps(_atomic_seal_request_from_artifacts(artifact, []), default=dict)
    )
    spec = market_data_spec_from_requirements(
        request["data_requirements"], request["strategy"]["stream_binding"]
    )
    result = bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
        seal,
        draft_manifest=build_v3_atomic_draft_manifest(spec, seal),
        output_root=root / "sealed",
    )
    bundle = MarketDataBundleV3.open(Path(result["bundle_root"]) / "manifest.json")
    manifest = bundle.read_manifest()
    assert manifest["execution_stream"]["market_type"] == "usdt_perpetual"
    assert manifest["execution_stream"]["account_inputs"] == desc
    assert (bundle.manifest_path.parent / desc["path"]).read_bytes() == encoded
    return bundle


@pytest.mark.skipif(not bridge.rust_core_available(), reason="Rust core is unavailable")
def test_fresh_managed_engine_artifacts_roundtrip_through_detail_and_raw(
    tmp_path: Path,
):
    from backtester.PerpetualResult_backtester import (
        validated_batch_response,
        preserve_locator,
        matrix_row,
    )
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    run_id = "fresh-managed-roundtrip"
    requests = _requests()
    storage_run_id = artifact_run_id_from_canonical_id(run_id)
    bundle = _seal_synthetic_perpetual_fixture(requests[0], tmp_path / "bundle")
    registry = AppRegistry(tmp_path)
    managed_root = (
        registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
    )
    managed_root.mkdir(parents=True, exist_ok=True)
    manifest = bundle.read_manifest()
    try:
        envelope = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
            requests,
            manifest,
            market_data_bundle_root=str(bundle.manifest_path.parent),
            timeout=60,
            artifact_output_dir=str(managed_root),
            artifact_run_id=storage_run_id,
            result_materialization="full",
        )
    finally:
        bridge._ENGINE_SERVICE_CLIENT.close(graceful=True)

    native, reports, _ = validated_batch_response(
        envelope, requests, manifest, managed_root, storage_run_id
    )
    assert len(native) == len(reports) == len(requests) == 2
    assert {item["candidate_id"] for item in native} == {
        req["strategy"]["strategy_id"] for req in requests
    }
    for req, item, report in zip(requests, native, reports, strict=True):
        assert item["request_id"] == req["request_id"]
        assert item["request_hash"] == req["request_hash"]
        assert report["status"] == "valid"
    bundle_metadata = dict(envelope["artifact_bundle"])
    preserve_locator(bundle_metadata["locator_path"], managed_root=managed_root)
    metadata = UnifiedBacktestRunnerBacktester()._capture_shared_artifact_metadata(
        artifact_bundle=bundle_metadata,
        managed_root=managed_root,
        expected_candidate_ids={item["candidate_id"] for item in native},
    )
    artifact_paths = {Path(metadata["index_path"])}
    for item in native:
        artifact_paths.update(Path(ref["path"]) for ref in item["artifacts"].values())
    publish_test_result_package(
        registry,
        run_id,
        [
            {
                "artifact_type": "candidate_detail_index"
                if path == Path(metadata["index_path"])
                else "candidate_table",
                "path": str(path),
                "schema_version": "candidate_detail_index.v1"
                if path == Path(metadata["index_path"])
                else "artifact_table.v1",
            }
            for path in sorted(artifact_paths)
        ],
        candidate_ids=[item["candidate_id"] for item in native],
    )
    matrix = {
        "run_id": run_id,
        "result": {"run_id": run_id},
        "shared_artifact_metadata": metadata,
        "rows": [],
    }
    for req, item, report in zip(requests, native, reports, strict=True):
        cid = item["candidate_id"]
        descriptor = {
            "schema_version": "candidate_artifact_descriptor.v1",
            "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
            "artifact_type": "backtest_candidate_detail",
            "storage_mode": "shared_columnar",
            "run_id": run_id,
            "storage_run_id": storage_run_id,
            "candidate_id": cid,
            "index_schema": "candidate_detail_index.v1",
            "index_ref": {"candidate_id": cid, "candidate_index": None},
            "request_id": req["request_id"],
            "request_hash": req["request_hash"],
        }
        row = matrix_row(item, report, strategy_run_from_engine_request(req))
        row.update(
            run_id=run_id,
            candidate_detail_artifact=descriptor,
            semantic_combo=req["workflow"]["resolved_parameters"],
        )
        matrix["rows"].append(row)
    service = CandidateDetailContractService(registry)
    for req in requests:
        cid = req["strategy"]["strategy_id"]
        detail = service.load(run_id, cid, matrix)
        path, descriptor = service.resolve_download(run_id, cid, matrix)
        content = io_read_bytes(path)
        assert (
            detail["candidate_id"] == cid
            and detail["request_hash"] == req["request_hash"]
        )
        assert detail["validation"]["shared_tables_verified"]
        row = next(row for row in matrix["rows"] if row["backtest_id"] == cid)
        assert detail["result"]["final_equity"] == row["final_equity"]
        assert detail["result"]["final_equity"] > 0
        tables = detail["timeline"]["result_tables"]
        native_result = next(item for item in native if item["candidate_id"] == cid)
        for role, reference in native_result["artifacts"].items():
            frame = pq.read_table(io_path(reference["path"])).to_pylist()
            expected_rows = [
                {
                    str(key): service._shared_json_value(value)
                    for key, value in record.items()
                }
                for record in frame
                if record["Backtest_id"] == cid
            ]
            assert len(expected_rows) == reference["row_count"]
            assert detail["table_row_counts"][role] == reference["row_count"]
            assert tables[role] == expected_rows
        performance = native_result["summary"]["performance"]
        for field, native_field in (
            ("total_return", "Total_return"),
            ("cagr", "Annualized_return (CAGR)"),
            ("sharpe", "Sharpe"),
            ("max_drawdown", "Max_drawdown"),
        ):
            assert detail["result"][field] == performance[native_field]
        assert descriptor["byte_count"] == len(content)
        assert (
            descriptor["content_hash"]
            == "sha256:" + hashlib.sha256(content).hexdigest()
        )
        before_stat = os.stat(io_path(path))
        same_path, same_descriptor = service.resolve_download(run_id, cid, matrix)
        after_stat = os.stat(io_path(same_path))
        assert same_path == path and same_descriptor == descriptor
        assert before_stat.st_mtime_ns == after_stat.st_mtime_ns
        assert io_read_bytes(same_path) == content
        downloaded = json.loads(content)
        assert downloaded["candidate_id"] == cid
        assert downloaded["result"] == detail["result"]
        assert downloaded["timeline"] == detail["timeline"]
        assert downloaded["bar_time_audit"] == detail["bar_time_audit"]
