"""Bounded local engine-to-contract acceptance for candidate identity boundaries.

This test uses a tiny sealed fixture and two SingleAssetSignal candidates. It
does not call a provider, start the web app, or represent exact-400 or
performance acceptance.
"""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

from app.api.candidate_detail_contract import CandidateDetailContractService
from app.runtime.registry import AppRegistry
from backtester.EngineRequest_backtester import build_engine_request
from runtime_transport import rust_core_bridge as bridge
from tests.support.app_api_contract_fixtures import publish_test_result_package
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
from utils.filename_utils import artifact_run_id_from_canonical_id


REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
)


def _requests() -> list[dict]:
    base = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    requests = []
    for period, suffix in ((2, "one"), (3, "two")):
        config = copy.deepcopy(base)
        config["data"].pop("benchmark", None)
        config["data"]["start_date"] = "2026-06-01T00:00:00Z"
        config["data"]["end_date"] = "2026-06-01T00:08:00Z"
        config["computed_fields"][0]["period"] = period
        config["computed_fields"][1]["period"] = period + 1
        config["metadata"]["strategy_id"] = f"takeover_{suffix}"
        requests.append(build_engine_request(config))
    return requests


@pytest.mark.skipif(not bridge.rust_core_available(), reason="Rust core is unavailable")
def test_fresh_managed_engine_artifacts_roundtrip_through_detail_and_raw(
    tmp_path: Path,
):
    run_id = "fresh-managed-roundtrip"
    requests = _requests()
    dates = pd.date_range("2026-06-01", periods=8, freq="min", tz="UTC")
    close = pd.DataFrame(
        {"BTCUSDT": [100, 101, 99, 102, 98, 103, 97, 104]},
        index=dates,
        dtype=float,
    )
    open_prices = close.shift(1).fillna(close.iloc[0])
    storage_run_id = artifact_run_id_from_canonical_id(run_id)
    bundle = seal_execution_only_v3_bundle(
        market_data={"open": open_prices, "close": close},
        engine_request=requests[0],
        output_root=tmp_path / "bundle",
    )
    registry = AppRegistry(tmp_path)
    managed_root = (
        registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
    )

    try:
        result = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
            requests,
            bundle.read_manifest(),
            market_data_bundle_root=str(bundle.manifest_path.parent),
            timeout=60,
            artifact_output_dir=str(managed_root),
            artifact_run_id=storage_run_id,
            result_materialization="summary_only",
        )
    finally:
        bridge._ENGINE_SERVICE_CLIENT.close(graceful=True)

    descriptors = result["candidate_artifact_index"]
    assert len(descriptors) == 2
    assert {descriptor["run_id"] for descriptor in descriptors} == {
        storage_run_id
    }
    public_descriptors = [
        {
            **descriptor,
            "run_id": run_id,
            "storage_run_id": storage_run_id,
        }
        for descriptor in descriptors
    ]
    matrix = {
        "run_id": run_id,
        "result": {"run_id": run_id},
        "rows": [
            {
                "backtest_id": descriptor["candidate_id"],
                "run_id": run_id,
                "candidate_detail_artifact": descriptor,
            }
            for descriptor in public_descriptors
        ],
    }
    publish_test_result_package(
        registry,
        run_id,
        [
            {
                "artifact_type": "backtest_candidate_detail",
                "path": str(path),
            }
            for path in managed_root.rglob("*")
            if path.is_file()
        ],
        candidate_ids=[descriptor["candidate_id"] for descriptor in descriptors],
    )
    service = CandidateDetailContractService(registry)

    for descriptor in public_descriptors:
        candidate_id = descriptor["candidate_id"]
        detail = service.load(run_id, candidate_id, matrix)
        artifact_path, public_descriptor = service.resolve_download(
            run_id, candidate_id, matrix
        )
        content = artifact_path.read_bytes()
        assert detail["run_id"] == run_id
        assert detail["artifact_run_id"] == run_id
        assert detail["candidate_id"] == candidate_id
        assert public_descriptor["byte_count"] == len(content)
        assert public_descriptor["content_hash"] == (
            "sha256:" + hashlib.sha256(content).hexdigest()
        )
        assert json.loads(content)["run_id"] == run_id
