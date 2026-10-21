from __future__ import annotations

import hashlib
import os
from pathlib import Path

import pandas as pd
import pytest

from app.api.candidate_detail_contract import CandidateDetailContractService
from runtime_contracts.candidate_detail_locator import (
    CandidateDetailLocatorError,
    load_candidate_detail_index,
)

pytestmark = pytest.mark.skipif(os.name != "nt", reason="Windows long-path contract")

RUN_ID = "long-path-run"
CANDIDATE_ID = "strategy:single_backtest:fixed"


def _io(path: Path) -> str:
    text = str(path.resolve())
    if text.startswith("\\\\?\\"):
        return text
    return "\\\\?\\UNC\\" + text[2:] if text.startswith("\\\\") else "\\\\?\\" + text


def _fixture(tmp_path: Path):
    snapshot = tmp_path
    while len(str(snapshot / "managed_artifacts/candidate_detail_index.parquet")) <= 300:
        snapshot = snapshot / "managed-segment-0123456789abcdef"
    managed = snapshot / "managed_artifacts"
    os.makedirs(_io(managed), exist_ok=False)
    table = managed / "equity_curve.parquet"
    pd.DataFrame([
        {"Backtest_id": CANDIDATE_ID, "Time": "2026-01-01", "Equity_value": 100.0}
    ]).to_parquet(_io(table), index=False)
    index = managed / "candidate_detail_index.parquet"
    pd.DataFrame([
        {
            "schema_version": "candidate_detail_index.v1",
            "storage_run_id": RUN_ID,
            "candidate_count": 1,
            "candidate_id": CANDIDATE_ID,
            "candidate_index": 0,
            "table_name": "equity_curve",
            "path": str(table),
            "row_count": 1,
        }
    ]).to_parquet(_io(index), index=False)
    with open(_io(index), "rb") as handle:
        digest = "sha256:" + hashlib.sha256(handle.read()).hexdigest()
    metadata = {
        "schema_version": "shared_matrix_artifact_metadata.v2",
        "storage_run_id": RUN_ID,
        "candidate_count": 1,
        "index_schema": "candidate_detail_index.v1",
        "index_path": str(index),
        "index_content_hash": digest,
        "hash_algorithm": "sha256",
    }
    return managed, table, index, metadata


class _Packages:
    def require_candidate(self, run_id: str, candidate_id: str):
        assert (run_id, candidate_id) == (RUN_ID, CANDIDATE_ID)
        return {"candidate_id": candidate_id}

    def verify_artifact_path(self, run_id: str, path: Path):
        assert run_id == RUN_ID
        return {"path": str(path)}


class _Registry:
    result_packages = _Packages()

    def __init__(self, managed: Path):
        self.managed = managed

    def resolve_run_paths(self, run_id: str):
        assert run_id == RUN_ID
        return {"snapshot_dir": self.managed.parent}


def test_long_index_and_table_are_read_without_changing_canonical_paths(tmp_path: Path):
    managed, table, index, metadata = _fixture(tmp_path)
    assert os.path.isfile(_io(index))
    loaded = load_candidate_detail_index(
        metadata, managed_root=managed, candidate_id=CANDIDATE_ID
    )
    assert loaded["index_path"] == str(index.resolve())
    assert loaded["tables"]["equity_curve"]["path"] == str(table.resolve())
    matrix = {
        "run_id": RUN_ID,
        "shared_artifact_metadata": metadata,
        "rows": [{
            "backtest_id": CANDIDATE_ID,
            "semantic_combo": {},
            "candidate_detail_artifact": {
                "schema_version": "candidate_artifact_descriptor.v1",
                "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                "artifact_type": "backtest_candidate_detail",
                "storage_mode": "shared_columnar",
                "run_id": RUN_ID,
                "storage_run_id": RUN_ID,
                "candidate_id": CANDIDATE_ID,
                "candidate_index": 0,
                "request_id": CANDIDATE_ID,
                "request_hash": "fixed",
                "index_schema": "candidate_detail_index.v1",
                "index_ref": {
                    "candidate_id": CANDIDATE_ID,
                    "candidate_index": 0,
                },
            },
        }],
    }
    detail = CandidateDetailContractService(_Registry(managed)).load(
        RUN_ID, CANDIDATE_ID, matrix
    )
    assert detail["status"] == "available"
    assert detail["result"]["final_equity"] == 100.0


def test_long_index_escape_is_still_rejected(tmp_path: Path):
    managed, _, _, metadata = _fixture(tmp_path / "managed")
    _, _, outside_index, outside_metadata = _fixture(tmp_path / "outside")
    metadata["index_path"] = str(outside_index)
    metadata["index_content_hash"] = outside_metadata["index_content_hash"]
    with pytest.raises(CandidateDetailLocatorError) as error:
        load_candidate_detail_index(metadata, managed_root=managed)
    assert error.value.code == "artifact_path_escape"


def test_long_index_corrupt_hash_is_still_rejected(tmp_path: Path):
    managed, _, _, metadata = _fixture(tmp_path)
    metadata["index_content_hash"] = "sha256:" + "0" * 64
    with pytest.raises(CandidateDetailLocatorError) as error:
        load_candidate_detail_index(metadata, managed_root=managed)
    assert error.value.code == "artifact_hash_mismatch"
