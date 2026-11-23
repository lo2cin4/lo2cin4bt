import hashlib
from pathlib import Path

import pandas as pd
import pytest

from backtester.SequentialMatrixAssembly_backtester import assemble_sequential_full_indexes
from runtime_contracts.candidate_detail_locator import load_candidate_detail_index


def test_sequential_full_assembly_keeps_candidate_ids_and_rejects_foreign_rows(tmp_path):
    parts = []
    roles = ("equity_curve", "holdings", "rebalance_audit", "rebalance_trades", "risk_gate_events", "settlements")
    for number in range(2):
        candidate = f"s:parameter_matrix:p_{number}"
        folder = tmp_path / str(number)
        folder.mkdir()
        records = []
        for role in roles:
            path = folder / f"{role}.parquet"
            pd.DataFrame({"Backtest_id": [candidate], "value": [number]}).to_parquet(path, index=False)
            records.append({"schema_version":"candidate_detail_index.v1", "storage_run_id":f"r{number}",
                "candidate_count":1, "candidate_id":candidate, "candidate_index":0,
                "table_name":role, "path":str(path), "row_count":1})
        index = folder / "index.parquet"
        pd.DataFrame(records).to_parquet(index, index=False)
        metadata = {"schema_version":"shared_matrix_artifact_metadata.v2", "storage_run_id":f"r{number}",
            "candidate_count":1, "index_schema":"candidate_detail_index.v1", "index_path":str(index),
            "index_content_hash":"sha256:" + hashlib.sha256(index.read_bytes()).hexdigest(), "hash_algorithm":"sha256"}
        parts.append((candidate, metadata, {"status":"valid", "table_row_counts":{role:1 for role in roles}},
            {"candidate_id":candidate,"engine_request_hash":f"request{number}","market_data_bundle_content_hash":"source"},f"request{number}",
            {"request_hash":f"request{number}","bundle_content_hash":"source","batch_plan_hash":"plan"}))
    combined = assemble_sequential_full_indexes(parts, managed_root=tmp_path, storage_run_id="batch", source_content_hash="source")
    assert combined["candidate_count"] == 2
    for candidate, *_ in parts:
        context = load_candidate_detail_index(combined, managed_root=tmp_path, candidate_id=candidate)
        frame = pd.read_parquet(context["tables"]["equity_curve"]["path"])
        assert set(frame.Backtest_id) == {item[0] for item in parts}
        assert len(frame[frame.Backtest_id == candidate]) == 1
    source = Path(parts[0][1]["index_path"]).parent / "equity_curve.parquet"
    pd.DataFrame({"Backtest_id":["wrong"], "value":[0]}).to_parquet(source, index=False)
    with pytest.raises(ValueError, match="another candidate"):
        assemble_sequential_full_indexes(parts, managed_root=tmp_path, storage_run_id="bad", source_content_hash="source")
