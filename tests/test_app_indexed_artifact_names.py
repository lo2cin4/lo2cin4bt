"""Published candidate references remain readable across app export."""
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from app.runtime.runtime import AppRuntimeService
from runtime_contracts.candidate_detail_locator import (
    load_candidate_detail_index,
    write_candidate_detail_index,
)


@pytest.mark.parametrize("folder", ["portfolio", "plain_results"])
def test_app_export_keeps_indexed_tables_without_a_shared_parts_folder(tmp_path: Path, folder: str):
    runtime = AppRuntimeService(tmp_path)
    output = tmp_path / folder
    output.mkdir()
    table = output / "example_execution_equity_curve.parquet"
    pd.DataFrame({"Backtest_id": ["candidate-1"], "Equity_value": [1.0]}).to_parquet(table, index=False)
    (output / "example_candidate_detail_locator.json").write_text("{}", encoding="utf-8")
    metadata = write_candidate_detail_index(
        {
            "locator_path": str(output / "example_candidate_detail_locator.json"),
            "storage_run_id": "example",
            "candidate_count": 1,
            "candidate_refs": {"candidate-1": {
                "candidate_index": 0,
                "tables": {"execution_equity_curve": {"path": str(table), "row_count": 1}},
            }},
        },
        managed_root=tmp_path,
    )
    index = Path(metadata["index_path"])
    original_table, original_index = table.read_bytes(), index.read_bytes()
    config_file = tmp_path / "strategy-run-example.json"
    config_file.write_text("{}", encoding="utf-8")
    exported = runtime._normalize_managed_artifact_names(
        run_id="run-1", module="autorunner", config_file=config_file,
        config_data=SimpleNamespace(raw_config={}, dataloader_config={}, backtester_config={}, wfa_config={}, file_path=str(config_file)),
        artifacts=[table, index],
    )
    resolved = load_candidate_detail_index(metadata, managed_root=tmp_path, candidate_id="candidate-1")
    assert resolved["tables"]["execution_equity_curve"]["path"] == str(table)
    assert table in exported and index in exported
    assert table.read_bytes() == original_table
    assert index.read_bytes() == original_index


@pytest.mark.parametrize("name,role", [
    ("execution_equity_curve.parquet", "portfolio_execution_equity_curve_parquet"),
    ("equity_curve.parquet", "portfolio_equity_curve_parquet"),
    ("holdings.parquet", "portfolio_holdings_parquet"),
    ("rebalance_audit.parquet", "portfolio_rebalance_audit_parquet"),
])
def test_shared_result_tables_keep_their_roles_without_a_filename_prefix(tmp_path: Path, name: str, role: str):
    runtime = AppRuntimeService(tmp_path)
    table = tmp_path / "content_hash_shared_parts" / name
    assert runtime._classify_artifact(table)[0] == role


def test_intraday_detail_selects_shared_execution_curve_instead_of_daily_curve(tmp_path: Path):
    runtime = AppRuntimeService(tmp_path)
    runtime.registry.write_registry_entry({
        "run_id": "intraday-shared", "module": "autorunner", "status": "completed",
        "execution_bar_spec": {"unit": "minute", "step": 1},
    })
    folder = tmp_path / "content_hash_shared_parts"
    folder.mkdir()
    execution = folder / "execution_equity_curve.parquet"
    daily = folder / "equity_curve.parquet"
    execution.touch()
    daily.touch()
    assert runtime._portfolio_detail_equity_artifact("intraday-shared", [daily, execution]) == execution
@pytest.mark.parametrize("name", ["canonical_result_bundle.json", "example_metadata.json"])
def test_app_export_preserves_exact_validated_authority_name(tmp_path, name):
    runtime = AppRuntimeService(tmp_path)
    folder = tmp_path / "portfolio"
    folder.mkdir()
    authority = folder / name
    authority.write_text('{"schema_version": "unrelated-test-metadata"}', encoding="utf-8")
    expected_role = "canonical_result_bundle_json" if name == "canonical_result_bundle.json" else "portfolio_metadata_json"
    assert runtime._classify_artifact(authority)[0] == expected_role
    config_file = tmp_path / "strategy-run-example.json"
    config_file.write_text("{}", encoding="utf-8")
    exported = runtime._normalize_managed_artifact_names(
        run_id="run-1", module="autorunner", config_file=config_file,
        config_data=SimpleNamespace(raw_config={}, dataloader_config={}, backtester_config={},
                                   wfa_config={}, file_path=str(config_file)),
        artifacts=[authority], preserve_paths=(authority,),
    )
    assert authority in exported
    assert authority.is_file()
    assert authority.read_text(encoding="utf-8") == '{"schema_version": "unrelated-test-metadata"}'
