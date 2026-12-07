from __future__ import annotations

import copy
import json
import shutil
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from autorunner.MetricsRunner_autorunner import MetricsRunnerAutorunner
from backtester.EngineRequest_backtester import build_engine_request
from runtime_transport import EngineServiceError
from dataloader.market_data_bundle import (
    MarketDataBundleV3,
    SessionWindow,
    seal_execution_ingress_as_v3,
    validate_market_data_bundle_v3_replay,
)
from dataloader.market_data_loader import market_data_spec_from_requirements
from tests.v230_contract_oracle import (
    logical_rows_hash,
    market_data_bundle_seal_hash,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
V3_EXAMPLE = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-bundle-v3.example.json"
)
V3_FIXTURE_ROOT = REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1"
KOSPI_SNDK_CONFIG = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
RUNTIME_VIEW_SOURCE = (
    REPO_ROOT / "rust" / "lo2cin4bt_core" / "src" / "runtime_market_data_view.rs"
)


def _manifest() -> dict[str, Any]:
    return json.loads(V3_EXAMPLE.read_text(encoding="utf-8"))


def _copied_v3_bundle(tmp_path: Path) -> tuple[dict[str, Any], Path]:
    root = tmp_path / "bundle"
    shutil.copytree(V3_FIXTURE_ROOT, root)
    return _manifest(), root


def _table_spec(manifest: dict[str, Any], table_id: str) -> dict[str, Any]:
    tables = manifest["tables"]
    if table_id in {"execution_rows", "eligibility_mapping"}:
        return tables[table_id]
    section, key = table_id.split(".", 1)
    return tables[section][key]


def _rewrite_and_reseal_table(
    manifest: dict[str, Any],
    root: Path,
    table_id: str,
    rows: list[dict[str, Any]],
    schema: pa.Schema,
) -> None:
    spec = _table_spec(manifest, table_id)
    pq.write_table(
        pa.Table.from_pylist(rows, schema=schema),
        root / spec["path"],
        row_group_size=2,
    )
    table_hash = logical_rows_hash(rows, spec["ordered_fields"])
    spec["row_count"] = len(rows)
    spec["logical_rows_hash"] = table_hash
    manifest["lineage"]["source_units"][table_id][0]["logical_rows_hash"] = table_hash
    if table_id.startswith("reference_rows."):
        feature_id = table_id.split(".", 1)[1]
        manifest["lineage"]["references"][feature_id]["source_hash"] = table_hash
    seal_hash = market_data_bundle_seal_hash(manifest)
    manifest["seal"]["content_hash"] = seal_hash
    manifest["bundle_id"] = f"mdbv3-sha256-{seal_hash}"


def test_canonical_v3_reference_fixture_is_one_complete_sealed_root(
    tmp_path: Path,
) -> None:
    manifest, root = _copied_v3_bundle(tmp_path)
    manifest_path = root / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    bundle = MarketDataBundleV3.open(manifest_path)
    manifest = bundle.read_manifest()

    assert [item["feature_id"] for item in manifest["reference_streams"]] == [
        "reference_market_direction"
    ]
    assert set(manifest["tables"]["reference_rows"]) == {"reference_market_direction"}
    assert set(manifest["tables"]["session_windows"]) == {"XNYS", "XKRX"}
    assert manifest["tables"]["eligibility_mapping"] is not None
    assert manifest["seal"]["state"] == "sealed"
    assert manifest["bundle_id"] == (f"mdbv3-sha256-{manifest['seal']['content_hash']}")
    assert {path.relative_to(root).as_posix() for path in bundle.artifact_paths()} == {
        "tables/execution_rows.parquet",
        "tables/reference_market_direction.parquet",
        "tables/session_windows_xnys.parquet",
        "tables/session_windows_xkrx.parquet",
        "tables/eligibility_mapping.parquet",
    }


def test_active_execution_sealer_cannot_silently_drop_declared_reference(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import dataloader.market_data_bundle as bundle_module

    config = json.loads(KOSPI_SNDK_CONFIG.read_text(encoding="utf-8"))
    request = build_engine_request(config)
    spec = market_data_spec_from_requirements(
        request["data_requirements"],
        request["strategy"]["stream_binding"],
    )
    spec["adjustment_policy"] = request["data_requirements"]["bar_time"]["price_model"][
        "price_basis"
    ]
    session_rows = pq.read_table(
        V3_FIXTURE_ROOT / "tables" / "session_windows_xnys.parquet"
    ).to_pylist()
    windows = [
        SessionWindow.from_mapping(
            {
                "session_label": row["session_label"],
                "open_timestamp": row["open_timestamp"],
                "close_timestamp": row["close_timestamp"],
            }
        )
        for row in session_rows
    ]

    def fake_seal(
        draft_manifest: dict[str, Any],
        _ingress_root: Path,
        output_root: Path,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        bundle_root = Path(output_root) / "fake-sealed"
        bundle_root.mkdir()
        (bundle_root / "manifest.json").write_text(
            json.dumps(draft_manifest),
            encoding="utf-8",
        )
        return {"bundle_root": str(bundle_root)}

    monkeypatch.setattr(bundle_module, "seal_market_data_bundle_v3", fake_seal)

    with pytest.raises(ValueError, match="reference|external feature"):
        seal_execution_ingress_as_v3(
            ingress_path=V3_FIXTURE_ROOT / "tables" / "execution_rows.parquet",
            session_windows=windows,
            spec=spec,
            provider_id="yfinance",
            connector_id="yfinance_python_v1",
            output_root=tmp_path / "active-seal",
        )


def test_reference_eligibility_oracle_has_no_holiday_carry() -> None:
    references = pd.read_parquet(
        V3_FIXTURE_ROOT / "tables" / "reference_market_direction.parquet"
    ).set_index("source_row_id")
    mappings = pd.read_parquet(
        V3_FIXTURE_ROOT / "tables" / "eligibility_mapping.parquet"
    )

    eligible = mappings[mappings["eligible"]].copy()
    projected = {
        str(row.destination_session_label): float(
            references.at[row.source_row_id, "value"]
        )
        for row in eligible.itertuples(index=False)
    }

    assert projected == {
        "2024-03-08": -1.0,
        "2024-03-11": 1.0,
        "2024-07-03": 1.0,
        "2024-07-05": 1.0,
    }
    assert "2024-07-04" not in projected


def test_rust_runtime_reference_projection_is_eligibility_driven() -> None:
    source = RUNTIME_VIEW_SOURCE.read_text(encoding="utf-8")
    from_v3 = source.split("pub(crate) fn from_v3", 1)[1].split(
        "let adjustment_policy", 1
    )[0]
    projection = source.split("fn project_validated_reference_selections", 1)[1].split(
        "fn duration_ns", 1
    )[0]

    for required_token in ("eligibility_mapping", "build_reference_frame"):
        assert required_token in from_v3
    for required_token in (
        "eligibility_mapping",
        "destination_session_label",
        "destination_row_indices",
        "rows_by_session",
        "eligible",
        "source_row_id",
        "__eligible",
    ):
        assert required_token in projection
    for forbidden_token in (
        "forward_fill",
        "fill_null",
        "fill_nan",
        "for (row, execution_session)",
    ):
        assert forbidden_token not in projection


def test_metrics_runner_does_not_treat_strategy_feature_values_as_benchmark_prices(
    tmp_path: Path,
) -> None:
    manifest, root = _copied_v3_bundle(tmp_path)
    manifest_path = root / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(
        ValueError,
        match="benchmark.*no independent MarketDataBundle reference",
    ):
        MetricsRunnerAutorunner._benchmark_context(
            {
                "market_data_bundle_manifest": str(manifest_path),
                "benchmark_symbol": "^KS11",
            }
        )


def test_v3_replay_fails_closed_when_mapping_is_missing(tmp_path: Path) -> None:
    manifest, root = _copied_v3_bundle(tmp_path)
    manifest["tables"]["eligibility_mapping"] = None

    with pytest.raises(
        EngineServiceError,
        match="eligibility|reference streams",
    ):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


@pytest.mark.parametrize("mutation", ["ambiguous", "tampered"])
def test_v3_replay_fails_closed_for_resealed_invalid_mapping(
    tmp_path: Path,
    mutation: str,
) -> None:
    manifest, root = _copied_v3_bundle(tmp_path)
    spec = _table_spec(manifest, "eligibility_mapping")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    if mutation == "ambiguous":
        rows.insert(1, copy.deepcopy(rows[0]))
    else:
        rows[0]["eligible"] = False
        rows[0]["reason"] = "available_after_cutoff"
    _rewrite_and_reseal_table(
        manifest,
        root,
        "eligibility_mapping",
        rows,
        table.schema,
    )

    with pytest.raises(EngineServiceError, match="eligibility"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)
