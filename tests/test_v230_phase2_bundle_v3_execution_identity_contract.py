from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from jsonschema import Draft202012Validator

from dataloader.market_data_bundle import (
    MarketDataBundleV3,
    SessionWindow,
    seal_execution_ingress_as_v3,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
V3_SCHEMA_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "market-data-bundle-v3.schema.json"
)
V3_EXAMPLE_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-bundle-v3.example.json"
)
V3_TABLE_ROOT = REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1"

EXECUTION_TIMESTAMP_SEMANTICS = {
    "timestamp_convention": "bar_close",
    "interval_boundary": "left_open_right_closed",
    "availability_policy": "bar_close",
}


def _manifest_example() -> dict[str, Any]:
    return json.loads(V3_EXAMPLE_PATH.read_text(encoding="utf-8"))


def test_v3_schema_requires_complete_execution_time_and_price_identity() -> None:
    schema = json.loads(V3_SCHEMA_PATH.read_text(encoding="utf-8"))
    validator = Draft202012Validator(schema)
    manifest = _manifest_example()
    assert list(validator.iter_errors(manifest)) == []

    execution = manifest["execution_stream"]
    assert execution["session_scope"] == "regular"
    assert execution["price_basis"] == "split_dividend_adjusted"
    assert execution["timestamp_semantics"] == EXECUTION_TIMESTAMP_SEMANTICS

    for field in ("session_scope", "price_basis", "timestamp_semantics"):
        invalid = copy.deepcopy(manifest)
        invalid["execution_stream"].pop(field, None)
        assert list(validator.iter_errors(invalid)), f"schema accepted missing {field}"

    for field in EXECUTION_TIMESTAMP_SEMANTICS:
        invalid = copy.deepcopy(manifest)
        invalid["execution_stream"]["timestamp_semantics"].pop(field)
        assert list(validator.iter_errors(invalid)), (
            f"schema accepted incomplete timestamp_semantics without {field}"
        )


def test_python_v3_seal_preserves_declared_execution_identity(
    monkeypatch: Any,
    tmp_path: Path,
) -> None:
    ingress = V3_TABLE_ROOT / "tables" / "execution_rows.parquet"
    sessions = pd.read_parquet(
        V3_TABLE_ROOT / "tables" / "session_windows_xnys.parquet"
    )
    windows = [
        SessionWindow(
            str(row.session_label),
            row.open_timestamp.isoformat().replace("+00:00", "Z"),
            row.close_timestamp.isoformat().replace("+00:00", "Z"),
        )
        for row in sessions.itertuples()
    ]

    def fake_rust_seal(
        draft_manifest: dict[str, Any],
        _ingress_root: Path,
        output_root: Path,
        **_: Any,
    ) -> dict[str, Any]:
        sealed_root = Path(output_root) / "fake-sealed-v3"
        sealed_root.mkdir()
        (sealed_root / "manifest.json").write_text(
            json.dumps(draft_manifest),
            encoding="utf-8",
        )
        return {"bundle_root": str(sealed_root)}

    monkeypatch.setattr(
        "dataloader.market_data_bundle.seal_market_data_bundle_v3",
        fake_rust_seal,
    )
    bundle = seal_execution_ingress_as_v3(
        ingress_path=ingress,
        session_windows=windows,
        spec={
            "symbols": ["SNDK"],
            "adjustment_policy": "split_dividend_adjusted",
            "execution_stream": {
                "stream_id": "execution_1d",
                "session_scope": "regular",
                "bar_spec": {"step": 1, "unit": "day"},
                "timestamp_semantics": EXECUTION_TIMESTAMP_SEMANTICS,
            },
            "session_model": {
                "calendar_id": "XNYS",
                "timezone": "America/New_York",
                "session_scope": "regular",
                "rules_version": "fixture-v1",
            },
        },
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        output_root=tmp_path,
    )

    execution = bundle.read_manifest()["execution_stream"]
    assert execution["session_scope"] == "regular"
    assert execution["price_basis"] == "split_dividend_adjusted"
    assert execution["timestamp_semantics"] == EXECUTION_TIMESTAMP_SEMANTICS


def test_v3_consumer_rejects_missing_timestamp_semantics_instead_of_defaulting_bar_open(
    tmp_path: Path,
) -> None:
    manifest = _manifest_example()
    manifest["execution_stream"].pop("timestamp_semantics", None)
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(Exception, match="timestamp_semantics"):
        MarketDataBundleV3.open(manifest_path)
