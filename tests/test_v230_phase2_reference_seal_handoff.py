from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq
import pytest

import dataloader.market_data_bundle as bundle_module
from dataloader.market_data_bundle import (
    ReferenceIngressArtifact,
    SessionWindow,
    seal_execution_ingress_as_v3,
    validate_market_data_bundle_v3_replay,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURE_ROOT = REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1"
FEATURE_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "external-feature-time-v1.example.json"
)


def _session_windows(path: Path) -> list[SessionWindow]:
    rows = pd.read_parquet(path)
    return [
        SessionWindow.from_mapping(
            {
                "session_label": row.session_label,
                "open_timestamp": row.open_timestamp,
                "close_timestamp": row.close_timestamp,
            }
        )
        for row in rows.itertuples(index=False)
    ]


def _execution_spec(feature: dict[str, object]) -> dict[str, object]:
    return {
        "symbols": ["SNDK"],
        "adjustment_policy": "split_dividend_adjusted",
        "external_features": [feature],
        "execution_stream": {
            "stream_id": "execution_1d",
            "session_scope": "regular",
            "bar_spec": {"step": 1, "unit": "day"},
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
            },
        },
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular",
            "rules_version": "fixture-2024-v1",
        },
    }


def _reference_artifact(
    feature: dict[str, object],
    *,
    connector_id: str = "yfinance_python_v1",
) -> ReferenceIngressArtifact:
    return ReferenceIngressArtifact(
        feature_spec=feature,
        ingress_path=(FIXTURE_ROOT / "tables" / "reference_market_direction.parquet"),
        connector_id=connector_id,
        session_windows=_session_windows(
            FIXTURE_ROOT / "tables" / "session_windows_xkrx.parquet"
        ),
        calendar_rules_version="fixture-2024-v1",
    )


def test_execution_and_reference_ingresses_are_sealed_by_one_rust_route(
    tmp_path: Path,
) -> None:
    feature = json.loads(FEATURE_PATH.read_text(encoding="utf-8"))
    execution_windows = _session_windows(
        FIXTURE_ROOT / "tables" / "session_windows_xnys.parquet"
    )

    bundle = seal_execution_ingress_as_v3(
        ingress_path=FIXTURE_ROOT / "tables" / "execution_rows.parquet",
        session_windows=execution_windows,
        spec=_execution_spec(feature),
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        reference_ingresses=[_reference_artifact(feature)],
        output_root=tmp_path,
        batch_rows=2,
    )

    manifest = bundle.read_manifest()
    assert [stream["feature_id"] for stream in manifest["reference_streams"]] == [
        "reference_market_direction"
    ]
    assert set(manifest["tables"]["reference_rows"]) == {"reference_market_direction"}
    assert set(manifest["tables"]["session_windows"]) == {"XNYS", "XKRX"}
    assert manifest["tables"]["eligibility_mapping"] is not None
    assert (
        manifest["lineage"]["source_units"]["eligibility_mapping"][0]["kind"]
        == "derived_table"
    )
    mapping_path = (
        bundle.manifest_path.parent / manifest["tables"]["eligibility_mapping"]["path"]
    )
    pd.testing.assert_frame_equal(
        pd.read_parquet(mapping_path),
        pd.read_parquet(FIXTURE_ROOT / "tables" / "eligibility_mapping.parquet"),
    )
    mapping_metadata = pq.ParquetFile(mapping_path).metadata
    assert (
        max(
            mapping_metadata.row_group(index).num_rows
            for index in range(mapping_metadata.num_row_groups)
        )
        <= 2
    )
    report = validate_market_data_bundle_v3_replay(
        manifest,
        bundle.manifest_path.parent,
        batch_rows=2,
    )
    assert report["status"] == "pass"


def test_declared_reference_cannot_be_omitted_before_rust_publish(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    feature = json.loads(FEATURE_PATH.read_text(encoding="utf-8"))
    monkeypatch.setattr(
        bundle_module,
        "seal_market_data_bundle_v3",
        lambda *_args, **_kwargs: pytest.fail("Rust seal must not be called"),
    )

    with pytest.raises(ValueError, match="must match exactly"):
        seal_execution_ingress_as_v3(
            ingress_path=FIXTURE_ROOT / "tables" / "execution_rows.parquet",
            session_windows=_session_windows(
                FIXTURE_ROOT / "tables" / "session_windows_xnys.parquet"
            ),
            spec=_execution_spec(feature),
            provider_id="yfinance",
            connector_id="yfinance_python_v1",
            reference_ingresses=[],
            output_root=tmp_path,
        )
    assert not list(tmp_path.glob("mdbv3-sha256-*"))


def test_reference_ingress_feature_identity_must_match_exactly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    feature = json.loads(FEATURE_PATH.read_text(encoding="utf-8"))
    mismatched = deepcopy(feature)
    mismatched["source"]["symbol"] = "^OTHER"
    monkeypatch.setattr(
        bundle_module,
        "seal_market_data_bundle_v3",
        lambda *_args, **_kwargs: pytest.fail("Rust seal must not be called"),
    )

    with pytest.raises(ValueError, match="does not exactly match declaration"):
        seal_execution_ingress_as_v3(
            ingress_path=FIXTURE_ROOT / "tables" / "execution_rows.parquet",
            session_windows=_session_windows(
                FIXTURE_ROOT / "tables" / "session_windows_xnys.parquet"
            ),
            spec=_execution_spec(feature),
            provider_id="yfinance",
            connector_id="yfinance_python_v1",
            reference_ingresses=[_reference_artifact(mismatched)],
            output_root=tmp_path,
        )
    assert not list(tmp_path.glob("mdbv3-sha256-*"))


def test_reference_ingress_connector_must_match_single_provider_authority(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    feature = json.loads(FEATURE_PATH.read_text(encoding="utf-8"))
    monkeypatch.setattr(
        bundle_module,
        "seal_market_data_bundle_v3",
        lambda *_args, **_kwargs: pytest.fail("Rust seal must not be called"),
    )

    with pytest.raises(ValueError, match="connector mismatch"):
        seal_execution_ingress_as_v3(
            ingress_path=FIXTURE_ROOT / "tables" / "execution_rows.parquet",
            session_windows=_session_windows(
                FIXTURE_ROOT / "tables" / "session_windows_xnys.parquet"
            ),
            spec=_execution_spec(feature),
            provider_id="yfinance",
            connector_id="yfinance_python_v1",
            reference_ingresses=[
                _reference_artifact(feature, connector_id="csv_rust_v1")
            ],
            output_root=tmp_path,
        )
    assert not list(tmp_path.glob("mdbv3-sha256-*"))


def test_reference_ingress_feature_may_only_be_supplied_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    feature = json.loads(FEATURE_PATH.read_text(encoding="utf-8"))
    artifact = _reference_artifact(feature)
    monkeypatch.setattr(
        bundle_module,
        "seal_market_data_bundle_v3",
        lambda *_args, **_kwargs: pytest.fail("Rust seal must not be called"),
    )

    with pytest.raises(ValueError, match="duplicate v3 reference ingress"):
        seal_execution_ingress_as_v3(
            ingress_path=FIXTURE_ROOT / "tables" / "execution_rows.parquet",
            session_windows=_session_windows(
                FIXTURE_ROOT / "tables" / "session_windows_xnys.parquet"
            ),
            spec=_execution_spec(feature),
            provider_id="yfinance",
            connector_id="yfinance_python_v1",
            reference_ingresses=[artifact, artifact],
            output_root=tmp_path,
        )
    assert not list(tmp_path.glob("mdbv3-sha256-*"))
