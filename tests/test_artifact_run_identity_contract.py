from __future__ import annotations

from pathlib import Path
import re

import pytest


def test_canonical_artifact_run_identity_accepts_real_matrix_shape() -> None:
    from utils.filename_utils import (
        artifact_run_id_from_canonical_id,
        validate_artifact_run_identity,
    )

    canonical_id = (
        "btcusdt_binance_daily_price_n_m_sma_matrix:"
        "parameter_matrix:fixed"
    )

    storage_id = artifact_run_id_from_canonical_id(canonical_id)

    assert len(storage_id) <= 96
    assert re.fullmatch(r"[0-9A-Za-z_]+", storage_id)
    assert storage_id.startswith(
        "btcusdt_binance_daily_price_n_m_sma_matrix_parameter_matrix_fixed_"
    )
    assert artifact_run_id_from_canonical_id(
        "strategy.a-b+c:parameter_matrix:fixed"
    ).startswith(
        "strategy_a_b_c_parameter_matrix_fixed_"
    )
    assert storage_id != (
        "btcusdt_binance_daily_price_n_m_sma_matrix_parameter_matrix_fixed"
    )
    assert validate_artifact_run_identity(
        canonical_id,
        storage_id,
    ) == storage_id


def test_artifact_storage_identity_keeps_slug_collisions_distinct() -> None:
    from utils.filename_utils import artifact_run_id_from_canonical_id

    assert artifact_run_id_from_canonical_id("strategy:a_b") != (
        artifact_run_id_from_canonical_id("strategy_a_b")
    )


def test_artifact_storage_identity_keeps_existing_safe_short_id_readable() -> None:
    from utils.filename_utils import artifact_run_id_from_canonical_id

    assert artifact_run_id_from_canonical_id("legacy_run_01") == "legacy_run_01"


def test_artifact_storage_identity_is_bounded_deterministic_and_rust_stable() -> None:
    from utils.filename_utils import artifact_run_id_from_canonical_id

    canonical_id = "long_strategy_" + ("segment:" * 40) + "fixed"
    storage_id = artifact_run_id_from_canonical_id(canonical_id)

    def rust_slug(value: str) -> str:
        return re.sub(r"_+", "_", re.sub(r"[^0-9A-Za-z]+", "_", value)).strip("_")

    assert len(storage_id) <= 96
    assert artifact_run_id_from_canonical_id(canonical_id) == storage_id
    assert rust_slug(storage_id) == storage_id
    assert storage_id.startswith("long_strategy_segment_")


def test_artifact_storage_identity_bounds_long_already_safe_id() -> None:
    from utils.filename_utils import artifact_run_id_from_canonical_id

    canonical_id = "safe_" + ("x" * 200)
    storage_id = artifact_run_id_from_canonical_id(canonical_id)

    assert len(storage_id) <= 96
    assert storage_id.startswith("safe_x")
    assert artifact_run_id_from_canonical_id(canonical_id) == storage_id


def test_artifact_run_identity_rejects_different_run() -> None:
    from utils.filename_utils import validate_artifact_run_identity

    with pytest.raises(ValueError, match="run identity"):
        validate_artifact_run_identity(
            "btcusdt_binance_daily_price_n_m_sma_matrix:parameter_matrix:fixed",
            "other_run_parameter_matrix_fixed",
        )


def test_artifact_run_identity_keeps_known_slug_collisions_distinct() -> None:
    from utils.filename_utils import (
        artifact_run_id_from_canonical_id,
        validate_artifact_run_identity,
    )

    canonical_id = "strategy-a:parameter_matrix:fixed"
    other_canonical_id = "strategy_a:parameter_matrix:fixed"
    storage_id = artifact_run_id_from_canonical_id(canonical_id)

    assert validate_artifact_run_identity(
        canonical_id,
        storage_id,
        known_canonical_ids=(other_canonical_id,),
    ) == storage_id


def test_summary_only_validator_accepts_canonical_run_id_and_keeps_fail_closed(
    tmp_path: Path,
) -> None:
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )
    from utils.filename_utils import artifact_run_id_from_canonical_id

    table_path = tmp_path / "equity_curve.parquet"
    table_path.write_bytes(b"parquet-placeholder")
    canonical_id = "matrix_strategy:parameter_matrix:fixed"
    bundle = {
        "schema_version": "rust_portfolio_result_bundle.v1",
        "artifact_type": "rust_single_asset_signal_matrix_bundle",
        "run_id": artifact_run_id_from_canonical_id(canonical_id),
        "candidate_count": 1,
        "bundle_paths": {"equity_curve": str(table_path)},
    }
    variants = [{"config": {"strategy_id": canonical_id}}]

    UnifiedBacktestRunnerBacktester._validate_summary_only_artifact_bundle(
        artifact_bundle=bundle,
        descriptors=[{}],
        variants=variants,
        run_id_base=canonical_id,
        storage_run_id=artifact_run_id_from_canonical_id(canonical_id),
        output_root=tmp_path,
    )
