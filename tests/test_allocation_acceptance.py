"""Dedicated allocation acceptance: real admission, CSV ingress and Rust producer."""

import json
import os
import subprocess
import pytest
from pathlib import Path
from tests.support.allocation_fixture import prepare
from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import (
    preflight_execution_capability,
)
from dataloader.market_data_loader import market_data_spec_from_requirements


def _short_temp_root():
    # Keep Windows test artifacts in the project's short local cache.
    if os.name != "nt":
        return None
    root = Path(__file__).resolve().parents[2] / ".cache" / "test-tmp"
    root.mkdir(parents=True, exist_ok=True)
    return root


@pytest.fixture(scope="module")
def produced_allocation():
    import tempfile
    import os

    tmp_path = Path(
        tempfile.mkdtemp(prefix="lo2a22", dir=_short_temp_root())
    )
    config = json.loads(prepare(tmp_path).read_text(encoding="utf-8"))
    request = build_engine_request(config)
    preflight_execution_capability(request)
    spec = market_data_spec_from_requirements(
        request["data_requirements"], request["strategy"]["stream_binding"]
    )
    assert spec["execution_stream"]["source"] == {
        "kind": "external",
        "provider_id": "csv",
    }
    from app.runtime.runtime import AppRuntimeService

    result = AppRuntimeService(tmp_path).run_autorunner_config(
        str(tmp_path / "workspace/runs/allocation-22a.json"), lambda *_: None
    )
    assert result["status"] == "completed", result
    exe = tmp_path / ("oracle.exe" if os.name == "nt" else "oracle")
    subprocess.run(
        [
            os.environ.get("RUSTC", "rustc"),
            "--edition",
            "2024",
            str(Path(__file__).parent / "support/allocation_oracle.rs"),
            "-o",
            str(exe),
        ],
        check=True,
    )
    return tmp_path, result["run_id"], exe


def test_allocation_local_csv_admission_and_saved_oracle(produced_allocation):
    from tests.support.allocation_checks import verify_saved

    root, run_id, exe = produced_allocation
    out = os.environ.get("LO2CIN4BT_ALLOCATION_EVIDENCE")
    evidence = Path(out) / "pytest-saved-oracle.json" if out else None
    verify_saved(root, run_id, exe, evidence)


@pytest.mark.parametrize("field", ["Equity_value", "Trade_cost", "Contribution_VTI"])
def test_independent_oracle_rejects_tampered_results(produced_allocation, field):
    from tests.support.allocation_checks import verify_saved
    import pandas as pd

    root, run_id, exe = produced_allocation
    manifest = json.loads(
        (root / f"outputs/app/artifact_manifests/{run_id}.json").read_text()
    )
    paths = [
        Path(x["path"])
        for x in manifest["artifacts"]
        if x["artifact_type"]
        in {
            "portfolio_equity_curve_parquet",
            "portfolio_execution_equity_curve_parquet",
        }
    ]
    original = {p: p.read_bytes() for p in paths}
    try:
        for p in paths:
            table = pd.read_parquet(p)
            table.loc[2, field] += 0.01
            table.to_parquet(p, index=False)
        with pytest.raises(AssertionError) as caught:
            verify_saved(root, run_id, exe)
        packet = caught.value.args[0]
        assert isinstance(packet, dict)
        assert packet["field"] == (
            "2/Trade_cost" if field == "Trade_cost" else "2/VTI/" + field
        )
        assert packet["actual"] != packet["expected"] and packet["pass_"] is False
        out = os.environ.get("LO2CIN4BT_ALLOCATION_EVIDENCE")
        if out:
            with (Path(out) / ("tamper-" + field + ".json")).open("x") as handle:
                json.dump(packet, handle, indent=2)
    finally:
        for p, content in original.items():
            p.write_bytes(content)


def test_five_asset_names_fit_deployed_windows_root():
    from app.api.labels import canonical_artifact_filename

    identity = dict(
        workflow="backtest",
        date="20260907",
        asset="VTI-AVUV-VXUS-SGOL-DBMF",
        factor_slug="PORTFOLIO",
        strategy_slug="strategy",
        mode="single",
        short_id="abc123",
    )
    parent = "X:/deployment/project/Repo/outputs/app/run_snapshots/20260907_123456789abc/managed_artifacts/portfolio/"
    names = [
        canonical_artifact_filename(
            identity=identity,
            artifact_type="portfolio_execution_equity_curve_parquet",
            source_name=f"allocation_22a_single_backtest_fixed_execution_equity_curve{x}.parquet",
            suffix="",
        )
        for x in ("", "_other")
    ]
    assert len(set(names)) == 2
    for name in names:
        assert "portfolio-execution-equity" in name
        assert name.endswith("_abc123.parquet")
        assert len(parent + name) <= 240, (len(parent + name), parent + name)


def test_saved_allocation_metadata_paths_stay_resolvable():
    # Exercise the production rename boundary in isolation, with a real file.
    import tempfile
    import os
    from types import SimpleNamespace
    from app.runtime.runtime import AppRuntimeService

    root = Path(
        tempfile.mkdtemp(prefix="lo2a22", dir=_short_temp_root())
    )
    config_path = prepare(root)
    config = json.loads(config_path.read_text())
    folder = (
        root
        / "outputs/app/run_snapshots/20260907_123456789abc/managed_artifacts/portfolio"
    )
    folder.mkdir(parents=True)
    source = folder / "allocation_22a_equity_curve.parquet"
    source.write_bytes(b"rename-contract")
    metadata = folder / "allocation_22a_metadata.json"
    metadata.write_text(
        json.dumps(
            {
                "schema_version": "canonical_result_bundle.v1",
                "bundle_paths": {"equity_curve": str(source)},
                "artifact_paths": [str(source)],
            }
        )
    )
    result = AppRuntimeService(root)._normalize_managed_artifact_names(
        run_id="20260907_123456789abc",
        module="autorunner",
        config_file=config_path,
        config_data=SimpleNamespace(raw_config=config),
        artifacts=[source, metadata],
    )
    saved = json.loads(next(p for p in result if p.suffix == ".json").read_text())
    assert Path(saved["bundle_paths"]["equity_curve"]).is_file()
    assert all(Path(p).is_file() for p in saved["artifact_paths"])


@pytest.mark.parametrize(
    "damage", ["nan", "candidate", "time", "extra_asset", "duplicate"]
)
def test_independent_ledger_integrity_rejects_damage(produced_allocation, damage):
    import csv
    import io
    import pandas as pd
    from tests.support.allocation_integrity import validate_ledgers
    from tests.support.allocation_checks import compare

    root, run_id, exe = produced_allocation
    manifest = json.loads(
        (root / f"outputs/app/artifact_manifests/{run_id}.json").read_text()
    )
    metadata = json.loads(
        next(
            Path(x["path"])
            for x in manifest["artifacts"]
            if x["artifact_type"] == "portfolio_metadata_json"
        ).read_text()
    )
    frames = [
        pd.read_parquet(metadata["bundle_paths"][role])
        for role in [
            "asset_pnl_ledger",
            "asset_fill_ledger",
            "asset_trade_ledger",
            "asset_ledger_summary",
        ]
    ]
    expected = list(
        csv.DictReader(
            io.StringIO(
                subprocess.check_output(
                    [
                        str(exe),
                        str(root / "workspace/datasets/close.csv"),
                        ".25,.10,.20,.15,.10",
                        ".0015",
                    ],
                    text=True,
                )
            )
        )
    )
    validate_ledgers(*frames, expected, [], compare)
    pnl = frames[0].copy()
    reason = {
        "nan": "finite/Gross_pnl",
        "candidate": "candidate",
        "time": "time",
        "extra_asset": "assets",
        "duplicate": "sequence",
    }[damage]
    if damage == "nan":
        pnl.loc[0, "Gross_pnl"] = float("nan")
    elif damage == "candidate":
        pnl.loc[0, "Backtest_id"] = "other:single_backtest:fixed"
    elif damage == "time":
        pnl.loc[0, "Time"] = "2024-01-02"
    elif damage == "extra_asset":
        pnl.loc[0, "Asset"] = "EXTRA"
    else:
        pnl = pd.concat([pnl, pnl.iloc[[0]]], ignore_index=True)
    with pytest.raises(AssertionError, match="ledger/pnl/" + reason):
        validate_ledgers(pnl, *frames[1:], expected, [], compare)


@pytest.mark.parametrize("damage", ["normalized_fee", "raw_close"])
def test_saved_input_binding_rejects_drift(produced_allocation, damage):
    from tests.support.allocation_integrity import bind_inputs

    root, run_id, _ = produced_allocation
    bind_inputs(root, run_id)
    path = root / (
        f"outputs/app/run_snapshots/{run_id}/strategy_run.json"
        if damage == "normalized_fee"
        else "workspace/datasets/close.csv"
    )
    original = path.read_bytes()
    try:
        if damage == "normalized_fee":
            content = json.loads(original)
            content["fill_model"]["cost"]["transaction_cost"] = 0.002
            path.write_text(json.dumps(content))
        else:
            path.write_text(original.decode().replace(",100,", ",100.01,", 1))
        with pytest.raises(
            AssertionError,
            match="input/fee" if damage == "normalized_fee" else "input/sealed_close",
        ):
            bind_inputs(root, run_id)
    finally:
        path.write_bytes(original)
