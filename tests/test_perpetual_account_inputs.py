"""Account inputs stay separate from strategy features and cash evidence."""
from copy import deepcopy
import json
import hashlib
import os
from pathlib import Path
import shutil

import pytest

from dataloader.provider_ingress import _ProviderIngressMixin
from runtime_contracts.provider_authority import MarketDataContractError
from tests.test_binance_market_selection import request


def configured_request():
    raw = request()
    raw["provider_options"]["account_inputs"] = {
        "schema_version": "perpetual_account_inputs.v1", "mark_interval": "1m",
    }
    return raw


def test_account_inputs_are_explicit_in_native_payload(tmp_path):
    raw = configured_request()
    result = _ProviderIngressMixin._native_provider_ingress_payload(raw, provider="binance", output_root=tmp_path)
    assert result["account_inputs"] == raw["provider_options"]["account_inputs"]


@pytest.mark.parametrize("mutation", ["spot", "null", "unknown", "interval", "version"])
def test_invalid_account_input_selection_is_rejected(tmp_path, mutation):
    raw = deepcopy(configured_request())
    if mutation == "spot":
        raw["provider_options"]["market_type"] = "spot"
    elif mutation == "null":
        raw["provider_options"]["account_inputs"] = None
    elif mutation == "unknown":
        raw["provider_options"]["account_inputs"]["funding_rate"] = 0
    elif mutation == "interval":
        raw["provider_options"]["account_inputs"]["mark_interval"] = "1s"
    else:
        raw["provider_options"]["account_inputs"]["schema_version"] = "future.v99"
    with pytest.raises(MarketDataContractError, match="account_inputs"):
        _ProviderIngressMixin._native_provider_ingress_payload(raw, provider="binance", output_root=tmp_path)


def test_account_inputs_cannot_be_silently_ignored_by_python_provider():
    with pytest.raises(MarketDataContractError, match="account_inputs"):
        _ProviderIngressMixin._python_provider_ingress_request(
            {"provider_options": {"account_inputs": configured_request()["provider_options"]["account_inputs"]}},
            provider="yfinance", connector_id="yfinance_python_v1",
        )


@pytest.mark.parametrize("mutation", ["missing", "null", "schema", "interval", "window", "unrequested"])
def test_loader_rejects_incomplete_or_wrong_native_account_result(tmp_path, monkeypatch, mutation):
    from runtime_transport import rust_core_bridge
    raw = configured_request()
    response = {"market_type": "usdt_perpetual", "account_inputs": {
        **raw["provider_options"]["account_inputs"],
        "start_ms": 1735776000000, "end_exclusive_ms": 1736035200000,
    }}
    if mutation == "missing":
        response.pop("account_inputs")
    elif mutation == "null":
        response["account_inputs"] = None
    elif mutation == "schema":
        response["account_inputs"]["schema_version"] = "future.v99"
    elif mutation == "interval":
        response["account_inputs"]["mark_interval"] = "1h"
    elif mutation == "window":
        response["account_inputs"]["start_ms"] += 60000
    else:
        raw["provider_options"].pop("account_inputs")
    monkeypatch.setattr(rust_core_bridge, "run_binance_market_data_ingress_via_cli", lambda *a, **k: response)
    loader = _ProviderIngressMixin()
    monkeypatch.setattr(loader, "_issue_v3_ingress_capability", lambda **k: ({}, tmp_path), raising=False)
    with pytest.raises(MarketDataContractError, match="account_inputs"):
        loader._collect_v3_provider_descriptor(request=raw, provider="binance", feature_spec=None,
            observer=None, owned_roots=[], cancellation_check=lambda: False)


@pytest.mark.parametrize("selection", [None, {}, {"schema_version": "future.v99", "mark_interval": "1m"},
    {"schema_version": "perpetual_account_inputs.v1", "mark_interval": "1s"}])
def test_direct_rust_rejects_invalid_account_inputs_before_fetch(tmp_path, selection):
    from runtime_transport.rust_core_bridge import run_binance_market_data_ingress_via_cli
    payload = _ProviderIngressMixin._native_provider_ingress_payload(request(), provider="binance", output_root=tmp_path)
    payload["account_inputs"] = selection
    with pytest.raises(RuntimeError, match="account_inputs"):
        run_binance_market_data_ingress_via_cli(payload)
    assert not (tmp_path / "binance-native.parquet").exists()


@pytest.mark.skipif(os.environ.get("LO2CIN4BT_LIVE_BINANCE") != "1", reason="explicit live provider acceptance")
def test_live_account_inputs_seal_replay_and_tamper_rejection(tmp_path):
    from dataloader.market_data_loader import MultiAssetMarketDataLoader
    from runtime_transport.rust_core_bridge import run_market_data_bundle_v3_replay_via_cli
    repo = Path(__file__).resolve().parents[1]
    spec = json.loads((repo / "workspace/data/binance-usdt-perpetual-account-inputs.json").read_text(encoding="utf-8"))
    evidence = Path(os.environ.get("LO2CIN4BT_ACCOUNT_INPUT_EVIDENCE", str(tmp_path)))
    evidence.mkdir(parents=True, exist_ok=True)
    bundle = MultiAssetMarketDataLoader(repo_root=repo).load_bundle(spec, output_root=evidence / "sealed")
    manifest = bundle.read_manifest()
    desc = manifest["execution_stream"]["account_inputs"]
    pack = json.loads((bundle.manifest_path.parent / desc["path"]).read_text(encoding="utf-8"))
    assert pack["symbols"] == ["BTCUSDT", "ETHUSDT"]
    assert len(pack["marks"]) == 8640
    assert len(pack["funding"]) == 18
    assert pack["strategy_access"] == "forbidden"
    assert pack["publication_time_evidence"] == "not_provided_by_historical_api"
    assert any(row["funding_time_ms"] == 1735804800006 for row in pack["funding"])
    assert all(isinstance(row["rate"], str) for row in pack["funding"])
    replay = run_market_data_bundle_v3_replay_via_cli({
        "manifest": manifest, "bundle_root": str(bundle.manifest_path.parent), "batch_rows": 8192,
    }, timeout=120)
    altered = tmp_path / "tampered"
    shutil.copytree(bundle.manifest_path.parent, altered)
    path = altered / desc["path"]
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(RuntimeError, match="hash/size"):
        run_market_data_bundle_v3_replay_via_cli({"manifest": manifest, "bundle_root": str(altered), "batch_rows": 8192})
    missing = tmp_path / "missing"
    shutil.copytree(bundle.manifest_path.parent, missing, ignore=shutil.ignore_patterns(desc["path"]))
    with pytest.raises(RuntimeError, match="account_inputs"):
        run_market_data_bundle_v3_replay_via_cli({"manifest": manifest, "bundle_root": str(missing), "batch_rows": 8192})
    # Internally valid account data for a different window must not seal/replay
    # against these execution bars, even when its own hash is recomputed.
    shifted = tmp_path / "shifted"
    shutil.copytree(bundle.manifest_path.parent, shifted)
    shifted_pack = deepcopy(pack)
    for field in ("start_ms", "end_exclusive_ms"):
        shifted_pack[field] += 60000
    for row in shifted_pack["funding"]:
        row["funding_time_ms"] += 60000
    for row in shifted_pack["marks"]:
        for field in ("open_time_ms", "close_time_ms", "available_at_proxy_ms"):
            row[field] += 60000
    encoded = json.dumps(shifted_pack).encode()
    (shifted / desc["path"]).write_bytes(encoded)
    shifted_manifest = deepcopy(manifest)
    shifted_desc = shifted_manifest["execution_stream"]["account_inputs"]
    shifted_desc.update(start_ms=shifted_pack["start_ms"], end_exclusive_ms=shifted_pack["end_exclusive_ms"],
        byte_count=len(encoded), content_hash=hashlib.sha256(encoded).hexdigest())
    with pytest.raises(RuntimeError, match="account_inputs window does not match execution coverage"):
        run_market_data_bundle_v3_replay_via_cli({"manifest": shifted_manifest, "bundle_root": str(shifted), "batch_rows": 8192})
    (evidence / "acceptance.json").write_text(json.dumps({
        "manifest": str(bundle.manifest_path), "bundle_id": manifest["bundle_id"],
        "funding_events": len(pack["funding"]), "mark_bars": len(pack["marks"]),
        "descriptor": desc, "replay": replay, "tamper_rejected": True, "missing_rejected": True,
        "different_window_rejected": True,
        "scope": "sealed historical account inputs; perpetual ledger not implemented",
    }, indent=2), encoding="utf-8")


@pytest.mark.skipif(os.environ.get("LO2CIN4BT_LIVE_BINANCE") != "1", reason="explicit live provider acceptance")
def test_live_single_symbol_different_mark_interval(tmp_path):
    from dataloader.market_data_loader import MultiAssetMarketDataLoader
    repo = Path(__file__).resolve().parents[1]
    spec = json.loads((repo / "workspace/data/binance-usdt-perpetual-account-inputs.json").read_text(encoding="utf-8"))
    spec["symbols"] = ["ETHUSDT"]
    spec["end"] = "2025-01-03T00:00:00Z"
    spec["provider_options"]["account_inputs"]["mark_interval"] = "1h"
    evidence = Path(os.environ.get("LO2CIN4BT_ACCOUNT_INPUT_EVIDENCE", str(tmp_path))) / "single"
    bundle = MultiAssetMarketDataLoader(repo_root=repo).load_bundle(spec, output_root=evidence / "sealed")
    desc = bundle.read_manifest()["execution_stream"]["account_inputs"]
    pack = json.loads((bundle.manifest_path.parent / desc["path"]).read_text(encoding="utf-8"))
    assert len(pack["marks"]) == 24
    assert len(pack["funding"]) == 3
    assert pack["symbols"] == ["ETHUSDT"]
    assert desc["mark_interval"] == "1h"
    (evidence / "acceptance.json").write_text(json.dumps({"manifest": str(bundle.manifest_path),
        "descriptor": desc, "funding_events": 3, "mark_bars": 24}, indent=2), encoding="utf-8")
