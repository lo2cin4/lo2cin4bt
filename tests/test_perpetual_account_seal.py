"""Synthetic contract tests only: never market-data download acceptance."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import shutil

import pandas as pd
import pyarrow.parquet as pq
import pytest

from dataloader.market_data_bundle import ExecutionIngressArtifact, SessionWindow, build_v3_atomic_draft_manifest
from dataloader.market_data_loader import build_v3_atomic_ingress_seal_request
from runtime_transport import rust_core_bridge as bridge
from tests.support.v230_calendar_chain_fixture import _artifact_capability, _write_parquet


def test_synthetic_account_inputs_use_real_atomic_seal_and_replay(tmp_path):
    root = tmp_path / "ingress"
    root.mkdir()
    symbols = ["AAAUSDT", "BBBUSDT"]
    start = 1735776000000
    end = start + 120000
    execution_rows = []
    marks = []
    funding = []
    for symbol in symbols:
        funding.append({"symbol": symbol, "funding_time_ms": start + 60006,
            "rate": "-0.000000000000000001", "settlement_mark": "100", "rate_type": None})
        for index in range(2):
            opened = start + index * 60000
            closed = opened + 60000
            execution_rows.append({"source_row_id": f"fixture:{symbol}:{index}",
                "execution_stream_id": "execution_daily", "symbol": symbol, "session_label": "2025-01-02",
                "event_timestamp": pd.Timestamp(closed, unit="ms", tz="UTC"),
                "available_timestamp": pd.Timestamp(closed, unit="ms", tz="UTC"),
                "open": 100., "high": 101., "low": 99., "close": 100., "volume": 10.})
            marks.append({"symbol": symbol, "open_time_ms": opened, "close_time_ms": closed - 1,
                "available_at_proxy_ms": closed, "open": "100", "high": "101", "low": "99", "close": "100"})
    artifact = root / "execution_rows.parquet"
    _write_parquet(artifact, execution_rows)
    table = pq.read_table(artifact)
    pq.write_table(table.replace_schema_metadata({b"market_type": b"usdt_perpetual"}), artifact)
    pack = {"schema_version": "perpetual_account_inputs.v1", "provider_id": "binance",
        "market_type": "usdt_perpetual", "symbols": symbols, "start_ms": start, "end_exclusive_ms": end,
        "mark_interval": "1m", "retrieved_at_ms": end + 1, "strategy_access": "forbidden",
        "funding_time_policy": "exchange_settlement_time", "mark_time_policy": "bar_end_proxy",
        "publication_time_evidence": "not_provided_by_historical_api",
        "source_response_hash": hashlib.sha256(b"synthetic test fixture, not provider data").hexdigest(),
        "funding": funding, "marks": marks}
    encoded = json.dumps(pack).encode()
    desc = {"schema_version": pack["schema_version"], "path": "perpetual_account_inputs.json",
        "content_hash": hashlib.sha256(encoded).hexdigest(), "byte_count": len(encoded), "event_count": 6,
        "start_ms": start, "end_exclusive_ms": end, "mark_interval": "1m"}
    (root / desc["path"]).write_bytes(encoded)
    digest = hashlib.sha256(artifact.read_bytes()).hexdigest()
    execution = ExecutionIngressArtifact(artifact_root=root, artifact_relative_path=Path(artifact.name),
        content_hash=digest, capability=_artifact_capability(root, Path(artifact.name), digest, role="execution"),
        metadata_accounting={}, provider_id="binance", connector_id="binance_rust_v1",
        source_identity={"schema_version": "connector_source_identity.v1", "stream_role": "execution",
            "source_kind": "provider_bars", "canonical_source_id": "execution_daily", "provider_id": "binance",
            "connector_id": "binance_rust_v1", "market_type": "usdt_perpetual", "account_inputs": desc},
        session_windows=(SessionWindow.from_mapping({"session_label": "2025-01-02",
            "open_timestamp": "2025-01-02T00:00:00Z", "close_timestamp": "2025-01-03T00:00:00Z"}),),
        calendar_rules_version="synthetic-test-v1")
    request = build_v3_atomic_ingress_seal_request(execution, [])
    spec = {"symbols": symbols, "adjustment_policy": "raw", "session_model": {"calendar_id": "CRYPTO_24_7", "timezone": "UTC"},
        "execution_stream": {"stream_id": "execution_daily", "session_scope": "24x7",
            "bar_spec": {"step": 1, "unit": "minute"}, "timestamp_semantics": {"timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed", "availability_policy": "bar_close"}}, "external_features": []}
    draft = build_v3_atomic_draft_manifest(spec, request)
    output = tmp_path / "sealed"
    output.mkdir()
    result = bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(request, draft_manifest=draft, output_root=output)
    sealed = Path(result["bundle_root"])
    manifest = json.loads((sealed / "manifest.json").read_text())
    assert manifest["execution_stream"]["account_inputs"] == desc
    assert (sealed / desc["path"]).read_bytes() == encoded
    bridge.run_market_data_bundle_v3_replay_via_cli({"manifest": manifest, "bundle_root": str(sealed), "batch_rows": 8192})

    altered = tmp_path / "tampered"
    shutil.copytree(sealed, altered)
    (altered / desc["path"]).write_bytes(encoded + b" ")
    with pytest.raises(RuntimeError, match="hash/size"):
        bridge.run_market_data_bundle_v3_replay_via_cli({"manifest": manifest, "bundle_root": str(altered), "batch_rows": 8192})
    missing = tmp_path / "missing"
    shutil.copytree(sealed, missing, ignore=shutil.ignore_patterns(desc["path"]))
    with pytest.raises(RuntimeError, match="account_inputs"):
        bridge.run_market_data_bundle_v3_replay_via_cli({"manifest": manifest, "bundle_root": str(missing), "batch_rows": 8192})
    mismatch = deepcopy(draft)
    mismatch["execution_stream"]["account_inputs"]["content_hash"] = "0" * 64
    with pytest.raises(RuntimeError, match="account_inputs identity mismatch"):
        bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(request, draft_manifest=mismatch, output_root=output)

    shifted = deepcopy(pack)
    for key in ("start_ms", "end_exclusive_ms", "retrieved_at_ms"):
        shifted[key] += 60000
    for row in shifted["funding"]:
        row["funding_time_ms"] += 60000
    for row in shifted["marks"]:
        for key in ("open_time_ms", "close_time_ms", "available_at_proxy_ms"):
            row[key] += 60000
    shifted_bytes = json.dumps(shifted).encode()
    shifted_root = tmp_path / "shifted"
    shutil.copytree(sealed, shifted_root)
    (shifted_root / desc["path"]).write_bytes(shifted_bytes)
    shifted_manifest = deepcopy(manifest)
    shifted_manifest["execution_stream"]["account_inputs"].update(start_ms=start + 60000,
        end_exclusive_ms=end + 60000, content_hash=hashlib.sha256(shifted_bytes).hexdigest(), byte_count=len(shifted_bytes))
    with pytest.raises(RuntimeError, match="account_inputs window does not match execution coverage"):
        bridge.run_market_data_bundle_v3_replay_via_cli({"manifest": shifted_manifest, "bundle_root": str(shifted_root), "batch_rows": 8192})
