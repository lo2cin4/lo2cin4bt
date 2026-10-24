"""Bounded saved-source adapter fixtures. Rust/MDB CLI boundaries are mocked."""

import copy
import json
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from tests.test_perpetual_equity_report import (
    saved as saved,
)  # pytest fixture re-export
from tests.v230_contract_oracle import logical_rows_hash
from app.api.cash_financial_detail_contract import CashFinancialDetailError


@pytest.fixture
def reference_reader(saved, monkeypatch, tmp_path):  # noqa: F811 - pytest injects imported fixture by name
    from dataloader import market_data_bundle as mdb
    from runtime_transport import rust_core_bridge as bridge

    digest = "a" * 64
    bundle_id = "mdbv3-sha256-" + digest
    root = tmp_path / "market_data_bundle" / bundle_id
    root.mkdir(parents=True)
    times = [
        pd.Timestamp("2026-01-02T00:00:00Z") + pd.Timedelta(minutes=i)
        for i in range(203)
    ]
    for i, row in enumerate(saved.rows):
        row["observation_time_ns"] = str(times[i].value)
    saved.result.update(
        source_bundle_id=bundle_id, source_content_hash=digest, request_hash="c" * 64
    )
    saved.publish()
    rows = [
        dict(
            feature_id="independent_feature",
            symbol="GENERIC",
            value=2.0,
            event_timestamp=t,
            available_timestamp=t,
            source_session_label="2026-01-02",
            source_row_id=str(i),
        )
        for i, t in enumerate(times[1:])
    ]
    path = root / "reference.parquet"
    table = pa.Table.from_pylist(rows)
    for name in ("event_timestamp", "available_timestamp"):
        j = table.schema.get_field_index(name)
        table = table.set_column(
            j, name, table.column(j).cast(pa.timestamp("ns", tz="UTC"))
        )
    pq.write_table(table, path, row_group_size=51)
    fields = [
        dict(
            name=f.name,
            arrow_type="timestamp_ns_utc"
            if pa.types.is_timestamp(f.type)
            else "float64"
            if pa.types.is_floating(f.type)
            else "utf8",
            nullable=False,
            semantic_role=f.name,
        )
        for f in table.schema
    ]
    spec = dict(
        path=path.name,
        row_count=len(rows),
        ordered_fields=fields,
        logical_rows_hash=logical_rows_hash(table.to_pylist(), fields),
    )
    benchmark = dict(provider="provider", symbol="GENERIC")
    stream = dict(
        feature_id="independent_feature",
        source=dict(provider_id="provider", symbol="GENERIC"),
        table="reference",
        availability_identity={"max_age": "PT1M"},
        feature_identity={"field": "close"},
    )
    manifest = dict(
        bundle_id=bundle_id,
        seal={"content_hash": digest},
        reference_streams=[stream],
        tables={"reference_rows": {"reference": spec}},
    )
    manifest_path = root / "manifest.json"

    def save_manifest():
        manifest_path.write_text(json.dumps(manifest))

    save_manifest()
    config = tmp_path / "strategy_run.json"
    config.write_text(json.dumps({"data": {"benchmark": benchmark}}))
    (tmp_path / "market_data_bundle_ref.json").write_text(
        json.dumps(
            dict(
                bundle_id=bundle_id,
                content_hash=digest,
                manifest_path="ignored/foreign",
            )
        )
    )
    collection = tmp_path / "requests.json"
    request = dict(
        strategy={"strategy_id": "candidate"},
        request_hash="c" * 64,
        simulation={"perpetual_execution_spec": saved.result["execution_spec"]},
        data_requirements={"benchmark": benchmark},
    )
    collection.write_text(json.dumps([request]))
    store = saved.reader.registry.result_packages
    store.publish(
        run_id="run",
        workflow="single_backtest",
        candidates=[{"candidate_id": "candidate"}],
        artifacts=[
            dict(
                path=saved.table,
                artifact_type="perpetual_valuation_series.v1",
                schema_version="perpetual_valuation_series.v1",
                row_count=len(saved.rows),
                candidate_id="candidate",
            ),
            dict(
                path=saved.native,
                artifact_type="perpetual_backtest_result.v1",
                schema_version="perpetual_backtest_result.v1",
                row_count=1,
                candidate_id="candidate",
            ),
            dict(
                path=saved.index,
                artifact_type="candidate_index",
                schema_version="1.0",
                row_count=1,
            ),
            dict(
                path=collection,
                artifact_type="request_collection",
                schema_version="engine_request.v2",
                row_count=1,
            ),
        ],
    )
    registry = saved.reader.registry
    registry.app_paths = {"root": tmp_path}
    registry.load_registry_entry = lambda run: dict(
        market_data_bundle_id=bundle_id,
        market_data_bundle_hash=digest,
        replay_request_collection="requests.json",
    )
    # Schema/replay validation belongs to the existing MDB validator. This
    # fixture verifies that the adapter invokes it and respects its rejection.
    monkeypatch.setattr(
        mdb.MarketDataBundleV3,
        "open",
        lambda p: SimpleNamespace(read_manifest=lambda: manifest),
    )
    monkeypatch.setattr(mdb, "_validate_v3_reference_requirements", lambda **kw: None)

    def replay(manifest, bundle_root, **kwargs):
        actual = pq.read_table(path).to_pylist()
        if logical_rows_hash(actual, fields) != spec["logical_rows_hash"]:
            raise ValueError("tampered reference logical hash")
        return dict(status="pass", bundle_id=bundle_id, content_hash=digest)

    monkeypatch.setattr(mdb, "validate_market_data_bundle_v3_replay", replay)
    calls = []
    fault = {"key": None}

    def project(payload, **kwargs):
        calls.append(copy.deepcopy(payload))
        values = payload["valuations"]
        refs = payload["references"]
        result = {
            k: payload[k]
            for k in (
                "run_id",
                "candidate_id",
                "valuation_source_hash",
                "reference_source_hash",
                "feature_id",
                "provider",
                "symbol",
                "max_age_ns",
            )
        }
        result.update(
            schema_version="market_price_reference.v1",
            available=True,
            reason=None,
            tradable=False,
            base=100,
            definitions={"kind": "nontradable"},
            valuation_row_count=len(values),
            reference_row_count=len(refs),
            common_count=len(refs),
            missing_count=1,
            missing_reasons={"opening_anchor_not_comparison_point": 1},
            first_common_time_ns=values[1]["observation_time_ns"],
            last_common_time_ns=values[-1]["observation_time_ns"],
            display_points=[
                dict(
                    row_index=i,
                    observation_time_ns=values[i]["observation_time_ns"],
                    session_label=values[i]["session_label"],
                    reference_row_index=None if i == 0 else i - 1,
                    market_index=None if i == 0 else 100.0,
                    strategy_index=None if i == 0 else 100.0,
                    missing_reason="opening_anchor_not_comparison_point"
                    if i == 0
                    else None,
                    missing_rows_before=0,
                )
                for i in (0, 1, len(values) - 1)
            ],
        )
        if fault["key"]:
            result[fault["key"]] = "wrong"
        return result

    monkeypatch.setattr(bridge, "run_market_price_reference_via_cli", project)
    return SimpleNamespace(
        saved=saved,
        config=config,
        manifest=manifest,
        save_manifest=save_manifest,
        path=path,
        calls=calls,
        fault=fault,
        load=lambda: saved.reader.load_market_price_reference(
            "run",
            "candidate",
            metadata={
                "schema_version": "shared_matrix_artifact_metadata.v2",
                "index_path": str(saved.index),
            },
        ),
    )


def test_full_verified_sources_exact_payload_and_lazy_operation(reference_reader):
    r = reference_reader
    result = r.load()
    payload = r.calls[0]
    assert result["available"] and result["tradable"] is False
    assert len(payload["valuations"]) == 203 and len(payload["references"]) == 202
    assert payload["max_age_ns"] == "60000000000" and payload["provider"] == "provider"
    assert (
        payload["reference_source_hash"]
        == r.manifest["tables"]["reference_rows"]["reference"]["logical_rows_hash"]
    )
    assert payload["valuations"][0]["opening_equity_anchor"] is True
    assert payload["valuations"][0]["equity_atoms"] == "9007199254740993"
    assert set(payload["references"][0]) == {
        "event_time_ns",
        "available_time_ns",
        "source_session_label",
        "value",
    }


@pytest.mark.parametrize(
    "mode,reason",
    [
        ("no_config", "benchmark_not_configured"),
        ("missing", "benchmark_reference_missing"),
        ("duplicate", "benchmark_reference_ambiguous"),
        ("budget", "reference_budget_exceeded"),
    ],
)
def test_missing_ambiguous_and_budget_are_unavailable(reference_reader, mode, reason):
    r = reference_reader
    if mode == "no_config":
        r.config.write_text(json.dumps({"data": {}}))
    if mode == "missing":
        r.manifest["reference_streams"] = []
    if mode == "duplicate":
        r.manifest["reference_streams"] *= 2
    if mode == "budget":
        r.manifest["tables"]["reference_rows"]["reference"]["row_count"] = 200001
    r.save_manifest()
    result = r.load()
    assert result["available"] is False and result["reason"] == reason and not r.calls


@pytest.mark.parametrize("source", ["valuation", "reference"])
def test_tampered_source_rejected_before_projection(reference_reader, source):
    r = reference_reader
    if source == "valuation":
        with r.saved.table.open("ab") as stream:
            stream.write(b"tamper")
    else:
        table = pq.read_table(r.path)
        j = table.schema.get_field_index("value")
        table = table.set_column(j, "value", pa.array([3.0] * table.num_rows))
        pq.write_table(table, r.path)
    with pytest.raises(CashFinancialDetailError):
        r.load()
    assert not r.calls


@pytest.mark.parametrize(
    "key", ["candidate_id", "reference_source_hash", "valuation_row_count", "tradable"]
)
def test_rust_identity_and_counts_fail_closed(reference_reader, key):
    reference_reader.fault["key"] = key
    with pytest.raises(CashFinancialDetailError):
        reference_reader.load()


@pytest.mark.parametrize("operation", ["market_price_reference", "plot_bundle"])
def test_bounded_reference_fast_json_preserves_wire_and_rejects_before_pipe(
    monkeypatch, operation
):
    import io
    import json
    from runtime_transport import EngineServiceClient, EngineServiceError

    envelope = {
        "operation": operation,
        "request_id": "身份🙂",
        "deadline_unix_ms": 123456789,
        "payload": {
            "source_hash": "a" * 64,
            "rows": ["測試🙂", 0.1, -0.0, 9007199254740993],
        },
    }
    dumps = json.dumps
    expected = dumps(envelope, ensure_ascii=False, separators=(",", ":"))
    encoded_size = len(expected.encode("utf-8"))
    calls = []

    def encode(*args, **kwargs):
        calls.append(kwargs)
        return dumps(*args, **kwargs)

    monkeypatch.setattr(json, "dumps", encode)
    pipe = io.StringIO()

    class Process:
        stdin = pipe

        def poll(self):
            return None

    client = EngineServiceClient(lambda: None, availability_check=lambda: True)
    client._write(Process(), envelope, max_payload_bytes=encoded_size)
    assert pipe.getvalue() == expected + "\n"
    assert json.loads(pipe.getvalue()) == envelope
    assert bool(calls) is (operation == "market_price_reference")
    pipe.seek(0)
    pipe.truncate()
    with pytest.raises(EngineServiceError) as error:
        client._write(Process(), envelope, max_payload_bytes=encoded_size - 1)
    assert error.value.code == "request_payload_too_large" and pipe.getvalue() == ""


def test_market_reference_bridge_supplies_bounded_payload_budget(monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    calls = []
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda *a, **k: calls.append((a, k)) or {},
    )
    bridge.run_market_price_reference_via_cli({"identity": "unchanged"}, timeout=30)
    assert calls == [
        (
            ("market_price_reference", {"identity": "unchanged"}),
            {"timeout": 30, "max_payload_bytes": 64 * 1024 * 1024},
        )
    ]


def test_narrow_bridge_wrapper_uses_only_new_operation(monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    calls = []
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda op, payload, **kw: calls.append((op, payload, kw)) or {"ok": True},
    )
    assert bridge.run_market_price_reference_via_cli({"fixture": True}, timeout=7) == {
        "ok": True
    }
    assert calls == [
        (
            "market_price_reference",
            {"fixture": True},
            {"timeout": 7, "max_payload_bytes": 64 * 1024 * 1024},
        )
    ]
