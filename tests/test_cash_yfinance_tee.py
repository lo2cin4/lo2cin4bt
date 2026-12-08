from __future__ import annotations

import hashlib
import importlib
import json
from pathlib import Path
import subprocess
import struct
from typing import Any

import pandas as pd
import pyarrow.parquet as pq
import pytest

from dataloader.atomic_ingress_handoff import (
    _validate_v3_atomic_ingress_payload,
    build_v3_atomic_ingress_seal_request,
    materialize_v3_atomic_ingress_seal_request,
)
from dataloader.connectors.arrow_ingress import run_python_arrow_ingress
from dataloader.market_data_bundle import (
    V3_HANDOFF_METADATA_MAX_BYTES,
    V3_HANDOFF_METADATA_MAX_ROWS,
    build_v3_atomic_draft_manifest,
)
from dataloader.market_data_loader import MultiAssetMarketDataLoader
from runtime_transport import EngineServiceClient
from runtime_transport import rust_core_bridge
from tests.support.v230_calendar_chain_fixture import explicit_engine_binary


def _request(output_root: Path) -> dict[str, Any]:
    return {
        "request_id": "cash-v3-yfinance-test",
        "provider_id": "yfinance",
        "connector_id": "yfinance_python_v1",
        "stream_role": "execution",
        "canonical_source_id": "execution_daily",
        "window": {
            "start": "2024-01-02T00:00:00Z",
            "end_exclusive": "2024-01-05T00:00:00Z",
            "boundary": "left_closed_right_open",
        },
        "symbols": ["AAA", "BBB"],
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "timestamp_semantics": {
            "timestamp_convention": "bar_close",
            "interval_boundary": "left_open_right_closed",
            "availability_policy": "bar_close",
        },
        "price_basis": "raw",
        "source_calendar_id": "XNYS",
        "native_timezone": "America/New_York",
        "start_policy": "",
        "cash_quantity_capability": {
            "schema_version": "cash_quantity_execution.v3",
            "base_currency": "USD",
            "price_basis": "raw_tradable",
            "price_scale": 2,
            "price_increment": 1,
            "quantity_scale": 0,
            "quantity_increment": 1,
            "money_scale": 2,
            "money_increment": 1,
            "raw_price_source": {
                "basis": "raw_tradable",
                "corporate_action_policy": "reject_if_unresolved",
                "source_identity": "yfinance:daily:ohlcv",
            },
            "settlement_currency_source": {
                "source_identity": "declared:USD",
            },
            "capacity_policy": {
                "kind": "prior_completed_bar",
                "quantity_field": "volume",
            },
        },
        "instrument_terms": [
            {
                "symbol": symbol,
                "instrument_id": f"instrument:{symbol}",
                "settlement_currency": "USD",
                "corporate_action_status": "none",
            }
            for symbol in ("AAA", "BBB")
        ],
        "cash_evidence_ownership_capability": {
            "schema_version": "loader_connector_ownership_capability.v1",
            "ownership_token": "loader-cap-cash-token-test",
            "allocator_root": str(output_root),
            "stream_role": "execution",
            "canonical_source_id": "execution_daily",
            "cleanup_authority": "exact_allocator_issued_root_only",
        },
        "cash_evidence_output_root": str(output_root),
    }


def _native_frame(symbols: list[str], start: Any) -> pd.DataFrame:
    index = pd.DatetimeIndex(
        [pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03"), pd.Timestamp("2024-01-04")]
    )
    fields = ["Open", "High", "Low", "Close", "Volume"]
    rows = []
    for day in range(len(index)):
        rows.append(
            [
                value
                for value in (100.0 + day, 105.0 + day, 99.0 + day, 102.0 + day, 10.0 + day)
                for _symbol in symbols
            ]
        )
    # yfinance commonly uses either (field, symbol) or (symbol, field).
    return pd.DataFrame(rows, index=index, columns=pd.MultiIndex.from_product([fields, symbols]))


def test_yfinance_reuses_source_cache_under_a_long_path(tmp_path: Path) -> None:
    from dataloader.connectors.yfinance_connector import _download

    root = tmp_path / ("provider-" + "a" * 110) / ("cache-" + "b" * 110)
    request = _request(tmp_path)
    request["provider_source_cache_root"] = str(root)
    unit = {"window": request["window"]}
    symbols = request["symbols"]

    class FakeClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            return _native_frame(list(kwargs["tickers"]), kwargs["start"])

    downloaded = _download(FakeClient(), request, unit, symbols)
    cached = _download(None, request, unit, symbols)

    pd.testing.assert_frame_equal(cached, downloaded)
    assert cached.attrs["stock_source_sha256"] == downloaded.attrs["stock_source_sha256"]


def test_yfinance_tees_daily_ohlc_into_owned_v2_sidecar_without_network(
    tmp_path: Path,
) -> None:
    module = importlib.import_module("dataloader.connectors.yfinance_connector")
    output_root = tmp_path / "cash-evidence"
    output_root.mkdir()

    class FakeClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            return _native_frame(list(kwargs["tickers"]), kwargs["start"])

    result = module.produce_transport(
        _request(output_root),
        scratch_root=tmp_path / "scratch",
        output_root=output_root,
        client=FakeClient(),
        cancellation_check=lambda: False,
    )
    descriptor = result["cash_execution_evidence_artifact"]
    path = output_root / descriptor["artifact_relative_path"]
    table = pq.read_table(path)

    assert descriptor["evidence_schema_version"] == "cash_execution_evidence.v3"
    assert descriptor["artifact_root"] == str(output_root.resolve())
    assert descriptor["capability"]["ownership_token"] == "loader-cap-cash-token-test"
    assert descriptor["content_hash"] == hashlib.sha256(path.read_bytes()).hexdigest()
    assert table.num_rows == 6
    assert table.column_names == [
        "source_row_id",
        "stream_id",
        "symbol",
        "instrument_id",
        "event_timestamp",
        "available_timestamp",
        "session_label",
        "open_price_atoms",
        "close_price_atoms",
        "open_source_f64_bits",
        "close_source_f64_bits",
        "open_source_precision",
        "close_source_precision",
        "open_normalization_method",
        "close_normalization_method",
        "price_scale",
        "price_increment",
        "raw_price_source_identity",
        "price_basis",
        "corporate_action_status",
        "capacity_atoms",
        "quantity_scale",
        "quantity_increment",
        "capacity_completed_at",
        "capacity_source_row_id",
        "capacity_source_identity",
        "settlement_currency",
        "currency_source_identity",
        "money_scale",
        "money_increment",
    ]
    rows = table.to_pylist()
    by_symbol = {symbol: [row for row in rows if row["symbol"] == symbol] for symbol in ("AAA", "BBB")}
    for symbol_rows in by_symbol.values():
        assert [row["open_price_atoms"] for row in symbol_rows] == ["10000", "10100", "10200"]
        assert [row["close_price_atoms"] for row in symbol_rows] == ["10200", "10300", "10400"]
        assert [row["capacity_atoms"] for row in symbol_rows] == ["0", "10", "11"]
        assert symbol_rows[0]["capacity_source_row_id"] == symbol_rows[0]["source_row_id"]
        assert symbol_rows[1]["capacity_completed_at"] < symbol_rows[1]["event_timestamp"]
        assert symbol_rows[1]["capacity_completed_at"] < pd.Timestamp("2024-01-03T14:30:00Z")
        # Daily event/availability follows official session close; the session open
        # remains the causal boundary used to select prior capacity.
        assert symbol_rows[1]["event_timestamp"] == pd.Timestamp("2024-01-03T21:00:00Z")
        assert symbol_rows[1]["available_timestamp"] == symbol_rows[1]["event_timestamp"]


def test_arrow_ingress_forwards_yfinance_cash_descriptor_to_seal_result(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    connector = importlib.import_module("dataloader.connectors.yfinance_connector")
    arrow_ingress = importlib.import_module("dataloader.connectors.arrow_ingress")
    output_root = tmp_path / "cash-evidence"
    output_root.mkdir()

    class FakeClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            return _native_frame(list(kwargs["tickers"]), kwargs["start"])

    class Adapter:
        @staticmethod
        def produce_transport(request: Any, **kwargs: Any) -> dict[str, Any]:
            kwargs.setdefault("output_root", output_root)
            return connector.produce_transport(
                request,
                client=FakeClient(),
                **kwargs,
            )

    monkeypatch.setattr(
        arrow_ingress,
        "run_python_connector_ingress_via_cli",
        lambda _payload: {"sealed": True},
    )
    result = arrow_ingress.run_python_arrow_ingress(
        _request(output_root),
        scratch_root=tmp_path / "scratch",
        output_root=tmp_path / "execution-output",
        adapter=Adapter(),
        cancellation_check=lambda: False,
    )

    assert result["sealed"] is True
    assert result["cash_execution_evidence_artifact"]["evidence_schema_version"] == (
        "cash_execution_evidence.v3"
    )


def test_native_v3_payload_carries_official_session_identity_for_binance_tee(
    tmp_path: Path,
) -> None:
    provider_ingress = importlib.import_module("dataloader.provider_ingress")
    request = _request(tmp_path / "cash-evidence")
    request.update(
        {
            "session_windows": [
                {
                    "session_label": "2024-01-02",
                    "open_timestamp": "2024-01-02T14:30:00Z",
                    "close_timestamp": "2024-01-02T21:00:00Z",
                }
            ],
            "calendar_rules_version": "exchange_calendars-test",
        }
    )

    payload = provider_ingress._ProviderIngressMixin._native_provider_ingress_payload(
        request,
        provider="binance",
        output_root=tmp_path / "execution",
    )

    assert payload["cash_execution_evidence"]["schema_version"] == (
        "cash_execution_evidence.v2"
    )
    assert payload["session_windows"] == request["session_windows"]
    assert payload["calendar_rules_version"] == "exchange_calendars-test"


def test_fake_yfinance_to_actual_rust_atomic_seal_preserves_v2_provenance(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    verified = explicit_engine_binary()
    if verified is None:
        pytest.skip(
            "requires a PM-provided engine_service_cli path and matching SHA-256; "
            "test will not invoke Cargo"
        )
    binary, _binary_sha256 = verified
    client = EngineServiceClient(
        lambda: subprocess.Popen(
            [str(binary)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        ),
        availability_check=lambda: True,
        readiness_timeout=60,
    )
    monkeypatch.setattr(rust_core_bridge, "_ENGINE_SERVICE_CLIENT", client)

    output_root = tmp_path / "execution-owned"
    cash_root = tmp_path / "cash-owned"
    output_root.mkdir()
    cash_root.mkdir()
    request = _request(cash_root)
    request["cash_evidence_ownership_capability"]["allocator_root"] = str(
        cash_root.resolve()
    )
    request["ownership_capability"] = {
        "schema_version": "loader_connector_ownership_capability.v1",
        "ownership_token": "loader-cap-execution-token-test",
        "allocator_root": str(output_root.resolve()),
        "stream_role": "execution",
        "canonical_source_id": "execution_daily",
        "cleanup_authority": "exact_allocator_issued_root_only",
    }

    connector = importlib.import_module("dataloader.connectors.yfinance_connector")

    class FakeClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            return _native_frame(list(kwargs["tickers"]), kwargs["start"])

    class Adapter:
        @staticmethod
        def produce_transport(payload: Any, **kwargs: Any) -> dict[str, Any]:
            kwargs.setdefault("output_root", cash_root)
            return connector.produce_transport(
                payload,
                client=FakeClient(),
                **kwargs,
            )

    connector_result = run_python_arrow_ingress(
        request,
        scratch_root=tmp_path / "transport-scratch",
        output_root=output_root,
        adapter=Adapter(),
        cancellation_check=lambda: False,
    )
    execution_artifact = connector_result["artifact"]
    execution_relative = str(
        execution_artifact.get("relative_path")
        or Path(str(execution_artifact.get("published_path") or "")).name
    )
    execution_path = output_root / execution_relative
    assert execution_path.is_file(), "Rust connector must publish canonical OHLC Parquet"
    execution_table = pq.read_table(execution_path)
    cash_descriptor = dict(connector_result["cash_execution_evidence_artifact"])
    cash_path = cash_root / cash_descriptor["artifact_relative_path"]
    cash_table = pq.read_table(cash_path)
    assert execution_table.num_rows == cash_table.num_rows
    assert cash_descriptor.pop("row_count") == connector_result["row_count"]
    windows = list(cash_descriptor["session_windows"])
    accounting = {
        "reserved_rows": connector_result["row_count"],
        "reserved_encoded_bytes": 1024,
        "reservation_phase": "before_python_materialization",
    }
    execution_descriptor = {
        "artifact_root": str(output_root.resolve()),
        "artifact_relative_path": execution_relative,
        "content_hash": str(execution_artifact["content_hash"]),
        "capability": dict(execution_artifact["capability"]),
        "metadata_accounting": dict(accounting),
        "provider_id": "yfinance",
        "connector_id": "yfinance_python_v1",
        "source_identity": dict(connector_result["source_identity"]),
        "session_windows": windows,
        "calendar_rules_version": str(
            connector_result.get("calendar_rules_version")
            or cash_descriptor["calendar_rules_version"]
        ),
    }
    cash_descriptor["metadata_accounting"] = {
        **accounting,
        "reserved_encoded_bytes": 2048,
    }
    atomic_payload = {
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": execution_descriptor,
        "reference_artifacts": [],
        "cash_evidence_artifact": cash_descriptor,
        "aggregate_metadata": {
            "reserved_rows": accounting["reserved_rows"],
            "reserved_encoded_bytes": accounting["reserved_encoded_bytes"]
            + cash_descriptor["metadata_accounting"]["reserved_encoded_bytes"],
            "max_rows": V3_HANDOFF_METADATA_MAX_ROWS,
            "max_encoded_bytes": V3_HANDOFF_METADATA_MAX_BYTES,
            "reservation_mode": "streaming_before_materialize",
        },
    }
    atomic_request = materialize_v3_atomic_ingress_seal_request(
        build_v3_atomic_ingress_seal_request(atomic_payload)
    )
    _validate_v3_atomic_ingress_payload(atomic_request)
    draft = build_v3_atomic_draft_manifest(
        {
            "symbols": ["AAA", "BBB"],
            "adjustment_policy": "raw",
            "session_model": {
                "calendar_id": "XNYS",
                "timezone": "America/New_York",
            },
            "execution_stream": {
                "stream_id": "execution_daily",
                "session_scope": "regular",
                "bar_spec": {"step": 1, "unit": "day"},
                "timestamp_semantics": {
                    "timestamp_convention": "bar_close",
                    "interval_boundary": "left_open_right_closed",
                    "availability_policy": "bar_close",
                },
            },
            "external_features": [],
        },
        atomic_request,
    )

    sealed = rust_core_bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
        atomic_request,
        draft_manifest=draft,
        output_root=tmp_path / "sealed",
        timeout=120,
    )
    bundle_root = Path(str(sealed["bundle_root"])).resolve()
    manifest = json.loads((bundle_root / "manifest.json").read_text(encoding="utf-8"))
    cash_table_info = manifest["tables"]["cash_execution_evidence"]
    sealed_cash = pq.read_table(bundle_root / cash_table_info["path"])
    sealed_execution = pq.read_table(
        bundle_root / manifest["tables"]["execution_rows"]["path"]
    )

    assert cash_table_info["role"] == "cash_execution_evidence_v3"
    assert sealed_cash.num_rows == sealed_execution.num_rows == cash_table.num_rows
    cash_rows = {row["source_row_id"]: row for row in sealed_cash.to_pylist()}
    execution_rows = {row["source_row_id"]: row for row in sealed_execution.to_pylist()}
    assert cash_rows.keys() == execution_rows.keys()
    for source_row_id, parent in execution_rows.items():
        evidence = cash_rows[source_row_id]
        assert evidence["open_price_atoms"] == str(round(float(parent["open"]) * 100))
        assert evidence["close_price_atoms"] == str(round(float(parent["close"]) * 100))
        assert evidence["open_source_f64_bits"] == f"{struct.unpack('!Q', struct.pack('!d', float(parent['open'])))[0]:016x}"
        assert evidence["close_source_f64_bits"] == f"{struct.unpack('!Q', struct.pack('!d', float(parent['close'])))[0]:016x}"
    content_hash = str(manifest["seal"]["content_hash"])
    assert len(content_hash) == 64 and set(content_hash) != {"0"}
    assert manifest["bundle_id"] == f"mdbv3-sha256-{content_hash}"
    assert execution_artifact["content_hash"] == hashlib.sha256(
        execution_path.read_bytes()
    ).hexdigest()
    lineage_hash = manifest["lineage"]["execution"]["source_hash"]
    assert len(lineage_hash) == 64 and set(lineage_hash) != {"0"}


def test_formal_v3_loader_handoff_preserves_cash_parent_row_reservation(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    verified = explicit_engine_binary()
    if verified is None:
        pytest.skip(
            "requires a PM-provided engine_service_cli path and matching SHA-256; "
            "test will not invoke Cargo"
        )
    binary, _binary_sha256 = verified
    client = EngineServiceClient(
        lambda: subprocess.Popen(
            [str(binary)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        ),
        availability_check=lambda: True,
        readiness_timeout=60,
    )
    monkeypatch.setattr(rust_core_bridge, "_ENGINE_SERVICE_CLIENT", client)

    connector = importlib.import_module("dataloader.connectors.yfinance_connector")
    arrow_ingress = importlib.import_module("dataloader.connectors.arrow_ingress")

    class FakeClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            frame = _native_frame(list(kwargs["tickers"]), kwargs["start"])
            def widen_f32(value: float) -> float:
                return float(struct.unpack("!f", struct.pack("!f", value))[0])
            for symbol in kwargs["tickers"]:
                frame.loc[:, ("Open", symbol)] = [
                    widen_f32(763.15), widen_f32(763.25), widen_f32(763.45)
                ]
                frame.loc[:, ("Close", symbol)] = [
                    widen_f32(763.25), widen_f32(763.45), widen_f32(763.55)
                ]
                frame.loc[:, ("High", symbol)] = [764.0, 764.0, 764.0]
                frame.loc[:, ("Low", symbol)] = [762.0, 762.0, 762.0]
            return frame

    class Adapter:
        @staticmethod
        def produce_transport(payload: Any, **kwargs: Any) -> dict[str, Any]:
            kwargs.setdefault(
                "output_root", Path(payload["cash_evidence_output_root"])
            )
            return connector.produce_transport(
                payload,
                client=FakeClient(),
                **kwargs,
            )

    def fake_run_ingress(request: Any, **kwargs: Any) -> dict[str, Any]:
        return arrow_ingress.run_python_arrow_ingress(
            request,
            adapter=Adapter(),
            **kwargs,
        )

    monkeypatch.setattr(connector, "run_ingress", fake_run_ingress)
    request = _request(tmp_path)
    capability = request["cash_quantity_capability"]
    capability["execution_timing"] = {"mode": "next_bar_open_proxy"}
    spec = {
        "bundle_schema_version": "market_data_bundle.v3",
        "provider": "yfinance",
        "symbols": ["AAA", "BBB"],
        "start": "2024-01-02T00:00:00Z",
        "end": "2024-01-05T00:00:00Z",
        "adjustment_policy": "raw",
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular",
        },
        "execution_stream": {
            "stream_id": "execution_daily",
            "role": "execution",
            "source": {"kind": "external", "provider_id": "yfinance"},
            "session_scope": "regular",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "alignment": "session_open",
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
                "external_execution_sequence_column": "external_execution_sequence",
                "bar_open_time_column": "bar_open_timestamp",
                "bar_close_time_column": "bar_close_timestamp",
                "available_time_column": "available_timestamp",
                "session_label_column": "session_label",
            },
            "timeline_table": "execution_timeline",
            "ohlcv_tables": {
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
            },
        },
        "cash_quantity_capability": capability,
        "instrument_terms": request["instrument_terms"],
        "external_features": [],
    }
    loader = MultiAssetMarketDataLoader(repo_root=tmp_path / "repo")
    bundle = loader.load_bundle(spec, output_root=tmp_path / "formal-sealed")
    manifest = json.loads(bundle.manifest_path.read_text(encoding="utf-8"))
    bundle_root = bundle.manifest_path.parent
    cash_table = pq.read_table(
        bundle_root / manifest["tables"]["cash_execution_evidence"]["path"]
    )
    execution_table = pq.read_table(
        bundle_root / manifest["tables"]["execution_rows"]["path"]
    )

    assert manifest["tables"]["cash_execution_evidence"]["role"] == (
        "cash_execution_evidence_v3"
    )
    assert cash_table.num_rows == execution_table.num_rows == 6
    cash_rows = {row["source_row_id"]: row for row in cash_table.to_pylist()}
    execution_rows = {
        row["source_row_id"]: row for row in execution_table.to_pylist()
    }
    assert cash_rows.keys() == execution_rows.keys()
    for source_row_id, parent in execution_rows.items():
        evidence = cash_rows[source_row_id]
        assert evidence["open_price_atoms"] == str(round(float(parent["open"]) * 100))
        assert evidence["close_price_atoms"] == str(round(float(parent["close"]) * 100))
        assert evidence["open_source_f64_bits"] == f"{struct.unpack('!Q', struct.pack('!d', float(parent['open'])))[0]:016x}"
        assert evidence["close_source_f64_bits"] == f"{struct.unpack('!Q', struct.pack('!d', float(parent['close'])))[0]:016x}"
    assert bundle.bundle_id == f"mdbv3-sha256-{bundle.content_hash}"
    assert len(manifest["lineage"]["execution"]["source_hash"]) == 64


def test_yfinance_tee_handles_exact_pre_decimalization_spy_ticks_and_rejects_corrupt_off_tick(
    tmp_path: Path,
) -> None:
    from runtime_contracts.provider_authority import MarketDataContractError

    connector = importlib.import_module("dataloader.connectors.yfinance_connector")
    output_root = tmp_path / "cash-spy-predec"
    output_root.mkdir()
    req = _request(output_root)
    req["symbols"] = ["SPY"]
    req["instrument_terms"] = [
        {
            "symbol": "SPY",
            "instrument_id": "SPY",
            "settlement_currency": "USD",
            "corporate_action_status": "none",
        }
    ]
    req["cash_quantity_capability"]["price_scale"] = 3
    req["cash_quantity_capability"]["money_scale"] = 9

    def spy_frame(open_prices: list[float], close_prices: list[float]) -> pd.DataFrame:
        index = pd.DatetimeIndex(
            [pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03"), pd.Timestamp("2024-01-04")]
        )
        rows = [
            [open_prices[i], max(open_prices[i], close_prices[i]) + 0.5, min(open_prices[i], close_prices[i]) - 0.5, close_prices[i], 1000.0 + i * 100.0]
            for i in range(3)
        ]
        return pd.DataFrame(
            rows,
            index=index,
            columns=pd.MultiIndex.from_product([["Open", "High", "Low", "Close", "Volume"], ["SPY"]]),
        )

    class PreDecSpyClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            return spy_frame([43.96875, 44.40625, 133.453125], [43.9375, 44.8125, 134.015625])

    result = connector.produce_transport(
        req,
        scratch_root=tmp_path / "scratch-ok",
        output_root=output_root,
        client=PreDecSpyClient(),
        cancellation_check=lambda: False,
    )
    table = pq.read_table(output_root / result["cash_execution_evidence_artifact"]["artifact_relative_path"])
    rows = table.to_pylist()
    assert [row["open_price_atoms"] for row in rows] == ["43969", "44406", "133453"]
    assert [row["close_price_atoms"] for row in rows] == ["43938", "44812", "134016"]
    assert all(row["open_source_precision"] == "exact_fractional_sixtyfourth_float64" for row in rows)
    assert all(
        row["open_normalization_method"] == "nearest_tick_round_half_even_from_exact_sixtyfourth"
        for row in rows
    )

    bad_root = tmp_path / "cash-spy-bad"
    bad_root.mkdir()
    bad_req = _request(bad_root)
    bad_req["symbols"] = ["SPY"]
    bad_req["instrument_terms"] = req["instrument_terms"]
    bad_req["cash_quantity_capability"]["price_scale"] = 3
    bad_req["cash_quantity_capability"]["money_scale"] = 9

    class CorruptSpyClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            return spy_frame([43.9688, 44.40625, 133.453125], [43.9375, 44.8125, 134.015625])

    with pytest.raises(MarketDataContractError) as exc_info:
        connector.produce_transport(
            bad_req,
            scratch_root=tmp_path / "scratch-bad",
            output_root=bad_root,
            client=CorruptSpyClient(),
            cancellation_check=lambda: False,
        )
    assert exc_info.value.error_code == "cash_execution_evidence_materialization_failed"


def test_formal_v3_loader_handoff_seals_pre_decimalization_spy_sixtyfourth_ticks(
    tmp_path: Path,
    monkeypatch: Any,
) -> None:
    verified = explicit_engine_binary()
    if verified is None:
        pytest.skip(
            "requires a PM-provided engine_service_cli path and matching SHA-256; "
            "test will not invoke Cargo"
        )
    binary, _binary_sha256 = verified
    client = EngineServiceClient(
        lambda: subprocess.Popen(
            [str(binary)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        ),
        availability_check=lambda: True,
        readiness_timeout=60,
    )
    monkeypatch.setattr(rust_core_bridge, "_ENGINE_SERVICE_CLIENT", client)

    connector = importlib.import_module("dataloader.connectors.yfinance_connector")
    arrow_ingress = importlib.import_module("dataloader.connectors.arrow_ingress")

    class PreDecSpyClient:
        @staticmethod
        def download(**kwargs: Any) -> pd.DataFrame:
            index = pd.DatetimeIndex(
                [pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03"), pd.Timestamp("2024-01-04")]
            )
            rows = [
                [43.96875, 44.0, 43.75, 43.9375, 1003200.0],
                [44.40625, 44.84375, 44.375, 44.8125, 529400.0],
                [133.453125, 136.25, 133.0, 134.015625, 9000000.0],
            ]
            return pd.DataFrame(
                rows,
                index=index,
                columns=pd.MultiIndex.from_product([["Open", "High", "Low", "Close", "Volume"], ["SPY"]]),
            )

    class Adapter:
        @staticmethod
        def produce_transport(payload: Any, **kwargs: Any) -> dict[str, Any]:
            kwargs.setdefault(
                "output_root", Path(payload["cash_evidence_output_root"])
            )
            return connector.produce_transport(
                payload,
                client=PreDecSpyClient(),
                **kwargs,
            )

    def fake_run_ingress(request: Any, **kwargs: Any) -> dict[str, Any]:
        return arrow_ingress.run_python_arrow_ingress(
            request,
            adapter=Adapter(),
            **kwargs,
        )

    monkeypatch.setattr(connector, "run_ingress", fake_run_ingress)
    req = _request(tmp_path)
    capability = req["cash_quantity_capability"]
    capability["price_scale"] = 3
    capability["money_scale"] = 9
    capability["execution_timing"] = {"mode": "next_bar_open_proxy"}
    spec = {
        "bundle_schema_version": "market_data_bundle.v3",
        "provider": "yfinance",
        "symbols": ["SPY"],
        "start": "2024-01-02T00:00:00Z",
        "end": "2024-01-05T00:00:00Z",
        "adjustment_policy": "raw",
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular",
        },
        "execution_stream": {
            "stream_id": "execution_daily",
            "role": "execution",
            "source": {"kind": "external", "provider_id": "yfinance"},
            "session_scope": "regular",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "alignment": "session_open",
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
                "external_execution_sequence_column": "external_execution_sequence",
                "bar_open_time_column": "bar_open_timestamp",
                "bar_close_time_column": "bar_close_timestamp",
                "available_time_column": "available_timestamp",
                "session_label_column": "session_label",
            },
            "timeline_table": "execution_timeline",
            "ohlcv_tables": {
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
            },
        },
        "cash_quantity_capability": capability,
        "instrument_terms": [
            {
                "symbol": "SPY",
                "instrument_id": "SPY",
                "settlement_currency": "USD",
                "corporate_action_status": "none",
            }
        ],
        "external_features": [],
    }
    loader = MultiAssetMarketDataLoader(repo_root=tmp_path / "repo")
    bundle = loader.load_bundle(spec, output_root=tmp_path / "sealed-predec")
    manifest = json.loads(bundle.manifest_path.read_text(encoding="utf-8"))
    bundle_root = bundle.manifest_path.parent
    cash_table = pq.read_table(
        bundle_root / manifest["tables"]["cash_execution_evidence"]["path"]
    )
    rows = cash_table.to_pylist()
    assert [row["open_price_atoms"] for row in rows] == ["43969", "44406", "133453"]
    assert [row["close_price_atoms"] for row in rows] == ["43938", "44812", "134016"]
    assert all(row["open_source_precision"] == "exact_fractional_sixtyfourth_float64" for row in rows)
    assert all(
        row["close_normalization_method"] == "nearest_tick_round_half_even_from_exact_sixtyfourth"
        for row in rows
    )
