"""Offline public-contract fixtures. Only source quotes are synthetic."""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from functools import partial
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from autorunner.DataLoader_autorunner import DataLoaderAutorunner
from dataloader.atomic_ingress_handoff import (
    _validate_v3_atomic_ingress_payload,
    build_v3_atomic_ingress_seal_request,
    materialize_v3_atomic_ingress_seal_request,
)
from dataloader.bundle_loader import _cash_execution_terms_from_spec
from dataloader.cash_execution_evidence import _atoms_from_float
from dataloader.market_data_loader_support import (
    _V3_HANDOFF_METADATA_MAX_ROWS,
    _V3_HANDOFF_METADATA_MAX_BYTES,
)
from dataloader.market_data_bundle import (
    MarketDataBundleV3,
    _v3_table_fields,
    build_v3_atomic_draft_manifest,
)
from dataloader.market_data_loader import market_data_spec_from_requirements
from runtime_contracts.calendar_windows import (
    resolve_calendar_window,
    session_window_records,
)
from runtime_transport import rust_core_bridge
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
from tests.support.v230_calendar_chain_fixture import _write_parquet


def daily_quotes(symbols, calendar, start, end, *, scenario_start=None):
    """A reproducible source tape; prices agree across overlapping request windows."""
    sessions = resolve_calendar_window(
        calendar, pd.Timestamp(start).isoformat(), pd.Timestamp(end).isoformat()
    ).sessions
    dates = pd.DatetimeIndex([pd.Timestamp(s.session_label) for s in sessions])
    days = (dates - pd.Timestamp("2000-01-01")).days.to_numpy()
    columns = {}
    for symbol in symbols:
        offset = (
            int.from_bytes(hashlib.sha256(symbol.encode()).digest()[:2], "big") % 100
        )
        if scenario_start is None:
            variation = 0.001 * days + 7 * np.sin(days / 13 + offset)
        else:
            age = (dates - pd.Timestamp(scenario_start).tz_localize(None)).days
            # One trough and peak, followed by a constant tail for every source chunk.
            variation = np.interp(age, [0, 500, 1000, 1500], [20, 0, 30, 5])
        close = (100 + offset + variation).round(2)
        for key, values in {
            "Open": close - 0.25,
            "High": close + 1,
            "Low": close - 1,
            "Close": close,
            "Volume": 1_000_000,
            "Adj Close": close,
            "Dividends": 0.0,
            "Stock Splits": 0.0,
        }.items():
            columns[key, symbol] = values
    return pd.DataFrame(columns, index=dates)


def next_open_quotes(request):
    return partial(daily_quotes, scenario_start=request["data_requirements"]["start_date"])


def _spec(request):
    return market_data_spec_from_requirements(
        request["data_requirements"], request["strategy"]["stream_binding"]
    )


def _stock_bundle(request, quotes, root):
    from dataloader.connectors import yfinance_connector as connector

    requirements = request["data_requirements"]
    providers = {requirements["provider"]} | {
        f["source"]["provider_id"] for f in requirements["external_features"]
    }
    if providers != {connector.PROVIDER_ID}:
        raise ValueError("stock quote fixture requires all source transports to be offline")
    collect = connector.run_ingress

    def offline_ingress(payload, **kwargs):
        def download(*, tickers, start, end, **options):
            return quotes(tickers, payload["source_calendar_id"], start, end)

        with patch("yfinance.download", download):
            return collect(payload, **kwargs)

    sim = request["simulation"]
    loader = DataLoaderAutorunner()
    loader.project_root = root / "source"
    with (
        patch.object(connector, "run_ingress", offline_ingress),
        patch.dict(os.environ, {"LO2CIN4BT_SOURCE_CACHE_ROOT": str(root / "cache")}),
    ):
        return loader.load_market_data_bundle(
            request,
            output_root=root,
            cash_quantity_capability=sim["cash_quantity_capability"],
            instrument_terms=sim["instrument_terms"],
        )


def _descriptor(root, path, role, identity, resolution, count):
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    return {
        "artifact_root": str(root),
        "artifact_relative_path": path.name,
        "content_hash": digest,
        "capability": {
            "schema_version": "loader_artifact_capability.v1",
            "ownership_token": "loader-cap-" + digest[:24],
            "allocator_root": str(root),
            "artifact_relative_path": path.name,
            "expected_hash": digest,
            "stream_role": role,
            "canonical_source_id": identity,
            "cleanup_authority": "exact_allocator_issued_root_only",
        },
        "metadata_accounting": {
            "reserved_rows": count,
            "reserved_encoded_bytes": path.stat().st_size,
            "reservation_phase": "before_python_materialization",
        },
        "connector_id": "public_fixture_v1",
        "source_identity": {
            "schema_version": "connector_source_identity.v1",
            "source_kind": "local_file",
            "connector_id": "public_fixture_v1",
            "stream_role": role,
            "canonical_source_id": identity,
        },
        "session_windows": session_window_records(resolution),
        "calendar_rules_version": resolution.calendar_rules_version,
    }


def _daily_cash_rows(records, terms):
    """Match native daily ingress, including contiguous-session capacity."""
    from dataloader.cash_execution_evidence import _atoms_from_float_v3

    by_symbol = {term.symbol: term for term in terms}
    previous = {}
    rows = []
    for bar in records:
        symbol = bar["symbol"]
        term = by_symbol[symbol]
        prior = previous.get(symbol)
        if (
            prior is not None
            and prior["available_timestamp"] > bar["bar_open_timestamp"]
        ):
            raise ValueError("capacity is unavailable at session open")
        row = {
            key: bar[key]
            for key in (
                "source_row_id",
                "symbol",
                "event_timestamp",
                "available_timestamp",
                "session_label",
            )
        }
        row.update(
            stream_id=bar["execution_stream_id"],
            instrument_id=term.instrument_id,
            price_scale=term.price_scale,
            price_increment=term.price_increment,
            raw_price_source_identity=term.raw_price_source_identity,
            price_basis=term.price_basis,
            corporate_action_status=term.corporate_action_status,
            quantity_scale=term.quantity_scale,
            quantity_increment=term.quantity_increment,
            capacity_source_identity=term.capacity_source_identity,
            capacity_completed_at=(prior or bar)["event_timestamp"],
            capacity_source_row_id=(prior or bar)["source_row_id"],
            capacity_atoms=_atoms_from_float(
                prior["volume"],
                scale=term.quantity_scale,
                increment=term.quantity_increment,
                field="volume",
                positive=False,
            )
            if prior
            else "0",
            settlement_currency=term.settlement_currency,
            currency_source_identity=term.currency_source_identity,
            money_scale=term.money_scale,
            money_increment=term.money_increment,
        )
        for field in ("open", "close"):
            quote = _atoms_from_float_v3(
                bar[field],
                scale=term.price_scale,
                increment=term.price_increment,
                field=field,
            )
            row[field + "_price_atoms"] = quote["atoms"]
            for name in ("source_f64_bits", "source_precision", "normalization_method"):
                row[field + "_" + name] = quote[name]
        previous[symbol] = bar
        rows.append(row)
    return pd.DataFrame(rows)


def _cash_daily_bundle(request, quotes, root, include_cash):
    spec = _spec(request)
    sim = request["simulation"]
    spec.update(
        cash_quantity_capability=sim["cash_quantity_capability"],
        instrument_terms=sim["instrument_terms"],
    )
    _, terms = _cash_execution_terms_from_spec(spec)
    requirements = request["data_requirements"]
    start = pd.to_datetime(requirements["start_date"], utc=True)
    end = pd.to_datetime(requirements["end_date"], utc=True)
    stream = spec["execution_stream"]
    if stream["bar_spec"]["unit"] != "day" or stream["bar_spec"]["step"] != 1:
        raise ValueError("daily cash fixture requires one-session bars")
    calendar = spec["session_model"]["calendar_id"]
    resolution = resolve_calendar_window(
        calendar, pd.Timestamp(start).isoformat(), pd.Timestamp(end).isoformat()
    )
    symbols = requirements["symbols"]
    prices = quotes(symbols, calendar, start, end)
    records = []
    for session in resolution.sessions:
        for symbol in sorted(symbols):
            label = session.session_label
            stamp = (
                session.close_timestamp
                if stream["timestamp_semantics"]["timestamp_convention"] == "bar_close"
                else session.open_timestamp
            )
            records.append(
                dict(
                    source_row_id=f"{label}:{symbol}",
                    execution_stream_id=stream["stream_id"],
                    symbol=symbol,
                    session_label=label,
                    event_timestamp=stamp,
                    bar_open_timestamp=session.open_timestamp,
                    available_timestamp=session.close_timestamp,
                    **{
                        k: float(prices.loc[label, (k.title(), symbol)])
                        for k in ("open", "high", "low", "close", "volume")
                    },
                )
            )
    with TemporaryDirectory(dir=root) as temp:
        stage = Path(temp).resolve()
        path = stage / "execution_rows.parquet"
        _write_parquet(
            path,
            [
                {k: v for k, v in r.items() if k != "bar_open_timestamp"}
                for r in records
            ],
        )
        execution = _descriptor(
            stage, path, "execution", stream["stream_id"], resolution, len(records)
        )
        execution["provider_id"] = spec["provider"]
        execution["source_identity"]["provider_id"] = spec["provider"]
        refs = []
        for index, feature in enumerate(
            spec["external_features"] if include_cash else []
        ):
            src = feature["source"]
            window = src["window"]
            res = resolve_calendar_window(
                feature["calendar_id"], window["start"], window["end_exclusive"]
            )
            data = quotes(
                [src["symbol"]],
                feature["calendar_id"],
                window["start"],
                window["end_exclusive"],
            )
            rows = [
                dict(
                    feature_id=feature["feature_id"],
                    symbol=src["symbol"],
                    value=float(
                        data.loc[
                            s.session_label, (feature["field"].title(), src["symbol"])
                        ]
                    ),
                    event_timestamp=s.close_timestamp,
                    available_timestamp=s.close_timestamp
                    + pd.Timedelta(feature["availability"]["lag"]),
                    source_session_label=s.session_label,
                    source_row_id=f"{feature['feature_id']}:{s.session_label}",
                )
                for s in res.sessions
            ]
            path = stage / f"reference_{index}.parquet"
            _write_parquet(path, rows)
            ref = _descriptor(
                stage, path, "reference", feature["feature_id"], res, len(rows)
            )
            ref["source_identity"]["provider_id"] = src["provider_id"]
            refs.append(dict(ref, feature_spec=feature))
        if not include_cash:
            spec = {**spec, "external_features": []}
        descriptors = [execution, *refs]
        sizes = [x["metadata_accounting"] for x in descriptors]
        aggregate = dict(
            reserved_rows=sum(x["reserved_rows"] for x in sizes),
            reserved_encoded_bytes=sum(x["reserved_encoded_bytes"] for x in sizes),
            max_rows=_V3_HANDOFF_METADATA_MAX_ROWS,
            max_encoded_bytes=_V3_HANDOFF_METADATA_MAX_BYTES,
            reservation_mode="streaming_before_materialize",
        )
        payload = dict(
            schema_version="market_data_loader_v3_atomic_ingress_seal_request.v1",
            execution_artifact=execution,
            reference_artifacts=refs,
            aggregate_metadata=aggregate,
        )
        if include_cash:
            evidence = _daily_cash_rows(records, terms)
            types = {
                "utf8": pa.string(),
                "int64": pa.int64(),
                "timestamp_ns_utc": pa.timestamp("ns", tz="UTC"),
            }
            schema = pa.schema(
                [
                    pa.field(f["name"], types[f["arrow_type"]], nullable=f["nullable"])
                    for f in _v3_table_fields("cash_execution_evidence_v3")
                ]
            )
            path = stage / "cash_execution_evidence.parquet"
            pq.write_table(
                pa.Table.from_pandas(evidence, schema=schema, preserve_index=False),
                path,
            )
            cash = _descriptor(
                stage,
                path,
                "execution",
                "cash_execution_evidence",
                resolution,
                len(evidence),
            )
            cash["source_identity"] = {
                "kind": "cash_execution_evidence",
                "id": cash["content_hash"],
            }
            payload["cash_evidence_artifact"] = dict(
                cash, evidence_schema_version="cash_execution_evidence.v3"
            )
            aggregate["reserved_encoded_bytes"] += cash["metadata_accounting"][
                "reserved_encoded_bytes"
            ]
        atomic = materialize_v3_atomic_ingress_seal_request(
            build_v3_atomic_ingress_seal_request(payload)
        )
        _validate_v3_atomic_ingress_payload(atomic)
        result = rust_core_bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
            atomic,
            draft_manifest=build_v3_atomic_draft_manifest(spec, atomic),
            output_root=root / "sealed",
        )
        return MarketDataBundleV3.open(Path(result["bundle_root"]) / "manifest.json")


def _perpetual_bundle(request, root):
    from dataloader.market_data_bundle import (
        SessionWindow, _atomic_seal_request_from_artifacts, _execution_ingress_artifact_from_published_path,
    )
    from tests.support.market_data_v3_fixtures import _execution_rows_schema

    requirements = request["data_requirements"]
    spec = _spec(request)
    symbol, = requirements["symbols"]
    start, end = (pd.to_datetime(requirements[key], utc=True) for key in ("start_date", "end_date"))
    stream_id = request["strategy"]["stream_binding"]["execution_stream_id"]
    stream = next(row for row in requirements["bar_time"]["streams"] if row["stream_id"] == stream_id)
    unit = stream["bar_spec"]["unit"]
    if unit not in ("minute", "day"):
        raise ValueError("perpetual fixture requires minute or daily execution bars")
    step = pd.Timedelta(stream["bar_spec"]["step"], unit={"minute": "min", "day": "D"}[unit])
    opens = pd.date_range(start, end, freq=step, inclusive="left")
    closes = opens + step
    index = np.arange(len(opens))
    # Two long trends and a single downward gap exercise both signal families
    # without churning a small account to exhaustion across a month of minutes.
    fraction = index / len(index)
    price = np.interp(fraction, [0, .15, .35, .55, .75, 1], [100, 100, 105, 98, 103, 103])
    scales = request["simulation"]["perpetual_execution_spec"]["account"]["scales"]
    tick = int(scales["price_increment"]) / 10 ** scales["price_scale"]
    price -= 3 * ((fraction >= .4) & (fraction < .45))
    price = (np.rint(price / tick) * tick).round(scales["price_scale"])
    rows = {
        "source_row_id": [f"{stream_id}:{i:08d}:{symbol}" for i in index],
        "execution_stream_id": [stream_id] * len(index), "symbol": [symbol] * len(index),
        "session_label": opens.strftime("%Y-%m-%d"), "event_timestamp": closes,
        "available_timestamp": closes, "open": price, "close": price,
        "high": price + 1, "low": price - 1, "volume": np.full(len(index), 100000.0),
    }
    options = requirements["provider_config"]["provider_options"]
    market = options["market_type"]
    ingress = root / "ingress"
    ingress.mkdir()
    path = ingress / "execution_rows.parquet"
    schema = _execution_rows_schema().with_metadata({b"market_type": market.encode()})
    pq.write_table(pa.Table.from_pydict(rows, schema=schema), path)
    account = options["account_inputs"]
    interval = pd.Timedelta(account["mark_interval"])
    def millis(stamp):
        return stamp.value // 1_000_000

    marks = [dict(symbol=symbol, open_time_ms=millis(t), close_time_ms=millis(t+interval)-1,
                  available_at_proxy_ms=millis(t+interval), open="100", high="100", low="100", close="100")
             for t in pd.date_range(start, end, freq=interval, inclusive="left")]
    funding = [dict(symbol=symbol, funding_time_ms=millis(t), rate="0.0001",
                    settlement_mark="100", rate_type=None)
               for t in pd.date_range(start, end, freq="8h", inclusive="left")]
    pack = dict(schema_version=account["schema_version"], provider_id=requirements["provider"],
                market_type=market, symbols=[symbol], start_ms=millis(start), end_exclusive_ms=millis(end),
                mark_interval=account["mark_interval"], retrieved_at_ms=millis(end)+1,
                strategy_access="forbidden", funding_time_policy="exchange_settlement_time",
                mark_time_policy="bar_end_proxy", publication_time_evidence="not_provided_by_historical_api",
                source_response_hash=hashlib.sha256(json.dumps([marks, funding]).encode()).hexdigest(),
                marks=marks, funding=funding)
    data = json.dumps(pack, separators=(",", ":")).encode()
    account_path = ingress / "perpetual_account_inputs.json"
    account_path.write_bytes(data)
    desc = {key: pack[key] for key in ("schema_version", "start_ms", "end_exclusive_ms", "mark_interval")}
    desc.update(path=account_path.name, content_hash=hashlib.sha256(data).hexdigest(),
                byte_count=len(data), event_count=len(marks)+len(funding))
    calendar = requirements["bar_time"]["session_model"]["calendar_id"]
    resolution = resolve_calendar_window(calendar, start.isoformat(), end.isoformat())
    windows = [SessionWindow.from_mapping(row) for row in session_window_records(resolution)]
    artifact = _execution_ingress_artifact_from_published_path(
        ingress_path=path, session_windows=windows, provider_id=requirements["provider"],
        connector_id="synthetic_fixture", stream_id=stream_id)
    accounting = dict(artifact.metadata_accounting)
    accounting["reserved_encoded_bytes"] += len(data) + 4096
    artifact = replace(artifact, metadata_accounting=accounting,
                       source_identity=dict(
                           artifact.source_identity, market_type=market, account_inputs=desc,
                           archived_contract_spec_sha256=options["archived_contract_spec_sha256"],
                       ))
    seal = json.loads(json.dumps(_atomic_seal_request_from_artifacts(artifact, []), default=dict))
    for feature in spec.get("external_features", ()):
        source = feature["source"]
        if (source["symbol"] != symbol or source["provider_id"] != requirements["provider"]
                or feature["calendar_id"] != calendar or feature["bar_spec"]["unit"] != unit
                or feature["bar_spec"]["step"] != stream["bar_spec"]["step"]
                or pd.Timestamp(source["window"]["start"]) != start
                or pd.Timestamp(source["window"]["end_exclusive"]) != end):
            raise ValueError("perpetual reference requires a matching offline source tape")
        feature_id = feature["feature_id"]
        ref_path = ingress / f"reference_{len(seal['reference_artifacts'])}.parquet"
        _write_parquet(ref_path, pd.DataFrame(dict(feature_id=[feature_id]*len(index), symbol=[symbol]*len(index),
            value=rows[feature["field"]], event_timestamp=closes,
            available_timestamp=closes + pd.Timedelta(feature["availability"]["lag"]),
            source_session_label=rows["session_label"], source_row_id=rows["source_row_id"])).to_dict(orient="records"))
        ref = _descriptor(ingress, ref_path, "reference", feature_id, resolution, 1 + len(windows))
        ref["source_identity"]["provider_id"] = source["provider_id"]
        seal["reference_artifacts"].append(dict(ref, feature_spec=feature))
        for key in ("reserved_rows", "reserved_encoded_bytes"):
            seal["aggregate_metadata"][key] += ref["metadata_accounting"][key]
    result = rust_core_bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
        seal, draft_manifest=build_v3_atomic_draft_manifest(spec, seal), output_root=root / "sealed")
    return MarketDataBundleV3.open(Path(result["bundle_root"]) / "manifest.json")


def seal_v3_bundle_for_request(
    engine_request, market_data, output_root, *, include_cash_evidence=True
):
    root = Path(output_root).resolve()
    root.mkdir(parents=True, exist_ok=True)
    cap = engine_request["simulation"].get("cash_quantity_capability")
    if "perpetual_execution_spec" in engine_request["simulation"]:
        return _perpetual_bundle(engine_request, root)
    if cap is None:
        return seal_execution_only_v3_bundle(
            engine_request=engine_request, market_data=market_data, output_root=root
        )
    if include_cash_evidence and cap.get("stock_price_basis_policy"):
        return _stock_bundle(engine_request, market_data, root)
    return _cash_daily_bundle(engine_request, market_data, root, include_cash_evidence)
