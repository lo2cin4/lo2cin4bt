"""Display-only source binding fixture; real Rust plot operation, no finance."""

import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.perpetual_detail_contract import PerpetualDetailContractService


@pytest.fixture
def chart_reader(tmp_path, monkeypatch):
    import app.api.perpetual_detail_contract as module
    from runtime_transport import rust_core_bridge as bridge
    from dataloader import market_data_bundle as mdb
    from backtester import EngineRequest_backtester as requests

    candidate = "generic:matrix:candidate"
    digest = "a" * 64
    bundle_id = "mdbv3-sha256-" + digest
    snapshot = tmp_path / "run"
    snapshot.mkdir()
    source = snapshot / "market_data_bundle" / bundle_id
    source.mkdir(parents=True)
    manifest = dict(
        bundle_id=bundle_id,
        seal={"content_hash": digest},
        execution_stream=dict(
            market_type="usdt_perpetual",
            symbols=["TESTUSDT"],
            stream_id="execution_generic",
            bar_spec=dict(aggregation="time", step=1, unit="minute"),
            timestamp_semantics=dict(
                timestamp_convention="bar_close",
                interval_boundary="left_open_right_closed",
                availability_policy="bar_close",
            ),
        ),
        tables={"execution_rows": {"path": "execution.parquet", "row_count": 5}},
    )
    manifest_path = source / "manifest.json"
    manifest_path.write_text(json.dumps(manifest))
    (snapshot / "market_data_bundle_ref.json").write_text(
        json.dumps(
            dict(
                bundle_id=bundle_id,
                content_hash=digest,
                manifest_path="untrusted/obsolete/absolute/path",
            )
        )
    )
    bars = [
        dict(
            execution_stream_id="execution_generic",
            symbol="TESTUSDT",
            session_label="2026-06-01",
            event_timestamp=pd.Timestamp("2026-06-01T00:00:00Z")
            + pd.Timedelta(minutes=i + 1),
            open=90.0 + i,
            high=1000.0 if i == 1 else 110.0 + i,
            low=80.0 - i,
            close=100.0 + i,
        )
        for i in range(5)
    ]
    table = pa.Table.from_pylist(bars)
    column = table.schema.get_field_index("event_timestamp")
    table = table.set_column(
        column,
        "event_timestamp",
        table.column(column).cast(pa.timestamp("ns", tz="UTC")),
    )
    table = table.append_column("available_timestamp", table.column(column))
    pq.write_table(table, source / "execution.parquet", row_group_size=2)
    fills = [
        dict(
            Backtest_id=candidate,
            fill_id=f"fill-{i}:9007199254740993",
            event_time_ns=str(pd.Timestamp("2026-06-01T00:01:00Z").value + i),
            price_atoms="9007199254740993",
            side="Buy",
            order_id=f"order-{i}",
            open_cycle_id="cycle-open",
            close_cycle_id="cycle-close",
        )
        for i in range(2)
    ]
    fill_path = snapshot / "fills.parquet"
    pq.write_table(pa.Table.from_pylist(fills), fill_path)

    def hash_file(p):
        return "sha256:" + hashlib.sha256(p.read_bytes()).hexdigest()

    account = dict(
        identity=dict(
            candidate_id=candidate, instrument="TESTUSDT", base_currency="USDT"
        ),
        scales=dict(price_scale=8, money_scale=8, quantity_scale=3),
    )
    ref = dict(path=str(fill_path), sha256=hash_file(fill_path), row_count=2)
    result = dict(
        candidate_id=candidate,
        request_hash="b" * 64,
        source_bundle_id=bundle_id,
        source_content_hash=digest,
        execution_spec={"account": account},
        summary={"actual_fills": 2},
        artifacts={"perpetual_fills": ref},
    )
    result_path = snapshot / "result.json"
    result_path.write_text(json.dumps(result))
    request = dict(
        request_hash="b" * 64,
        strategy=dict(
            strategy_id=candidate,
            stream_binding={"execution_stream_id": "execution_generic"},
        ),
        simulation={"perpetual_execution_spec": {"account": account}},
        workflow={},
        data_requirements={
            "start_date": "2026-06-01T00:00:00Z",
            "end_date": "2026-06-01T00:05:00Z",
        },
    )
    other = copy.deepcopy(request)
    other["strategy"]["strategy_id"] = "other-candidate"
    other["data_requirements"]["end_date"] = "2026-06-01T00:01:00Z"
    collection = snapshot / "requests.json"
    collection.write_text(json.dumps([other, request]))
    entry = dict(
        market_data_bundle_id=bundle_id,
        market_data_bundle_hash=digest,
        replay_request_collection="run/requests.json",
    )

    class Package:
        def require_candidate_artifact(self, run, candidate_id, kinds):
            p = result_path if kinds[0] == "perpetual_backtest_result.v1" else fill_path
            return dict(
                content_hash=hash_file(p), row_count=2, schema_version=kinds[0]
            ), p

        def read_artifact(self, *args):
            return result

        def verify_artifact_path(self, run, p):
            return dict(content_hash=hash_file(p))

    registry = SimpleNamespace(
        result_packages=Package(),
        app_paths={"root": tmp_path},
        resolve_run_paths=lambda run: {"snapshot_dir": snapshot},
        load_registry_entry=lambda run: entry,
    )
    reader = PerpetualDetailContractService(registry)
    monkeypatch.setattr(reader, "MAX_CHART_BARS", 2)
    monkeypatch.setattr(
        reader, "load_summary", lambda *a, **k: {"result_type": "usdt_perpetual"}
    )
    monkeypatch.setattr(
        mdb.MarketDataBundleV3,
        "open",
        lambda path: SimpleNamespace(
            read_manifest=lambda: json.loads(Path(path).read_text())
        ),
    )
    replay_calls = []

    def replay(m, root, **kwargs):
        replay_calls.append((m, root, kwargs))
        return dict(
            status="pass",
            bundle_id=m["bundle_id"],
            content_hash=m["seal"]["content_hash"],
        )

    monkeypatch.setattr(mdb, "validate_market_data_bundle_v3_replay", replay)
    request_checks = []
    monkeypatch.setattr(
        requests, "validate_engine_request", lambda r: request_checks.append(r)
    )
    projector = bridge.run_plot_bundle_via_cli
    plot_calls = []

    def project(payload, **kw):
        plot_calls.append(payload)
        return projector(payload, **kw)

    monkeypatch.setattr(bridge, "run_plot_bundle_via_cli", project)
    monkeypatch.setattr(module, "VALIDATOR", SimpleNamespace(validate=lambda r: None))
    index = snapshot / "index.json"
    index.write_text("{}")
    metadata = {
        "schema_version": "shared_matrix_artifact_metadata.v2",
        "index_path": str(index),
    }
    monkeypatch.setattr(
        module,
        "load_candidate_detail_index",
        lambda *a, **kw: {"tables": {"perpetual_fills": ref}},
    )
    return SimpleNamespace(
        reader=reader,
        registry=registry,
        result=result,
        entry=entry,
        manifest_path=manifest_path,
        fill_path=fill_path,
        fills=fills,
        ref=ref,
        hash_file=hash_file,
        metadata=metadata,
        candidate=candidate,
        load=lambda: reader.load_price_chart("run", candidate, metadata=metadata),
        replay_calls=replay_calls,
        plot_calls=plot_calls,
        request_checks=request_checks,
    )


def test_sealed_display_buckets_exact_markers_and_real_rust_operation(chart_reader):
    r = chart_reader
    bundle = r.load()
    chart = bundle["price_chart"]
    assert (
        bundle["schema_version"] == "plot_bundle.v1"
        and bundle["chart_type"] == "perpetual_price"
    )
    assert len(r.plot_calls) == 1 and len(r.replay_calls) == 1
    assert r.replay_calls[0][2]["batch_rows"] == 200
    assert r.request_checks[0]["strategy"]["strategy_id"] == r.candidate
    assert chart["original_bar_count"] == 5 and chart["displayed_bar_count"] == 2
    assert [
        (b["open"], b["high"], b["low"], b["close"], b["source_row_count"])
        for b in chart["bars"]
    ] == [(90.0, 1000.0, 78.0, 102.0, 3), (93.0, 114.0, 76.0, 104.0, 2)]
    assert chart["bars"][0]["start_time_ns"] == str(
        pd.Timestamp("2026-06-01T00:01:00Z").value
    )
    assert chart["bars"][-1]["end_time_ns"] == str(
        pd.Timestamp("2026-06-01T00:05:00Z").value
    )
    assert chart["original_fill_count"] == chart["displayed_fill_count"] == 2
    assert chart["markers"][1] == {
        key: value for key, value in r.fills[1].items() if key != "Backtest_id"
    }
    assert chart["markers"][1]["price_atoms"] == "9007199254740993"
    assert chart["markers"][1]["event_time_ns"].endswith("000000001")
    assert bundle["series"][0]["y"] == [102.0, 104.0]
    assert all(len(value) == 64 for value in bundle["source_hashes"])
    assert len(bundle["artifact_source_refs"]) == 4


def test_source_identity_mismatch_rejects_before_projector(chart_reader):
    chart_reader.result["source_content_hash"] = "c" * 64
    with pytest.raises(CashFinancialDetailError, match="chart_invalid"):
        chart_reader.load()
    assert not chart_reader.replay_calls and not chart_reader.plot_calls


def session_case(r):
    """Two sealed session labels, including the final bar at tail-session close."""
    manifest = json.loads(r.manifest_path.read_text())
    manifest["execution_stream"]["session_window_table"] = "CAL"
    manifest["tables"]["session_windows"] = {
        "CAL": dict(path="sessions.parquet", row_count=2)
    }
    r.manifest_path.write_text(json.dumps(manifest))
    sessions = [
        dict(
            session_label=f"2026-06-0{i + 1}",
            open_timestamp=pd.Timestamp(f"2026-06-0{i + 1}T00:00:00Z"),
            close_timestamp=pd.Timestamp(f"2026-06-0{i + 2}T00:00:00Z"),
        )
        for i in range(2)
    ]

    def write_sessions(rows):
        table = pa.Table.from_pylist(rows)
        for key in ["open_timestamp", "close_timestamp"]:
            col = table.schema.get_field_index(key)
            table = table.set_column(
                col, key, table.column(col).cast(pa.timestamp("ns", tz="UTC"))
            )
        pq.write_table(table, r.manifest_path.parent / "sessions.parquet")

    write_sessions(sessions)
    bars = pq.read_table(r.manifest_path.parent / "execution.parquet").to_pylist()
    times = [
        "2026-06-01T00:01:00Z",
        "2026-06-01T00:02:00Z",
        "2026-06-02T00:00:00Z",
        "2026-06-02T00:01:00Z",
        "2026-06-03T00:00:00Z",
    ]
    for i, row in enumerate(bars):
        row.update(
            event_timestamp=pd.Timestamp(times[i]),
            session_label="2026-06-01" if i < 3 else "2026-06-02",
        )

    def write_bars():
        for row in bars:
            row["available_timestamp"] = row["event_timestamp"]
        table = pa.Table.from_pylist(bars)
        for key in ["event_timestamp", "available_timestamp"]:
            col = table.schema.get_field_index(key)
            values = pa.array(
                [pd.Timestamp(row[key]).value for row in bars], type=pa.int64()
            ).cast(pa.timestamp("ns", tz="UTC"))
            table = table.set_column(col, key, values)
        pq.write_table(table, r.manifest_path.parent / "execution.parquet")

    write_bars()
    collection = r.manifest_path.parents[2] / "requests.json"
    requests = json.loads(collection.read_text())
    requests[0]["workflow"]["window"] = dict(
        history_start="2026-06-01", start="2026-06-01", end="2026-06-01"
    )
    requests[1]["workflow"]["window"] = dict(
        history_start="2026-05-31", start="2026-06-01", end="2026-06-02"
    )
    collection.write_text(json.dumps(requests))
    r.fills[0]["event_time_ns"] = str(pd.Timestamp("2026-06-01T00:00:00Z").value)
    r.fills[1]["event_time_ns"] = str(pd.Timestamp("2026-06-03T00:00:00Z").value)

    def write_fills():
        pq.write_table(pa.Table.from_pylist(r.fills), r.fill_path)
        r.ref["sha256"] = r.hash_file(r.fill_path)

    write_fills()
    return SimpleNamespace(
        sessions=sessions,
        write_sessions=write_sessions,
        bars=bars,
        write_bars=write_bars,
        requests=requests,
        collection=collection,
        write_fills=write_fills,
    )


def test_inclusive_candidate_sessions_keep_tail_and_exact_fill_endpoints(chart_reader):
    r = chart_reader
    session_case(r)
    chart = r.load()["price_chart"]
    assert chart["original_bar_count"] == 5 and chart["displayed_bar_count"] == 2
    assert chart["bars"][-1]["end_time_ns"] == str(
        pd.Timestamp("2026-06-03T00:00:00Z").value
    )
    assert chart["markers"][0]["event_time_ns"] == r.fills[0]["event_time_ns"]
    assert chart["markers"][-1]["event_time_ns"] == r.fills[1]["event_time_ns"]
    assert r.request_checks[0]["workflow"]["window"]["end"] == "2026-06-02"
    page = r.reader.load_page(
        "run",
        r.candidate,
        "perpetual_fills",
        metadata=r.metadata,
        fill_id=chart["markers"][-1]["fill_id"],
    )
    assert page["rows"] == [r.fills[-1]]


@pytest.mark.parametrize(
    "invalid",
    [
        "label",
        "missing_day",
        "order",
        "bar_bounds",
        "fill_bounds",
        "execution_fill_bounds",
    ],
)
def test_invalid_candidate_session_evidence_rejected(chart_reader, invalid):
    r = chart_reader
    s = session_case(r)
    if invalid == "label":
        s.requests[1]["workflow"]["window"]["history_start"] = "2026-6-01"
        s.collection.write_text(json.dumps(s.requests))
    elif invalid == "missing_day":
        s.sessions[1]["session_label"] = "2026-06-03"
        s.write_sessions(s.sessions)
    elif invalid == "order":
        s.write_sessions(list(reversed(s.sessions)))
    elif invalid == "bar_bounds":
        s.bars[-1]["event_timestamp"] = pd.Timestamp("2026-06-03T00:00:00.000000001Z")
        s.write_bars()
    elif invalid == "execution_fill_bounds":
        s.bars[-1]["event_timestamp"] = pd.Timestamp("2026-06-02T00:02:00Z")
        s.write_bars()
    else:
        r.fills[-1]["event_time_ns"] = str(
            pd.Timestamp("2026-06-03T00:00:00Z").value + 1
        )
        s.write_fills()
    with pytest.raises(CashFinancialDetailError, match="chart_invalid"):
        r.load()
    assert not r.plot_calls


def test_summary_and_missing_source_are_explicit(chart_reader, monkeypatch):
    r = chart_reader
    monkeypatch.setattr(
        r.reader,
        "load_summary",
        lambda *a, **kw: {"result_materialization": "summary_only"},
    )
    assert r.load() == {"available": False, "reason": "summary_only"}
    monkeypatch.setattr(r.reader, "load_summary", lambda *a, **kw: {})
    # Only rename fixture files outside Company; no production artifact mutation.
    r.manifest_path.rename(r.manifest_path.with_suffix(".saved"))
    ref = r.manifest_path.parents[2] / "market_data_bundle_ref.json"
    ref.rename(ref.with_suffix(".saved"))
    assert r.load() == {"available": False, "reason": "not_generated"}
    assert not r.plot_calls


def test_fill_id_scans_full_candidate_and_is_bound_to_cursor(chart_reader):
    r = chart_reader
    page = r.reader.load_page(
        "run",
        r.candidate,
        "perpetual_fills",
        metadata=r.metadata,
        fill_id=r.fills[1]["fill_id"],
        page_size=1,
    )
    assert (
        page["rows"] == [r.fills[1]]
        and page["pagination"]["row_count"] == 1
        and page["pagination"]["global_row_count"] == 2
    )
    first = r.reader.load_page(
        "run", r.candidate, "perpetual_fills", metadata=r.metadata, page_size=1
    )
    with pytest.raises(CashFinancialDetailError, match="cursor_identity"):
        r.reader.load_page(
            "run",
            r.candidate,
            "perpetual_fills",
            metadata=r.metadata,
            page_size=1,
            cursor=first["pagination"]["next_cursor"],
            fill_id=r.fills[1]["fill_id"],
        )
    with pytest.raises(CashFinancialDetailError, match="filter_section"):
        r.reader.load_page(
            "run",
            r.candidate,
            "perpetual_trade_cycles",
            metadata=r.metadata,
            fill_id=r.fills[1]["fill_id"],
        )


def test_zero_fills(chart_reader):
    r = chart_reader
    r.result["summary"]["actual_fills"] = 0
    # Preserve Parquet schema for an empty native table.
    pq.write_table(pq.read_table(r.fill_path).slice(0, 0), r.fill_path)
    r.ref.update(sha256=r.hash_file(r.fill_path), row_count=0)
    old = r.registry.result_packages.require_candidate_artifact
    r.registry.result_packages.require_candidate_artifact = (
        lambda run, candidate, kinds: (
            dict(old(run, candidate, kinds)[0], row_count=0),
            old(run, candidate, kinds)[1],
        )
    )
    assert r.load()["price_chart"]["original_fill_count"] == 0


def day_session_case(r):
    s = session_case(r)
    manifest = json.loads(r.manifest_path.read_text())
    manifest["execution_stream"]["bar_spec"]["unit"] = "day"
    manifest["tables"]["execution_rows"]["row_count"] = 2
    r.manifest_path.write_text(json.dumps(manifest))
    # Unequal six/seven-hour sessions prove no fixed 24-hour subtraction.
    for i, session in enumerate(s.sessions):
        session["open_timestamp"] = pd.Timestamp(f"2026-06-0{i + 1}T08:00:00Z")
        session["close_timestamp"] = pd.Timestamp(f"2026-06-0{i + 1}T{14 + i}:00:00Z")
    s.write_sessions(s.sessions)
    s.bars[:] = s.bars[:2]
    for row, session in zip(s.bars, s.sessions):
        row.update(
            session_label=session["session_label"],
            event_timestamp=session["close_timestamp"],
        )
    s.write_bars()
    r.fills[0]["event_time_ns"] = str(s.sessions[0]["open_timestamp"].value)
    r.fills[1]["event_time_ns"] = str(s.sessions[1]["close_timestamp"].value)
    s.write_fills()
    return s


def test_day_bars_use_sealed_session_windows_and_exact_fill_endpoints(chart_reader):
    r = chart_reader
    s = day_session_case(r)
    chart = r.load()["price_chart"]
    assert chart["original_bar_count"] == chart["displayed_bar_count"] == 2
    assert chart["bars"][-1]["end_time_ns"] == str(
        s.sessions[1]["close_timestamp"].value
    )
    assert chart["markers"][0]["event_time_ns"] == r.fills[0]["event_time_ns"]
    assert chart["markers"][-1]["event_time_ns"] == r.fills[1]["event_time_ns"]
    page = r.reader.load_page(
        "run",
        r.candidate,
        "perpetual_fills",
        metadata=r.metadata,
        fill_id=chart["markers"][-1]["fill_id"],
    )
    assert page["rows"] == [r.fills[-1]]


@pytest.mark.parametrize("invalid", ["missing_session", "outside_session", "no_bars"])
def test_day_bar_invalid_or_empty_sealed_evidence_fails_closed(chart_reader, invalid):
    r = chart_reader
    s = day_session_case(r)
    if invalid == "missing_session":
        s.sessions[1]["session_label"] = "2026-06-03"
        s.write_sessions(s.sessions)
    elif invalid == "outside_session":
        s.bars[0]["event_timestamp"] = s.sessions[0]["close_timestamp"] + pd.Timedelta(
            minutes=1
        )
        s.write_bars()
    else:
        path = r.manifest_path.parent / "execution.parquet"
        pq.write_table(pq.read_table(path).slice(0, 0), path)
        manifest = json.loads(r.manifest_path.read_text())
        manifest["tables"]["execution_rows"]["row_count"] = 0
        r.manifest_path.write_text(json.dumps(manifest))
    with pytest.raises(CashFinancialDetailError, match="chart_invalid"):
        r.load()


def test_http_chart_and_exact_fill_routing(chart_reader, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient
    from app.api.app import create_app
    from app.api.service import AppAPIService
    from app.runtime.registry import AppRegistry

    r = chart_reader
    api = object.__new__(AppAPIService)
    api.registry = AppRegistry(tmp_path)
    api.product_root = tmp_path
    api.registry.resolve_run_paths = lambda run: r.registry.resolve_run_paths(run)
    snapshot = api.registry.resolve_run_paths("run")["snapshot_dir"]
    (snapshot / "backtest_result_index.json").write_text(
        json.dumps(
            {
                "backtests": [
                    {"backtest_id": r.candidate, "result_type": "usdt_perpetual"}
                ]
            }
        )
    )
    api._canonical_backtest_id = lambda run, value: r.candidate
    api.payloads = SimpleNamespace(
        load_committed_candidate_index_metadata=lambda run: r.metadata
    )
    api.perpetual_detail_contract = r.reader
    monkeypatch.setattr("app.api.app.AppAPIService", lambda root, **kwargs: api)
    client = TestClient(create_app(tmp_path), base_url="http://127.0.0.1")
    response = client.get("/api/app/backtests/run/legacy/perpetual-price-chart")
    assert response.status_code == 200, response.text
    assert response.json()["price_chart"]["candidate_id"] == r.candidate
    response = client.get(
        "/api/app/backtests/run/" + r.candidate + "/sections/perpetual_fills",
        params={"fill_id": r.fills[1]["fill_id"]},
    )
    assert response.status_code == 200 and response.json()["rows"] == [r.fills[1]]
    r.result["source_content_hash"] = "c" * 64
    response = client.get("/api/app/backtests/run/legacy/perpetual-price-chart")
    assert (
        response.status_code == 409
        and response.json()["error"]["code"] == "perpetual_chart_invalid"
    )
