"""C1a source transport and output contract only; no Python financial oracle."""

import copy
import hashlib
import json
import sqlite3
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.api.perpetual_trade_evidence import (
    load_percentage_evidence,
    validate_percentage_analysis,
)


def source(tmp_path, mutation=None, *, journal_padding=0, row_count=1, cycles=None):
    path = tmp_path / "fills.parquet"
    journal = tmp_path / "period.sqlite"
    scales = dict(
        money_scale=0,
        price_scale=0,
        quantity_scale=0,
        money_increment=1,
        price_increment=1,
        quantity_increment=1,
    )
    account = dict(identity={"candidate_id": "c"}, scales=scales)
    context = json.dumps(dict(config=account, sealed_source_sha256="source")).encode()
    raw = [
        dict(
            order_id="o",
            price=10,
            quantity=2,
            account_receipt=dict(event_id="f", opened_quantity=2, closed_quantity=0),
        )
    ]
    if mutation == "receipt":
        raw[0]["account_receipt"]["event_id"] = "foreign"
    if mutation == "price":
        raw[0]["price"] = 11
    if mutation == "duplicate":
        raw.append(copy.deepcopy(raw[0]))
    if mutation == "missing_receipt":
        raw[0].pop("account_receipt")
    record = json.dumps(
        {"outcome": {"Activation": {"fills": raw}}, "padding": "x" * journal_padding}
    ).encode()
    records = [record] + [
        json.dumps({"outcome": {}, "padding": "x" * journal_padding}).encode()
    ] * (row_count - 1)
    payload_bytes = sum(map(len, records))
    conn = sqlite3.connect(journal)
    conn.execute(
        "create table execution_journal_meta(singleton,schema,context,count,digest,payload_bytes)"
    )
    conn.execute("create table execution_journal_rows(cursor,record)")
    conn.execute(
        "insert into execution_journal_meta values(1,?,?,?,?,?)",
        ("execution_journal.v1", context, row_count, "digest", payload_bytes),
    )
    conn.executemany(
        "insert into execution_journal_rows values(?,?)", enumerate(records, 1)
    )
    if mutation == "cursor":
        conn.execute("update execution_journal_rows set cursor=2 where cursor=1")
    conn.commit()
    conn.close()
    pq.write_table(
        pa.Table.from_pylist(
            [
                dict(
                    Backtest_id="c",
                    fill_id="f",
                    order_id="o",
                    side="buy",
                    quantity_atoms="2",
                    price_atoms="10",
                    open_cycle_id="1",
                    close_cycle_id=None,
                )
            ]
        ),
        path,
    )

    def digest(p):
        return "sha256:" + hashlib.sha256(p.read_bytes()).hexdigest()

    ref = dict(path=str(path), sha256=digest(path), row_count=1)
    receipt = dict(
        journal_head=dict(
            count=row_count, digest="digest", payload_bytes=payload_bytes
        ),
        execution_context_sha256=hashlib.sha256(context).hexdigest(),
        source_binding_sha256="source",
    )
    result = dict(
        artifacts={"perpetual_fills": ref},
        journal_path=str(journal),
        journal_sha256=digest(journal),
        execution_spec={"account": account},
        receipt={"account_receipt": receipt},
    )
    if mutation == "hash":
        ref["sha256"] = "sha256:" + "0" * 64
    if mutation == "head":
        receipt["journal_head"]["count"] = 2
    if mutation == "identity":
        account = copy.deepcopy(account)
        account["identity"]["candidate_id"] = "foreign"
        result["execution_spec"]["account"] = account
    if mutation == "count":
        ref["row_count"] = 2
    if mutation == "journal_hash":
        result["journal_sha256"] = "sha256:" + "0" * 64
    records = {"perpetual_fills.v1": path, "perpetual_account_journal.v1": journal}
    if mutation == "missing_journal":
        records.pop("perpetual_account_journal.v1")

    def require(run, candidate, kinds):
        p = records[kinds[0]]
        return dict(row_count=1, schema_version=kinds[0]), p

    package = SimpleNamespace(
        require_candidate_artifact=require,
        verify_artifact_path=lambda run, p: {"content_hash": digest(p)},
    )

    def validate(row, candidate):
        if row["Backtest_id"] != candidate:
            raise ValueError("foreign")

    service = SimpleNamespace(
        registry=SimpleNamespace(result_packages=package), _validate_row=validate
    )
    evidence = load_percentage_evidence(
        service,
        "r",
        "c",
        result,
        {"tables": {"perpetual_fills": ref}},
        cycles or [],
        "sha256:" + "a" * 64,
    )
    return evidence


def test_original_receipt_transport_has_no_denominator_math(tmp_path):
    e = source(tmp_path)
    assert e["fill_row_count"] == 1
    assert e["fills"][0]["receipt"] == dict(
        event_id="f", opened_quantity=2, closed_quantity=0
    )
    assert e["fills"][0]["price_atoms"] == "10"
    assert set(e["source_hashes"]) == {"cycles", "fills", "journal"}
    assert "opening_notional_atoms" not in e["fills"][0]


@pytest.mark.parametrize(
    "mutation",
    [
        "hash",
        "head",
        "identity",
        "count",
        "journal_hash",
        "receipt",
        "price",
        "duplicate",
        "missing_receipt",
        "missing_journal",
        "cursor",
    ],
)
def test_wrong_source_or_raw_fill_is_optional_unavailable(tmp_path, mutation):
    assert source(tmp_path, mutation) == {
        "unavailable_reason": "opening_evidence_unavailable"
    }


def test_fill_budget_fails_before_receipt_loading(tmp_path, monkeypatch):
    import app.api.perpetual_trade_evidence as module

    monkeypatch.setattr(module, "MAX_FILLS", 0)
    assert source(tmp_path) == {
        "unavailable_reason": "percentage_input_budget_exceeded"
    }


def test_large_streamed_journal_with_one_retained_fill_is_available(
    tmp_path, monkeypatch
):
    import app.api.perpetual_trade_evidence as module

    # Scale the retained cap down: scanned non-fill payload exceeds it, while
    # the one exact retained fill fits. No large fixture or whole-journal list.
    monkeypatch.setattr(module, "MAX_EVIDENCE_BYTES", 4096)
    e = source(tmp_path, journal_padding=2048, row_count=8)
    assert e["fill_row_count"] == 1
    assert len(json.dumps(e).encode()) < 4096


def test_actual_retained_evidence_limit_remains_unavailable(tmp_path, monkeypatch):
    import app.api.perpetual_trade_evidence as module

    monkeypatch.setattr(module, "MAX_EVIDENCE_BYTES", 4096)
    assert source(tmp_path, cycles=[{"cycle_id": "x" * 4096}]) == {
        "unavailable_reason": "percentage_input_budget_exceeded"
    }


def test_stream_scan_limit_is_independent_and_still_bounded(tmp_path, monkeypatch):
    import app.api.perpetual_trade_evidence as module

    monkeypatch.setattr(module, "MAX_SCAN_BYTES", 4096)
    assert source(tmp_path, journal_padding=2048, row_count=8) == {
        "unavailable_reason": "percentage_input_budget_exceeded"
    }


def aggregate():
    hashes = {k: "sha256:" + "a" * 64 for k in ("cycles", "fills", "journal")}
    evidence = dict(source_hashes=hashes, fill_row_count=2)
    p = dict(
        available=True,
        reason=None,
        definition="cycle_net_including_fees_funding_over_opening_notional.v1",
        source_hashes=hashes,
        cycle_row_count=1,
        fill_row_count=2,
        completed_count=1,
        mean_winning_fraction=0.1,
        mean_losing_fraction=None,
        histogram=[dict(lower_fraction=0.1, upper_fraction=0.1, count=1)],
        acf=dict(available=False, reason="fewer_than_five_completed_cycles"),
        audit_samples=[
            dict(
                cycle_id="1",
                exit_time_ns="1",
                opening_notional_atoms="10",
                net_realized_atoms="1",
                net_return_fraction=0.1,
            )
        ],
    )
    return p, evidence


def test_percentage_aggregate_contract_and_explicit_unavailable():
    p, e = aggregate()
    validate_percentage_analysis(p, e, 1, 1)
    validate_percentage_analysis(
        {"available": False, "reason": "opening_evidence_unavailable"}, {}, 1, 1
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "hash",
        "population",
        "fill_count",
        "mean",
        "bins",
        "bin_count",
        "sample",
        "denominator",
        "acf",
        "missing",
    ],
)
def test_percentage_contract_rejects_malformed_native_fields(mutation):
    p, e = aggregate()
    p = copy.deepcopy(p)
    if mutation == "hash":
        p["source_hashes"]["journal"] = "foreign"
    elif mutation == "population":
        p["completed_count"] = True
    elif mutation == "fill_count":
        p["fill_row_count"] = 3
    elif mutation == "mean":
        p["mean_winning_fraction"] = -0.1
    elif mutation == "bins":
        p["histogram"] *= 21
    elif mutation == "bin_count":
        p["histogram"][0]["count"] = 0
    elif mutation == "sample":
        p["audit_samples"][0]["net_return_fraction"] = float("nan")
    elif mutation == "denominator":
        p["audit_samples"][0]["opening_notional_atoms"] = "0"
    elif mutation == "acf":
        p["acf"]["available"] = True
    else:
        p = None
    with pytest.raises(ValueError):
        validate_percentage_analysis(p, e, 1, 1)
