"""Saved package binding only; Rust bridge stub, no CLI or financial rerun."""

import copy
import hashlib
import json
from types import SimpleNamespace

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.perpetual_detail_contract import PerpetualDetailContractService
from app.runtime.result_package import ResultPackageStore


@pytest.fixture
def saved(tmp_path, monkeypatch):
    import app.api.perpetual_detail_contract as module
    from runtime_transport import rust_core_bridge as bridge

    store = ResultPackageStore(tmp_path)
    table, native, index = (
        tmp_path / name for name in ["cycles.parquet", "result.json", "index.json"]
    )
    rows = [
        dict(Backtest_id="candidate", completed=True, net_realized_atoms="10"),
        dict(Backtest_id="candidate", completed=True, net_realized_atoms="-4"),
    ]
    rows += [
        dict(
            Backtest_id="candidate",
            completed=False,
            net_realized_atoms="9007199254740993",
        )
        for _ in range(201)
    ]
    state = SimpleNamespace(
        rows=rows, calls=[], ref={}, result={}, table=table, native=native, index=index
    )

    def digest(path):
        return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()

    def publish():
        pq.write_table(pa.Table.from_pylist(state.rows), table, row_group_size=51)
        state.ref.update(
            path=str(table), row_count=len(state.rows), sha256=digest(table)
        )
        if not state.result:
            state.result.update(
                schema_version="perpetual_backtest_result.v1",
                candidate_id="candidate",
                execution_spec={
                    "account": {
                        "identity": {"base_currency": "USDT"},
                        "scales": {"money_scale": 8},
                    }
                },
                summary={
                    "closed_trade_statistics_available": True,
                    "trade_summary": {
                        "available": True,
                        "completed_count": 2,
                        "winning_count": 1,
                        "completed_net_realized_atoms": "6",
                    },
                },
                artifacts={"perpetual_trade_cycles": state.ref},
            )
        native.write_text(json.dumps(state.result), encoding="utf-8")
        index.write_text(
            json.dumps({"perpetual_trade_cycles": state.ref}), encoding="utf-8"
        )
        store.publish(
            run_id="run",
            workflow="single_backtest",
            candidates=[{"candidate_id": "candidate"}],
            artifacts=[
                dict(
                    path=table,
                    artifact_type="perpetual_trade_cycles.v1",
                    schema_version="perpetual_trade_cycles.v1",
                    row_count=len(state.rows),
                    candidate_id="candidate",
                ),
                dict(
                    path=native,
                    artifact_type="perpetual_backtest_result.v1",
                    schema_version="perpetual_backtest_result.v1",
                    row_count=1,
                    candidate_id="candidate",
                ),
                dict(
                    path=index,
                    artifact_type="candidate_index",
                    schema_version="1.0",
                    row_count=1,
                ),
            ],
        )

    publish()
    reader = PerpetualDetailContractService(
        SimpleNamespace(
            result_packages=store,
            resolve_run_paths=lambda run: {"snapshot_dir": tmp_path},
        )
    )

    # The existing full summary validator/index parser are covered separately;
    # this fixture still reads native JSON through the real package hash reader.
    def summary(run, candidate, **kwargs):
        result = store.read_artifact(run, candidate, "perpetual_backtest_result.v1")
        return dict(
            result_type="usdt_perpetual",
            execution_spec=result["execution_spec"],
            summary=result["summary"],
            result_materialization=result.get("result_materialization", "full"),
        )

    monkeypatch.setattr(reader, "load_summary", summary)
    monkeypatch.setattr(
        module, "VALIDATOR", SimpleNamespace(validate=lambda value: None)
    )
    monkeypatch.setattr(
        module,
        "load_candidate_detail_index",
        lambda *args, **kwargs: {"tables": {"perpetual_trade_cycles": state.ref}},
    )

    def project(payload, **kwargs):
        state.calls.append(copy.deepcopy(payload))
        return dict(
            schema_version="perpetual_trade_report.v1",
            run_id="run",
            candidate_id="candidate",
            source_hash=payload["source_hash"],
            currency="USDT",
            money_scale=8,
            scope="candidate",
            available=True,
            reason=None,
            cycle_row_count=len(payload["cycles"]),
            statistics=dict(
                **copy.deepcopy(payload["expected_summary"]),
                open_count=201,
                losing_count=1,
                breakeven_count=0,
                positive_net_realized_atoms="10",
                negative_net_realized_atoms="-4",
                mean_pnl={"atoms_numerator": "6", "completed_cycle_denominator": 2},
                profit_factor=2.5,
                profit_factor_reason=None,
            ),
            positive_lorenz={
                "population": "positive_completed_cycles_ascending_net_realized_atoms",
                "positive_cycle_count": 1,
                "all_positive_atoms": "10",
                "display_points": [
                    {
                        "positive_cycle_index": 0,
                        "cycle_fraction": 0.0,
                        "profit_fraction": 0.0,
                    },
                    {
                        "positive_cycle_index": 1,
                        "cycle_fraction": 1.0,
                        "profit_fraction": 1.0,
                    },
                ],
            },
            positive_gini=0.0,
            positive_lorenz_reason=None,
            percentage_analysis={
                "available": False,
                "reason": "opening_evidence_unavailable",
            },
            histogram=[dict(lower_atoms="-4", upper_atoms="10", count=2)],
        )

    monkeypatch.setattr(bridge, "run_perpetual_trade_report_via_cli", project)
    state.publish, state.reader, state.project = publish, reader, project
    state.load = lambda: reader.load_trade_report(
        "run",
        "candidate",
        metadata={
            "schema_version": "shared_matrix_artifact_metadata.v2",
            "index_path": str(index),
        },
    )
    return state


def test_full_three_column_scan_and_exact_expected_summary(saved):
    response = saved.load()
    payload = saved.calls[0]
    assert len(payload["cycles"]) == 203
    assert payload["cycles"] == [
        {key: row[key] for key in ["completed", "net_realized_atoms"]}
        for row in saved.rows
    ]
    assert payload["cycles"][-1]["net_realized_atoms"] == "9007199254740993"
    assert payload["expected_summary"] == {
        "completed_count": 2,
        "winning_count": 1,
        "completed_net_realized_atoms": "6",
    }
    assert response["source_hash"] == saved.ref["sha256"]
    assert payload["percentage_evidence"] == {
        "unavailable_reason": "opening_evidence_unavailable"
    }
    assert response["available"] is True


@pytest.mark.parametrize("file", ["table", "native", "index"])
def test_changed_committed_bytes_are_contract_errors(saved, file):
    path = getattr(saved, file)
    with path.open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(CashFinancialDetailError):
        saved.load()
    assert not saved.calls


def test_foreign_candidate_and_non_i64_values_rejected(saved):
    saved.rows[-1]["Backtest_id"] = "other"
    saved.publish()
    with pytest.raises(CashFinancialDetailError):
        saved.load()
    saved.rows[-1].update(Backtest_id="candidate", net_realized_atoms=str(2**63))
    saved.publish()
    with pytest.raises(CashFinancialDetailError):
        saved.load()
    assert not saved.calls


@pytest.mark.parametrize(
    "kind,reason",
    [
        ("summary", "summary_only_replay_required"),
        ("missing", "original_account_receipt_projection_unavailable"),
    ],
)
def test_unavailable_is_not_fake_zero_report(saved, kind, reason):
    if kind == "summary":
        saved.result["result_materialization"] = "summary_only"
    else:
        saved.result["summary"] = {
            "closed_trade_statistics_available": False,
            "trade_summary": {"available": False},
        }
    saved.publish()
    report = saved.load()
    assert (
        report["available"] is False
        and report["reason"] == reason
        and report["statistics"] is None
    )
    assert (
        report["source_hash"] is None
        and report["currency"] == "USDT"
        and report["money_scale"] == 8
    )
    assert not saved.calls


def test_20001_rows_budget_without_bridge(saved):
    saved.rows = [saved.rows[-1]] * 20001
    saved.publish()
    report = saved.load()
    assert report["available"] is False and report["reason"] == "cycle_budget_exceeded"
    assert report["source_hash"] == saved.ref["sha256"] and not saved.calls


@pytest.mark.parametrize(
    "field,value",
    [
        ("schema_version", "other"),
        ("candidate_id", "other"),
        ("source_hash", "sha256:" + "0" * 64),
        ("money_scale", True),
    ],
)
def test_foreign_rust_response_rejected(saved, monkeypatch, field, value):
    from runtime_transport import rust_core_bridge as bridge

    def bad(payload, **kwargs):
        result = saved.project(payload, **kwargs)
        result[field] = value
        return result

    monkeypatch.setattr(bridge, "run_perpetual_trade_report_via_cli", bad)
    with pytest.raises(CashFinancialDetailError):
        saved.load()


def test_rust_summary_failure_not_downgraded_to_unavailable(saved, monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    saved.result["summary"]["trade_summary"]["completed_net_realized_atoms"] = "7"
    saved.publish()

    def reject(payload, **kwargs):
        assert payload["expected_summary"]["completed_net_realized_atoms"] == "7"
        raise ValueError("saved completed/winning/net summary mismatch")

    monkeypatch.setattr(bridge, "run_perpetual_trade_report_via_cli", reject)
    with pytest.raises(CashFinancialDetailError):
        saved.load()


def test_rust_response_budget_is_bounded(saved, monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    def oversized(payload, **kwargs):
        result = saved.project(payload, **kwargs)
        result["extra"] = "x" * (512 * 1024)
        return result

    monkeypatch.setattr(bridge, "run_perpetual_trade_report_via_cli", oversized)
    with pytest.raises(CashFinancialDetailError):
        saved.load()


def test_bridge_uses_existing_single_operation_transport(monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    calls = []
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda *args, **kwargs: calls.append((args, kwargs)) or {"ok": True},
    )
    assert bridge.run_perpetual_trade_report_via_cli({"cycles": []}, timeout=11) == {
        "ok": True
    }
    assert calls == [(("perpetual_trade_report", {"cycles": []}), {"timeout": 11})]


@pytest.mark.parametrize(
    "kind",
    [
        "full_count",
        "gini_range",
        "gini_bool",
        "population",
        "winner_count",
        "amount",
        "endpoint",
        "order",
        "above_equality",
        "points_budget",
        "reason",
        "missing_curve",
        "outcome_count",
        "point_index_fraction",
        "mean_denominator",
    ],
)
def test_positive_lorenz_contract_rejects_malformed_native_fields(
    saved, monkeypatch, kind
):
    from runtime_transport import rust_core_bridge as bridge

    def bad(payload, **kwargs):
        report = saved.project(payload, **kwargs)
        curve = report["positive_lorenz"]
        if kind == "full_count":
            report["cycle_row_count"] = 202
        elif kind == "gini_range":
            report["positive_gini"] = 1.1
        elif kind == "gini_bool":
            report["positive_gini"] = True
        elif kind == "population":
            curve["population"] = "all_cycles"
        elif kind == "winner_count":
            curve["positive_cycle_count"] = 2
        elif kind == "amount":
            curve["all_positive_atoms"] = "11"
        elif kind == "endpoint":
            curve["display_points"][-1]["profit_fraction"] = 0.9
        elif kind == "order":
            curve["display_points"].reverse()
        elif kind == "above_equality":
            curve["display_points"].insert(
                1, dict(positive_cycle_index=0, cycle_fraction=0.0, profit_fraction=0.1)
            )
        elif kind == "points_budget":
            curve["display_points"] *= 101
        elif kind == "reason":
            report["positive_lorenz_reason"] = "no_positive_pnl"
        elif kind == "missing_curve":
            report["positive_lorenz"] = None
        elif kind == "outcome_count":
            report["statistics"]["losing_count"] = 2
        elif kind == "point_index_fraction":
            curve["display_points"].insert(
                1, dict(positive_cycle_index=0, cycle_fraction=0.5, profit_fraction=0.0)
            )
        elif kind == "mean_denominator":
            report["statistics"]["mean_pnl"]["completed_cycle_denominator"] = 1
        return report

    monkeypatch.setattr(bridge, "run_perpetual_trade_report_via_cli", bad)
    with pytest.raises(CashFinancialDetailError):
        saved.load()
