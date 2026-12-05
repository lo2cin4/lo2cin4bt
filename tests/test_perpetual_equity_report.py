"""Verified saved package -> mocked Rust operation; no real CLI/financial run."""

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
        tmp_path / name for name in ("valuation.parquet", "result.json", "index.json")
    )
    rows = [
        dict(
            Backtest_id="candidate",
            observation_time_ns=str(i // 2),
            session_label="2026-01-01" if i == 0 else "2026-01-02",
            opening_equity_anchor=i == 0,
            equity_atoms="9007199254740993",
        )
        for i in range(203)
    ]
    state = SimpleNamespace(
        rows=rows, calls=[], ref={}, result={}, table=table, native=native, index=index
    )

    def publish():
        pq.write_table(pa.Table.from_pylist(state.rows), table, row_group_size=51)
        state.ref.update(
            path=str(table),
            row_count=len(state.rows),
            sha256="sha256:" + hashlib.sha256(table.read_bytes()).hexdigest(),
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
                summary={},
                artifacts={"perpetual_valuation_series": state.ref},
            )
        native.write_text(json.dumps(state.result), encoding="utf8")
        index.write_text(
            json.dumps({"perpetual_valuation_series": state.ref}), encoding="utf8"
        )
        store.publish(
            run_id="run",
            workflow="single_backtest",
            candidates=[{"candidate_id": "candidate"}],
            artifacts=[
                dict(
                    path=table,
                    artifact_type="perpetual_valuation_series.v1",
                    schema_version="perpetual_valuation_series.v1",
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

    def summary(run, candidate, **kwargs):
        result = store.read_artifact(run, candidate, "perpetual_backtest_result.v1")
        return dict(
            result_type="usdt_perpetual",
            execution_spec=result["execution_spec"],
            summary=result["summary"],
            result_materialization=result.get("result_materialization", "full"),
        )

    # Existing load_summary/schema/index parser have their own tests. Package SHA
    # verification and actual parquet scanning remain real in this fixture.
    monkeypatch.setattr(reader, "load_summary", summary)
    monkeypatch.setattr(
        module, "VALIDATOR", SimpleNamespace(validate=lambda value: None)
    )
    monkeypatch.setattr(
        module,
        "load_candidate_detail_index",
        lambda *args, **kwargs: {"tables": {"perpetual_valuation_series": state.ref}},
    )

    def project(payload, **kwargs):
        state.calls.append(copy.deepcopy(payload))
        values = payload["valuations"]
        points = (
            [
                dict(
                    row_index=i,
                    **values[i],
                    running_peak_atoms="9007199254740993",
                    drawdown=0,
                    drawdown_reason=None,
                )
                for i in (0, len(values) - 1)
            ]
            if len(values) > 1
            else []
        )
        return dict(
            schema_version="perpetual_equity_report.v1",
            run_id="run",
            candidate_id="candidate",
            source_hash=payload["source_hash"],
            scope="candidate",
            currency="USDT",
            money_scale=8,
            available=bool(values),
            reason=None if values else "no_valuations",
            capability_status="available" if values else "unavailable",
            valuation_row_count=len(values),
            definitions={"coverage": "observed only"},
            statistics=dict(
                opening_equity_atoms=values[0]["equity_atoms"],
                terminal_equity_atoms=values[-1]["equity_atoms"],
                start_time_ns=values[0]["observation_time_ns"],
                end_time_ns=values[-1]["observation_time_ns"],
                deepest_drawdown_row_index=0,
                recovery_segment_count=0,
                recovered_segment_count=0,
                maximum_drawdown=0,
                average_drawdown=0,
                average_drawdown_reason=None,
                recovery_factor=None,
                recovery_factor_reason="no_negative_drawdown",
                recovered_duration_p75_ns=None,
                recovered_duration_p90_ns=None,
                recovery_percentile_reason="no_recovered_segments",
                longest_observed_duration_ns="0",
            )
            if values
            else None,
            display_points=points,
            maximum_drawdown_segment=None,
            recovery_segments=[],
            recovery_segments_omitted_count=0,
            months=[dict(coverage="observed", partial=True)] if values else [],
            years=[],
        )

    monkeypatch.setattr(bridge, "run_perpetual_equity_report_via_cli", project)
    state.publish, state.reader, state.project = publish, reader, project
    state.load = lambda: reader.load_equity_report(
        "run",
        "candidate",
        metadata={
            "schema_version": "shared_matrix_artifact_metadata.v2",
            "index_path": str(index),
        },
    )
    return state


def test_complete_native_order_exact_atoms_and_lazy_bridge(saved):
    result = saved.load()
    payload = saved.calls[0]
    assert payload["valuations"] == [
        {
            key: row[key]
            for key in (
                "observation_time_ns",
                "session_label",
                "opening_equity_anchor",
                "equity_atoms",
            )
        }
        for row in saved.rows
    ]
    assert len(payload["valuations"]) == 203
    assert (
        payload["valuations"][0]["observation_time_ns"]
        == payload["valuations"][1]["observation_time_ns"]
    )
    assert result["statistics"]["terminal_equity_atoms"] == "9007199254740993"
    assert result["source_hash"] == saved.ref["sha256"]


@pytest.mark.parametrize("file", ["table", "native", "index"])
def test_changed_committed_bytes_rejected_before_rust(saved, file):
    with getattr(saved, file).open("ab") as stream:
        stream.write(b"changed")
    with pytest.raises(CashFinancialDetailError):
        saved.load()
    assert not saved.calls


@pytest.mark.parametrize(
    "field,value",
    [
        ("Backtest_id", "foreign"),
        ("equity_atoms", str(2**63)),
        ("observation_time_ns", "-1"),
        ("opening_equity_anchor", True),
        ("session_label", "2026-02-30"),
    ],
)
def test_foreign_or_malformed_native_row_rejected(saved, field, value):
    saved.rows[-1][field] = value
    saved.publish()
    with pytest.raises(CashFinancialDetailError):
        saved.load()
    assert not saved.calls


def test_summary_only_and_200001_budget_do_not_call_rust(saved):
    saved.result["result_materialization"] = "summary_only"
    saved.publish()
    result = saved.load()
    assert (
        result["reason"] == "summary_only_replay_required"
        and result["statistics"] is None
    )
    saved.result.pop("result_materialization")
    saved.rows = [saved.rows[0]] + [saved.rows[-1]] * 200000
    saved.publish()
    result = saved.load()
    assert (
        result["reason"] == "valuation_budget_exceeded"
        and result["valuation_row_count"] == 200001
    )
    assert result["source_hash"] == saved.ref["sha256"] and not saved.calls


@pytest.mark.parametrize(
    "field,value",
    [
        ("run_id", "foreign"),
        ("candidate_id", "foreign"),
        ("source_hash", "sha256:" + "0" * 64),
        ("money_scale", True),
        ("valuation_row_count", 202),
    ],
)
def test_rust_identity_and_full_count_must_echo(saved, monkeypatch, field, value):
    from runtime_transport import rust_core_bridge as bridge

    def bad(payload, **kwargs):
        report = saved.project(payload, **kwargs)
        report[field] = value
        return report

    monkeypatch.setattr(bridge, "run_perpetual_equity_report_via_cli", bad)
    with pytest.raises(CashFinancialDetailError):
        saved.load()


@pytest.mark.parametrize(
    "kind",
    [
        "endpoint",
        "point_echo",
        "points_budget",
        "segments_budget",
        "omission",
        "coverage",
        "bytes_budget",
        "nan",
    ],
)
def test_rust_endpoints_bounds_and_output_contract(saved, monkeypatch, kind):
    from runtime_transport import rust_core_bridge as bridge

    def bad(payload, **kwargs):
        report = saved.project(payload, **kwargs)
        if kind == "endpoint":
            report["statistics"]["opening_equity_atoms"] = "1"
        if kind == "point_echo":
            report["display_points"][-1]["equity_atoms"] = "1"
        if kind == "points_budget":
            report["display_points"] *= 1001
        if kind == "segments_budget":
            report["recovery_segments"] = [{}] * 21
        if kind == "omission":
            report["recovery_segments_omitted_count"] = 1
        if kind == "coverage":
            report["months"][0]["partial"] = False
        if kind == "bytes_budget":
            report["definitions"]["padding"] = "x" * (2 * 1024 * 1024)
        if kind == "nan":
            report["statistics"]["maximum_drawdown"] = float("nan")
        return report

    monkeypatch.setattr(bridge, "run_perpetual_equity_report_via_cli", bad)
    with pytest.raises(CashFinancialDetailError):
        saved.load()


def test_response_uses_chart_2mib_budget_not_trade_512kib(saved, monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    def large_valid(payload, **kwargs):
        report = saved.project(payload, **kwargs)
        report["definitions"]["padding"] = "x" * (600 * 1024)
        return report

    monkeypatch.setattr(bridge, "run_perpetual_equity_report_via_cli", large_valid)
    assert saved.load()["available"] is True


def test_bridge_is_only_existing_operation_transport(monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    calls = []
    monkeypatch.setattr(
        bridge,
        "_run_engine_service_operation",
        lambda *args, **kwargs: calls.append((args, kwargs)) or {"ok": True},
    )
    assert bridge.run_perpetual_equity_report_via_cli(
        {"valuations": []}, timeout=11
    ) == {"ok": True}
    assert calls == [(("perpetual_equity_report", {"valuations": []}), {"timeout": 11})]


@pytest.mark.parametrize(
    "field,value",
    [
        ("average_drawdown", 0.1),
        ("average_drawdown", None),
        ("average_drawdown_reason", "wrong"),
        ("recovery_factor", 1),
        ("recovery_factor_reason", None),
        ("recovered_duration_p75_ns", "1"),
        ("recovered_duration_p90_ns", False),
        ("recovery_percentile_reason", None),
    ],
)
def test_rust_risk_extensions_are_validated(saved, monkeypatch, field, value):
    from runtime_transport import rust_core_bridge as bridge

    def bad(payload, **kwargs):
        report = saved.project(payload, **kwargs)
        report["statistics"][field] = value
        return report

    monkeypatch.setattr(bridge, "run_perpetual_equity_report_via_cli", bad)
    with pytest.raises(CashFinancialDetailError):
        saved.load()


@pytest.mark.parametrize(
    "tamper",
    [
        "missing_when_negative",
        "present_when_zero",
        "wrong_trough_index",
        "wrong_peak_time",
        "wrong_depth",
        "wrong_duration",
        "recovered_missing_end",
        "open_with_recovery_time",
    ],
)
def test_maximum_drawdown_segment_contract_validation(saved, monkeypatch, tamper):
    from runtime_transport import rust_core_bridge as bridge

    def project_with_segment(payload, **kwargs):
        report = saved.project(payload, **kwargs)
        values = payload["valuations"]
        valid_seg = dict(
            peak_row_index=10,
            first_underwater_row_index=11,
            trough_row_index=20,
            recovery_row_index=30,
            peak_time_ns=values[10]["observation_time_ns"],
            trough_time_ns=values[20]["observation_time_ns"],
            recovery_time_ns=values[30]["observation_time_ns"],
            observed_until_time_ns=values[30]["observation_time_ns"],
            duration_ns=str(
                int(values[30]["observation_time_ns"])
                - int(values[10]["observation_time_ns"])
            ),
            drawdown=-0.25,
            status="recovered",
        )
        if tamper == "present_when_zero":
            report["maximum_drawdown_segment"] = valid_seg
            return report
        report["statistics"]["maximum_drawdown"] = -0.25
        report["statistics"]["average_drawdown"] = -0.25
        report["statistics"]["recovery_factor"] = 0.0
        report["statistics"]["recovery_factor_reason"] = None
        report["statistics"]["deepest_drawdown_row_index"] = 20
        report["statistics"]["recovery_segment_count"] = 1
        report["statistics"]["recovered_segment_count"] = 1
        report["statistics"]["recovered_duration_p75_ns"] = valid_seg["duration_ns"]
        report["statistics"]["recovered_duration_p90_ns"] = valid_seg["duration_ns"]
        report["statistics"]["recovery_percentile_reason"] = None
        report["statistics"]["longest_observed_duration_ns"] = valid_seg["duration_ns"]
        report["display_points"].insert(
            1,
            dict(
                row_index=20,
                **values[20],
                running_peak_atoms="9007199254740993",
                drawdown=-0.25,
                drawdown_reason=None,
            ),
        )
        report["recovery_segments"] = [
            {
                k: valid_seg[k]
                for k in (
                    "peak_row_index",
                    "first_underwater_row_index",
                    "recovery_row_index",
                    "peak_time_ns",
                    "recovery_time_ns",
                    "observed_until_time_ns",
                    "duration_ns",
                    "status",
                )
            }
        ]
        seg = copy.deepcopy(valid_seg)
        if tamper == "missing_when_negative":
            seg = None
        elif tamper == "wrong_trough_index":
            seg["trough_row_index"] = 19
        elif tamper == "wrong_peak_time":
            seg["peak_time_ns"] = "999999"
        elif tamper == "wrong_depth":
            seg["drawdown"] = -0.10
        elif tamper == "wrong_duration":
            seg["duration_ns"] = "999999"
        elif tamper == "recovered_missing_end":
            seg["recovery_row_index"] = None
            seg["recovery_time_ns"] = None
        elif tamper == "open_with_recovery_time":
            seg["status"] = "open"
            seg["recovery_row_index"] = None
        report["maximum_drawdown_segment"] = seg
        return report

    monkeypatch.setattr(bridge, "run_perpetual_equity_report_via_cli", project_with_segment)
    with pytest.raises(CashFinancialDetailError):
        saved.load()


def test_maximum_drawdown_segment_accepts_valid_deeper_shorter_segment(saved, monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    def project_valid(payload, **kwargs):
        report = saved.project(payload, **kwargs)
        values = payload["valuations"]
        long_dur = str(int(values[100]["observation_time_ns"]) - int(values[0]["observation_time_ns"]))
        deep_dur = str(int(values[140]["observation_time_ns"]) - int(values[120]["observation_time_ns"]))
        report["statistics"].update(
            maximum_drawdown=-0.25,
            average_drawdown=-0.175,
            recovery_factor=0.0,
            recovery_factor_reason=None,
            deepest_drawdown_row_index=130,
            recovery_segment_count=2,
            recovered_segment_count=2,
            recovered_duration_p75_ns=long_dur,
            recovered_duration_p90_ns=long_dur,
            recovery_percentile_reason=None,
            longest_observed_duration_ns=long_dur,
        )
        report["display_points"].insert(
            1,
            dict(
                row_index=130,
                **values[130],
                running_peak_atoms="9007199254740993",
                drawdown=-0.25,
                drawdown_reason=None,
            ),
        )
        report["recovery_segments"] = [
            dict(
                peak_row_index=0,
                first_underwater_row_index=1,
                recovery_row_index=100,
                peak_time_ns=values[0]["observation_time_ns"],
                recovery_time_ns=values[100]["observation_time_ns"],
                observed_until_time_ns=values[100]["observation_time_ns"],
                duration_ns=long_dur,
                status="recovered",
            ),
            dict(
                peak_row_index=120,
                first_underwater_row_index=121,
                recovery_row_index=140,
                peak_time_ns=values[120]["observation_time_ns"],
                recovery_time_ns=values[140]["observation_time_ns"],
                observed_until_time_ns=values[140]["observation_time_ns"],
                duration_ns=deep_dur,
                status="recovered",
            ),
        ]
        report["maximum_drawdown_segment"] = dict(
            peak_row_index=120,
            first_underwater_row_index=121,
            trough_row_index=130,
            recovery_row_index=140,
            peak_time_ns=values[120]["observation_time_ns"],
            trough_time_ns=values[130]["observation_time_ns"],
            recovery_time_ns=values[140]["observation_time_ns"],
            observed_until_time_ns=values[140]["observation_time_ns"],
            duration_ns=deep_dur,
            drawdown=-0.25,
            status="recovered",
        )
        return report

    monkeypatch.setattr(bridge, "run_perpetual_equity_report_via_cli", project_valid)
    loaded = saved.load()
    assert loaded["maximum_drawdown_segment"]["peak_row_index"] == 120
    assert loaded["maximum_drawdown_segment"]["trough_row_index"] == 130
    assert loaded["maximum_drawdown_segment"]["recovery_row_index"] == 140
    assert loaded["maximum_drawdown_segment"]["drawdown"] == -0.25
