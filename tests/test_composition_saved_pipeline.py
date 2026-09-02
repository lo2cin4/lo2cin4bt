"""Saved result -> verified descriptors -> persistent Rust -> committed Parquet.

Synthetic inputs only. Expected portfolio values are hand-computed independently
of the Rust composer; the actual asset ledger is produced by the existing kernel.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from app.runtime.composition_service import CompositionService, JOB_SCHEMA
from app.runtime.composition_sources import (
    CompositionSources,
    CompositionSourceError,
    RESULT_ROLES,
)
from app.runtime.registry import AppRegistry
from app.runtime.result_dependencies import ResultDependencyError
from runtime_contracts.candidate_detail_locator import write_candidate_detail_index
from runtime_transport.rust_core_bridge import run_timeline_accounting_via_cli

CANDIDATE = "example:single_backtest:fixed"


def save_source(registry, run_id, returns, seconds=3600, indexed=False):
    parent = registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
    parent.mkdir(parents=True, exist_ok=True)
    first = datetime(2026, 1, 1, tzinfo=timezone.utc)
    closes = [first + timedelta(seconds=seconds * (i + 1)) for i in range(len(returns))]
    keys = [t.isoformat().replace("+00:00", "Z") for t in closes]
    labels = [(t - timedelta(seconds=seconds)).date().isoformat() for t in closes]
    result = run_timeline_accounting_via_cli(
        {
            "config": {
                "starting_equity": 100.0,
                "cost_rate": 0.0,
                "max_gross_exposure": 1.0,
                "allow_short": False,
                "session_label_by_event_time": dict(zip(keys, labels)),
            },
            "checkpoints": [
                {
                    "date": key,
                    "phase": "close",
                    "returns": {"A": value},
                    "actions": (
                        [
                            {
                                "action": "set_target_weights",
                                "target_weights": {"A": 1.0 if i == 0 else 0.0},
                            }
                        ]
                        if i in {0, len(returns) - 1}
                        else []
                    ),
                }
                for i, (key, value) in enumerate(zip(keys, returns))
            ],
        }
    )
    artifacts = []
    paths = {}
    counts = {}

    def add_json(name, body):
        path = parent / name
        path.write_text(json.dumps(body), encoding="utf-8")
        artifacts.append(
            {
                "path": path,
                "artifact_type": name,
                "schema_version": body["schema_version"],
                "row_count": 1,
            }
        )
        return path

    def add_table(name, rows):
        path = parent / (name + ".parquet")
        pq.write_table(pa.Table.from_pylist(rows), path)
        artifacts.append(
            {
                "path": path,
                "artifact_type": name,
                "schema_version": "fixture_table.v1",
                "row_count": len(rows),
            }
        )
        paths[name] = str(path)
        counts[name] = len(rows)

    for role in sorted(RESULT_ROLES):
        rows = [
            row | {"Backtest_id": CANDIDATE} for row in result["result_tables"][role]
        ]
        add_table(role, rows)
    add_table(
        "execution_rows",
        [
            {
                "execution_stream_id": "execution",
                "symbol": "A",
                "session_label": label,
                "event_timestamp": time,
                "available_timestamp": time,
            }
            for time, label in zip(closes, labels)
        ],
    )
    windows = []
    for label in sorted(set(labels)):
        start = datetime.fromisoformat(label).replace(tzinfo=timezone.utc)
        windows.append(
            {
                "calendar_id": "CRYPTO_24_7",
                "session_label": label,
                "open_timestamp": start,
                "close_timestamp": start + timedelta(days=1),
            }
        )
    add_table("session_windows", windows)
    unit, step = ("day", 1) if seconds == 86400 else ("minute", seconds // 60)
    add_json(
        "market.json",
        {
            "schema_version": "market_data_bundle.v3",
            "bundle_id": "mdbv3-sha256-" + "c" * 64,
            "seal": {"state": "sealed", "content_hash": "c" * 64},
            "execution_stream": {
                "stream_id": "execution",
                "symbols": ["A"],
                "calendar_id": "CRYPTO_24_7",
                "bar_spec": {"aggregation": "time", "step": step, "unit": unit},
                "timestamp_semantics": {
                    "timestamp_convention": "bar_close",
                    "availability_policy": "bar_close",
                    "interval_boundary": "left_open_right_closed",
                },
                "table": "execution_rows",
                "session_window_table": "CRYPTO_24_7",
            },
            "tables": {
                "execution_rows": {
                    "path": "execution_rows.parquet",
                    "row_count": counts["execution_rows"],
                },
                "session_windows": {
                    "CRYPTO_24_7": {
                        "path": "session_windows.parquet",
                        "row_count": len(windows),
                    }
                },
            },
        },
    )
    validation = {"status": "valid", "result_validation": result["result_validation"]}
    if indexed:
        refs = {
            role: {"path": paths[role], "row_count": counts[role]}
            for role in RESULT_ROLES
        }
        locator = parent / "fixture_candidate_detail_locator.json"
        locator.write_text("{}", encoding="utf-8")
        metadata = write_candidate_detail_index(
            {
                "locator_path": str(locator),
                "storage_run_id": "fixture",
                "candidate_count": 1,
                "candidate_refs": {CANDIDATE: {"candidate_index": 0, "tables": refs}},
            },
            managed_root=parent,
        )
        index = Path(metadata["index_path"])
        artifacts.append(
            {
                "path": index,
                "artifact_type": "candidate_index",
                "schema_version": "candidate_detail_index.v1",
                "row_count": pq.ParquetFile(index).metadata.num_rows,
            }
        )
        validation["rust_artifact_bundle"] = {
            "run_id": "fixture",
            "candidate_count": 1,
            "candidate_index_schema": "candidate_detail_index.v1",
            "candidate_index_path": str(index),
            "candidate_index_content_hash": metadata["index_content_hash"],
        }
    canonical_path = add_json(
        "canonical.json",
        {
            "schema_version": "canonical_result_bundle.v1",
            "candidate_count": 1,
            "bundle_paths": (
                {role: paths[role] for role in RESULT_ROLES} if not indexed else {}
            ),
            "candidates": [
                {
                    "strategy_id": CANDIDATE,
                    "config": {
                        "resolved_params": {"window": 10},
                        "simulation": {
                            "account": {
                                "balance_mode": "normalized_equity",
                                "base_currency": "USD",
                            }
                        },
                    },
                    "run_validation": validation,
                }
            ],
        },
    )
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": CANDIDATE}],
        artifacts=artifacts,
    )
    return canonical_path


def job_for(registry, run_ids):
    reader = CompositionSources(registry.result_packages)
    weight = 10000 // len(run_ids)
    return {
        "schema_version": JOB_SCHEMA,
        "name": "Saved test composition",
        "config": {
            "schema_version": "strategy_composition.v1",
            "mode": "initial_only",
            "rebalance_schedule": None,
            "rebalance_fee_bps": 0,
            "risk_free_rate_annual": 0.04,
            "rolling_window": 3,
            "rolling_pairs": [[0, 1]] if len(run_ids) == 2 else [],
            "valuation_mode": "unconverted_return_index",
        },
        "sources": [
            {
                "identity": reader.describe(run, CANDIDATE, weight)["identity"],
                "weight_bps": weight,
            }
            for run in run_ids
        ],
    }


def read_role(registry, run_id, role):
    package = registry.result_packages.load_committed(run_id)
    record = next(r for r in package["artifacts"] if r["artifact_type"] == role)
    path = registry.result_packages.app_root / record["relative_path"]
    registry.result_packages.verify_artifact_path(run_id, path)
    return (
        json.loads(path.read_text()) if path.suffix == ".json" else pq.read_table(path)
    )


@pytest.mark.parametrize("indexed", [False, True])
def test_full_and_indexed_sources_roundtrip_without_overview_or_price_fetch(
    tmp_path, indexed
):
    registry = AppRegistry(tmp_path)
    save_source(registry, "first", [0, 0.2, 0, 0], indexed=indexed)
    save_source(registry, "second", [0, -0.2, 0.25, 0], indexed=indexed)
    job = job_for(registry, ["first", "second"])
    events = []
    result = CompositionService(registry).run(job, lambda *event: events.append(event))
    assert result["status"] == "completed"
    run = result["run_id"]
    curve = read_role(registry, run, "composition_equity")
    assert pa.types.is_int64(curve.schema.field("time_ms").type)
    assert curve["equity"].to_pylist() == pytest.approx([100, 100, 110, 110])
    manifest = read_role(registry, run, "composition_manifest")
    assert manifest["trade_statistics"]["included_count"] == 2
    assert manifest["trade_statistics"]["win_rate"]["value"] == 0.5
    assert manifest["weights_bps"] == [5000, 5000]
    assert len(registry.result_packages.load_committed(run)["artifacts"]) == 10
    cash = read_role(registry, run, "composition_trade_attribution")
    assert pa.types.is_int64(cash.schema.field("entry_time_ms").type)
    assert sum(cash["net_pnl"].to_pylist()) == pytest.approx(10)
    assert manifest["cash_attribution"]["reconciled_net_pnl"]["value"] == pytest.approx(
        10
    )
    assert registry.result_dependencies.dependents("first") == [run]
    with pytest.raises(ResultDependencyError):
        registry.delete_run_artifacts("first")
    # Deletion of our synthetic composition releases only its own outgoing pins.
    registry.delete_run_artifacts(run)
    assert registry.result_dependencies.dependents("first") == []
    assert registry.result_packages.load_committed("first")["status"] == "committed"
    assert events[0][0] == "composition_preflight"


def test_minute_and_hour_sources_compound_at_the_coarsest_frequency(tmp_path):
    registry = AppRegistry(tmp_path)
    minute = [0.0] * 60
    for rate in [0.01, -0.02, 0.03]:
        minute.extend([(1 + rate) ** (1 / 60) - 1] * 60)
    save_source(registry, "minute", minute, seconds=60)
    save_source(registry, "hour", [0, 0.01, -0.02, 0.03])
    result = CompositionService(registry).run(
        job_for(registry, ["minute", "hour"]), lambda *_: None
    )
    curve = read_role(registry, result["run_id"], "composition_equity")
    assert curve["equity"].to_pylist() == pytest.approx(
        [100, 101, 98.98, 101.9494], rel=1e-11
    )
    assert len(curve) == 4
    correlation = read_role(registry, result["run_id"], "composition_correlations")
    assert correlation["pearson"].to_pylist() == pytest.approx([1.0, 1.0, 1.0])
    assert read_role(registry, result["run_id"], "composition_manifest")[
        "aligned_period"
    ] == {"kind": "fixed", "seconds": 3600}


@pytest.mark.parametrize("seconds", [86400, 3600])
def test_daily_canonical_nav_alias_requires_daily_execution_evidence(tmp_path, seconds):
    registry = AppRegistry(tmp_path)
    path = save_source(registry, "daily", [0, 0.1, -0.05, 0.02], seconds=seconds)
    canonical = json.loads(path.read_text())
    candidate = canonical["candidates"][0]
    refs = canonical["bundle_paths"]
    refs["equity_curve"] = refs.pop("execution_equity_curve")
    counts = candidate["run_validation"]["result_validation"]["table_row_counts"]
    counts["equity_curve"] = counts.pop("execution_equity_curve")
    path.write_text(json.dumps(canonical))
    registry.result_packages.append_artifacts(
        run_id="daily",
        artifacts=[
            {
                "path": path,
                "artifact_type": path.name,
                "schema_version": "canonical_result_bundle.v1",
                "row_count": 1,
            }
        ],
    )
    if seconds == 3600:
        with pytest.raises(CompositionSourceError, match="complete asset ledger"):
            job_for(registry, ["daily"])
    else:
        result = CompositionService(registry).run(
            job_for(registry, ["daily"]), lambda *_: None
        )
        assert read_role(registry, result["run_id"], "composition_equity")[
            "equity"
        ].to_pylist() == pytest.approx([100, 110, 104.5, 106.59])


def test_periodic_allocation_charges_only_outer_transfers(tmp_path):
    registry = AppRegistry(tmp_path)
    save_source(registry, "first", [0, 0.2, 0, 0])
    save_source(registry, "second", [0, -0.2, 0.25, 0])
    job = job_for(registry, ["first", "second"])
    job["config"].update(
        mode="periodic", rebalance_schedule="every_observation", rebalance_fee_bps=100
    )
    result = CompositionService(registry).run(job, lambda *_: None)
    rows = read_role(registry, result["run_id"], "composition_equity").to_pylist()
    # At t1 the sleeves are 60/40; 20 absolute transfer costs .20.
    assert rows[0]["equity"] == 100 and rows[0]["rebalance_fee"] == 0
    assert rows[1]["equity"] == pytest.approx(99.8)
    assert rows[1]["rebalance_fee"] == pytest.approx(0.2)
    assert rows[-1]["rebalance_fee"] == 0  # no unused rebalance on last row
    manifest = read_role(registry, result["run_id"], "composition_manifest")
    assert rows[-1]["equity"] == pytest.approx(
        100 + sum(manifest["cumulative_sleeve_pnl"]) - manifest["total_rebalance_fees"]
    )
    cash = read_role(registry, result["run_id"], "composition_trade_attribution")
    assert sum(cash["net_pnl"].to_pylist()) - manifest["cash_attribution"][
        "outer_rebalance_fees"
    ] == pytest.approx(rows[-1]["equity"] - 100)


def test_saved_open_trade_changes_funding_and_cash_winner_without_changing_source(
    tmp_path,
):
    registry = AppRegistry(tmp_path)
    save_source(registry, "a", [0, 1, -0.5, 0])
    save_source(registry, "b", [0, 0, -0.2, 0])
    job = job_for(registry, ["a", "b"])
    job["config"].update(mode="periodic", rebalance_schedule="every_observation")
    result = CompositionService(registry).run(job, lambda *_: None)
    manifest = read_role(registry, result["run_id"], "composition_manifest")
    cash = read_role(
        registry, result["run_id"], "composition_trade_attribution"
    ).to_pylist()
    assert [r["net_pnl"] for r in cash] == pytest.approx([12.5, -15])
    assert manifest["trade_statistics"]["capital_weighted_profit_factor"][
        "value"
    ] == pytest.approx(5 / 6)
    assert manifest["trade_statistics"]["win_rate"]["value"] == 0
    assert manifest["cash_attribution"]["win_rate"]["value"] == 0.5
    job["config"].update(mode="initial_only", rebalance_schedule=None)
    initial = CompositionService(registry).run(job, lambda *_: None)
    assert read_role(registry, initial["run_id"], "composition_trade_attribution")[
        "net_pnl"
    ].to_pylist() == pytest.approx([0, -10])


def test_composition_shares_the_existing_fifo_lane_and_never_projects_as_backtest(
    tmp_path, monkeypatch
):
    from app.api.service import AppAPIService
    from tests.test_scheduler_sequential import _wait_for_terminal

    service = AppAPIService(tmp_path)
    save_source(service.registry, "first", [0, 0.2, 0, 0])
    job = job_for(service.registry, ["first"])
    config = tmp_path / "workspace" / "compositions" / "case.json"
    config.parent.mkdir(parents=True)
    config.write_text(json.dumps(job), encoding="utf-8")
    backtest = tmp_path / "workspace" / "runs" / "first.json"
    backtest.parent.mkdir(parents=True, exist_ok=True)
    backtest.write_text("{}", encoding="utf-8")
    started = []

    def run_backtest(*_):
        started.append("backtest")
        return {"status": "completed", "run_id": None}

    original = service.runtime.run_composition_config

    def run_composition(*args):
        started.append("composition")
        return original(*args)

    monkeypatch.setattr(service.runtime, "run_autorunner_config", run_backtest)
    monkeypatch.setattr(service.runtime, "run_composition_config", run_composition)
    monkeypatch.setattr(
        service.payloads,
        "ensure_run_payloads",
        lambda *_a, **_k: pytest.fail("composition is not a backtest projection"),
    )
    batch = service.scheduler.submit_batch("mixed", [str(backtest), str(config)])
    terminal = _wait_for_terminal(service, batch["batch_id"], timeout=10)
    assert started == ["backtest", "composition"]
    assert service.scheduler.capacity == 1
    assert [j["status"] for j in terminal["jobs"]] == ["completed", "completed"]


@pytest.mark.parametrize(
    "damage",
    [
        "metadata",
        "identity",
        "table",
        "clock_gap",
        "actual_weights",
        "pnl_amount",
        "pnl_time",
        "canceled",
        "publication",
    ],
)
def test_failed_source_or_publication_never_becomes_a_success_or_leaks_pins(
    tmp_path, monkeypatch, damage
):
    registry = AppRegistry(tmp_path)
    metadata = save_source(registry, "first", [0, 0.2, 0, 0])
    job = job_for(registry, ["first"])
    parent = metadata.parent
    if damage == "metadata":
        metadata.write_text("{}")
    elif damage == "identity":
        job["sources"][0]["identity"]["parameter_hash"] = "0" * 64
    elif damage == "table":
        (parent / "execution_equity_curve.parquet").write_bytes(b"broken")
    elif damage in {"clock_gap", "actual_weights", "pnl_amount", "pnl_time"}:
        path = parent / (
            "execution_rows.parquet"
            if damage == "clock_gap"
            else (
                "asset_pnl_ledger.parquet"
                if damage.startswith("pnl_")
                else "execution_equity_curve.parquet"
            )
        )
        table = pq.read_table(path)
        if damage.startswith("pnl_"):
            records = table.to_pylist()
            records[0][
                "Net_pnl" if damage == "pnl_amount" else "Observation_index"
            ] = 99
            table = pa.Table.from_pylist(records, schema=table.schema)
        else:
            table = (
                table.take(pa.array([0, 2, 3]))
                if damage == "clock_gap"
                else table.drop(["Observation_basis"])
            )
        pq.write_table(table, path)
        # Simulate an internally consistent yet incomplete producer publication.
        registry.result_packages.append_artifacts(
            run_id="first",
            artifacts=[
                {
                    "path": path,
                    "artifact_type": path.stem,
                    "schema_version": "fixture_table.v1",
                    "row_count": len(table),
                }
            ],
        )
    elif damage == "publication":
        monkeypatch.setattr(
            registry,
            "publish_result_package",
            lambda **_: (_ for _ in ()).throw(OSError("synthetic publication failure")),
        )

    def emit(stage, message):
        if damage == "canceled" and stage == "composition":
            raise RuntimeError("synthetic cancellation")

    with pytest.raises((ValueError, RuntimeError, OSError)):
        CompositionService(registry).run(job, emit)
    assert registry.result_dependencies.dependents("first") == []
    assert [p.name for p in registry.result_packages.package_root.glob("*.json")] == [
        "first.json"
    ]


def test_committed_result_keeps_dependencies_if_final_registry_write_fails(
    tmp_path, monkeypatch
):
    registry = AppRegistry(tmp_path)
    save_source(registry, "first", [0, 0.2, 0, 0])
    original = registry.write_registry_entry

    def write(entry):
        if entry["status"] == "completed":
            raise OSError("registry unavailable after commit")
        return original(entry)

    monkeypatch.setattr(registry, "write_registry_entry", write)
    with pytest.raises(OSError, match="registry unavailable"):
        CompositionService(registry).run(job_for(registry, ["first"]), lambda *_: None)
    (dependent,) = registry.result_dependencies.dependents("first")
    assert (
        read_role(registry, dependent, "composition_manifest")["validation"]["status"]
        == "valid"
    )
    assert registry.load_registry_entry(dependent)["status"] == "recovery_required"


def test_bridge_has_no_elapsed_deadline_and_waits_for_cancel_terminal(monkeypatch):
    import runtime_transport.rust_core_bridge as bridge

    events = []

    class Client:
        def execute(self, operation, payload, **kwargs):
            assert kwargs["timeout"] is None  # zero means ONE second in the transport.
            kwargs["progress_callback"]({"message": "source"})
            events.append("terminal")
            raise RuntimeError("Rust canceled")

        def cancel_request(self, request_id):
            assert request_id.startswith("composition-")
            events.append("cancel")
            return True

    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", Client())
    with pytest.raises(ValueError, match="user canceled"):
        bridge.run_strategy_composition_files(
            {},
            progress_callback=lambda _: (_ for _ in ()).throw(
                ValueError("user canceled")
            ),
        )
    assert events == ["cancel", "terminal"]


def test_valuation_weights_are_drifted_holdings_not_the_previous_order_target():
    output = run_timeline_accounting_via_cli(
        {
            "config": {
                "starting_equity": 100.0,
                "cost_rate": 0.0,
                "max_gross_exposure": 1.0,
                "allow_short": False,
            },
            "checkpoints": [
                {
                    "date": "2026-01-01",
                    "phase": "close",
                    "returns": {"A": 0.0, "B": 0.0},
                    "actions": [
                        {
                            "action": "set_target_weights",
                            "target_weights": {"A": 0.5, "B": 0.5},
                        }
                    ],
                },
                {
                    "date": "2026-01-02",
                    "phase": "close",
                    "returns": {"A": 1.0, "B": 0.0},
                    "actions": [],
                },
            ],
        }
    )
    last = output["result_tables"]["execution_equity_curve"][-1]
    assert last["Equity_value"] == 150
    assert last["Actual_weight_A"] == pytest.approx(2 / 3)
    assert last["Actual_weight_B"] == pytest.approx(1 / 3)
    assert last["Actual_cash_weight"] == pytest.approx(0)


def test_post_validation_output_change_is_rejected_at_the_commit_boundary(
    tmp_path, monkeypatch
):
    registry = AppRegistry(tmp_path)
    save_source(registry, "first", [0, 0.2, 0, 0])
    publish = registry.publish_result_package

    def changed_after_validation(**kwargs):
        artifact = next(
            a for a in kwargs["artifacts"] if a["artifact_type"] == "composition_equity"
        )
        path = Path(artifact["path"])
        table = pq.read_table(path)
        column = table.schema.get_field_index("equity")
        table = table.set_column(column, "equity", pa.array([999.0] * len(table)))
        pq.write_table(table, path)
        return publish(**kwargs)

    monkeypatch.setattr(registry, "publish_result_package", changed_after_validation)
    with pytest.raises(ValueError, match="artifact_changed"):
        CompositionService(registry).run(job_for(registry, ["first"]), lambda *_: None)
    assert registry.result_dependencies.dependents("first") == []
    assert [p.name for p in registry.result_packages.package_root.glob("*.json")] == [
        "first.json"
    ]
