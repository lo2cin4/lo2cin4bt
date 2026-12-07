from __future__ import annotations

import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from app.api.candidate_detail_contract import CandidateDetailContractService
from app.api.service import AppAPIService
from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.candidate_detail_locator import write_candidate_detail_index
from app.runtime.runtime import AppRuntimeService


def _write_two_candidate_shared_tables(
    root: Path, candidate_ids: list[str]
) -> tuple[Path, Path, dict[str, dict[str, str]]]:
    managed = root / "managed_artifacts"
    portfolio = managed / "portfolio"
    portfolio.mkdir(parents=True, exist_ok=True)
    source_rows = []
    table_paths: dict[str, list[str]] = {name: [] for name in (
        "bar_time_audit", "equity_curve", "execution_equity_curve", "holdings",
        "rebalance_audit", "rebalance_trades", "risk_gate_events", "settlements",
    )}
    candidate_tables: dict[str, dict[str, str]] = {}
    times = pd.date_range("2024-01-01", periods=3, freq="D")
    empty_table_columns = {
        "risk_gate_events": [
            "Action", "Affected_assets", "Backtest_id", "Gate", "Observed",
            "Resulting_target_weights", "Threshold", "Time",
        ],
        "settlements": [
            "Asset", "Backtest_id", "Cash_delta", "Order_id",
            "Remaining_sessions", "Status",
        ],
    }
    for index, candidate_id in enumerate(candidate_ids):
        equity_rows = []
        for offset, timestamp in enumerate(times):
            equity = 100.0 + index + offset
            row = {
                "Backtest_id": candidate_id,
                "Time": timestamp,
                "Session_label": timestamp.strftime("%Y-%m-%d"),
                "Equity_value": equity,
                "Portfolio_return": 0.01 if offset else 0.0,
                "Turnover": 0.0,
                "Trade_cost": 0.0,
                "Borrow_cost": 0.0,
                "Cost_drag": 0.0,
                "Selected_count": 1.0,
                "Gross_exposure": 1.0,
                "Cash_weight": 0.0,
                "Close": 100.0 + offset,
                "Trade_action": 1.0 if offset == 1 else 0.0,
                "Trade_return": 0.01 if offset else None,
                "Position_size": 1.0,
                "BAH_Equity": 100.0 + offset,
                "BAH_Return": 0.01 if offset else 0.0,
                "Drawdown": 0.0,
                "BAH_Drawdown": 0.0,
            }
            equity_rows.append(row)
            source_rows.append(row)
        table_data = {
            "equity_curve": equity_rows,
            "execution_equity_curve": equity_rows,
            "holdings": [{
                "Asset": "BTCUSDT", "Backtest_id": candidate_id, "Eligible": True,
                "Rank": 1.0, "Score": 1.0, "Selected": True,
                "Target_weight": 1.0, "Time": times[1].isoformat(),
            }],
            "rebalance_audit": [{
                "Backtest_id": candidate_id, "Cost_rate": 0.001,
                "Equity_value": 101.0, "Ranked_candidates": "[\"BTCUSDT\"]",
                "Rebalance": True, "Selected_assets": "[\"BTCUSDT\"]",
                "Selected_count": 1.0, "Time": times[1].isoformat(),
                "Trade_cost": 0.0, "Turnover": 0.0,
            }],
            "rebalance_trades": [{
                "Action": "buy", "Allocated_cost": 0.0, "Asset": "BTCUSDT",
                "Backtest_id": candidate_id, "Before_weight": 0.0,
                "Eligible": True, "Order_id": f"order-{index}", "Rank": 1.0,
                "Reason": "signal", "Score": 1.0, "Selected": True,
                "Target_weight": 1.0, "Time": times[1].isoformat(),
                "Trade_delta": 1.0, "Trade_turnover": 1.0,
            }],
            "risk_gate_events": [],
            "settlements": [],
            "bar_time_audit": [{
                "Backtest_id": candidate_id, "Payload": json.dumps(
                    {"candidate_id": candidate_id, "terminal_decisions": []}
                ), "Row_index": 0.0, "Section": "terminal_decisions",
            }],
        }
        candidate_tables[candidate_id] = {}
        for table_name, rows in table_data.items():
            path = portfolio / f"{index}_{table_name}.parquet"
            pd.DataFrame(
                rows, columns=empty_table_columns.get(table_name)
            ).to_parquet(path, index=False)
            table_paths[table_name].append(str(path))
            candidate_tables[candidate_id][table_name] = str(path)

    storage_run_id = "two_candidate_storage"
    locator_path = portfolio / "candidate_detail_locator.json"
    locator_path.write_text(json.dumps({
        "schema_version": "candidate_detail_locator_manifest.v1",
        "contract_id": "lo2cin4bt.candidate_detail_locator_manifest.v1",
        "run_id": storage_run_id,
        "reader": "shared_backtest_detail_reader.v1",
        "source": "managed_rust_result_tables",
        "status": "source_tables_ready",
        "candidate_count": len(candidate_ids),
        "table_paths": table_paths,
        "candidates": [
            {"candidate_id": candidate_id, "candidate_index": index,
             "tables": {name: {"path": path, "row_count": len(pd.read_parquet(path))}
                        for name, path in candidate_tables[candidate_id].items()}}
            for index, candidate_id in enumerate(candidate_ids)
        ],
    }, indent=2), encoding="utf-8")
    source_path = portfolio / "canonical_execution_equity_curve.parquet"
    pd.DataFrame(source_rows).to_parquet(source_path, index=False)
    return source_path, locator_path, candidate_tables


@pytest.mark.parametrize('long_name', [False, True])
def test_canonical_metrics_materialization_deduplicates_shared_table_paths(
    tmp_path: Path, long_name: bool,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "shared-table-metrics-dedup"
    candidate_ids = [
        "calendar:parameter_matrix:monday",
        "calendar:parameter_matrix:tuesday",
    ]
    paths = runtime.registry.build_run_paths(run_id)
    portfolio = paths["snapshot_dir"] / "managed_artifacts" / "portfolio"
    portfolio.mkdir(parents=True, exist_ok=True)
    from runtime_contracts.windows_path_io import io_path, read_text
    shared_path = portfolio / (('x' * 170 if long_name else '') + 'execution_equity_curve.parquet')
    if long_name:
        assert len(str(shared_path)) > 260
    rows = []
    for candidate_id in candidate_ids:
        for day, equity in (("2024-01-01", 100.0), ("2024-01-02", 101.0)):
            rows.append(
                {
                    "Backtest_id": candidate_id,
                    "Time": day,
                    "Session_label": day,
                    "Equity_value": equity,
                }
            )
    pd.DataFrame(rows).to_parquet(io_path(shared_path), index=False)
    reports = [
        {
            "schema_version": "result_validation_report.v1",
            "status": "valid",
            "result_schema_version": "rust_accounting_result_tables.v1",
            "result_hash": hashlib.sha256(candidate_id.encode()).hexdigest(),
            "table_row_counts": {"equity_curve": 2},
            "checks": [],
            "errors": [],
            "warnings": [],
        }
        for candidate_id in candidate_ids
    ]
    backtest_results = {
        "portfolio_matrix_summary": {
            "rows": [
                {"backtest_id": candidate_id, "strategy_id": candidate_id}
                for candidate_id in candidate_ids
            ],
            "shared_artifact_metadata": {
                "schema_version": "shared_matrix_artifact_metadata.v1",
                "table_paths": {
                    "execution_equity_curve": [str(shared_path), str(shared_path)]
                },
            },
        }
    }

    bundle_path = runtime._ensure_canonical_result_bundle(  # noqa: SLF001
        run_id=run_id,
        backtest_results=backtest_results,
        reports=reports,
    )

    assert bundle_path is not None
    bundle = json.loads(read_text(bundle_path, encoding="utf-8"))
    canonical = pd.read_parquet(io_path(bundle["bundle_paths"]["execution_equity_curve"]))
    assert canonical["Backtest_id"].tolist() == [
        candidate_ids[0],
        candidate_ids[0],
        candidate_ids[1],
        candidate_ids[1],
    ]


def test_single_result_summary_without_shared_metadata_uses_exported_bundle(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    candidate_id = "allocation:single_backtest:fixed"
    report = {
        "schema_version": "result_validation_report.v1",
        "status": "valid",
        "result_schema_version": "rust_accounting_result_tables.v1",
        "result_hash": hashlib.sha256(candidate_id.encode()).hexdigest(),
        "table_row_counts": {"equity_curve": 2},
        "checks": [],
        "errors": [],
        "warnings": [],
    }

    result = runtime._ensure_canonical_result_bundle(  # noqa: SLF001
        run_id="single-summary-no-shared-metadata",
        backtest_results={
            "portfolio_matrix_summary": {
                "variant_count": 1,
                "retained_result_count": 1,
                "rows": [
                    {
                        "backtest_id": candidate_id,
                        "strategy_id": candidate_id,
                    }
                ],
            }
        },
        reports=[report],
    )

    assert result is None


def test_canonical_matrix_bundle_publishes_declared_shared_asset_ledgers(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "shared-ledger-canonical-bundle"
    candidate_ids = [
        "btc_sma:parameter_matrix:n_10",
        "btc_sma:parameter_matrix:n_20",
    ]
    paths = runtime.registry.build_run_paths(run_id)
    managed_root = (paths["snapshot_dir"] / "managed_artifacts").resolve()
    portfolio = managed_root / "portfolio"
    portfolio.mkdir(parents=True, exist_ok=True)

    equity_path = portfolio / "execution_equity_curve.parquet"
    pd.DataFrame(
        [
            {
                "Backtest_id": candidate_id,
                "Time": day,
                "Session_label": day,
                "Equity_value": equity,
            }
            for candidate_id in candidate_ids
            for day, equity in (("2024-01-01", 100.0), ("2024-01-02", 101.0))
        ]
    ).to_parquet(equity_path, index=False)

    ledger_rows = {
        "asset_trade_ledger": [],
        "asset_fill_ledger": [],
        "asset_ledger_summary": [
            {"Backtest_id": candidate_id, "Status": "validated"}
            for candidate_id in candidate_ids
        ],
        "asset_pnl_ledger": [],
    }
    shared_paths: dict[str, Path] = {"execution_equity_curve": equity_path}
    for role, rows in ledger_rows.items():
        role_path = portfolio / f"{role}.parquet"
        pd.DataFrame(rows, columns=["Backtest_id", "Status"]).to_parquet(
            role_path, index=False
        )
        shared_paths[role] = role_path

    locator_path = portfolio / "shared_candidate_detail_locator.json"
    locator_path.write_text("{}", encoding="utf-8")
    candidate_refs = {}
    for index, candidate_id in enumerate(candidate_ids):
        candidate_refs[candidate_id] = {
            "candidate_index": index,
            "tables": {
                "execution_equity_curve": {
                    "path": str(equity_path),
                    "row_count": 2,
                },
                "asset_trade_ledger": {
                    "path": str(shared_paths["asset_trade_ledger"]),
                    "row_count": 0,
                },
                "asset_fill_ledger": {
                    "path": str(shared_paths["asset_fill_ledger"]),
                    "row_count": 0,
                },
                "asset_ledger_summary": {
                    "path": str(shared_paths["asset_ledger_summary"]),
                    "row_count": 1,
                },
                "asset_pnl_ledger": {
                    "path": str(shared_paths["asset_pnl_ledger"]),
                    "row_count": 0,
                },
            },
        }
    metadata = write_candidate_detail_index(
        {
            "storage_run_id": "shared_ledger_storage",
            "candidate_count": len(candidate_ids),
            "locator_path": str(locator_path),
            "candidate_refs": candidate_refs,
        },
        managed_root=managed_root,
    )
    reports = [
        {
            "schema_version": "result_validation_report.v1",
            "status": "valid",
            "result_schema_version": "rust_timeline_result_tables.v1",
            "result_hash": hashlib.sha256(candidate_id.encode()).hexdigest(),
            "table_row_counts": {
                "execution_equity_curve": 2,
                "asset_trade_ledger": 0,
                "asset_fill_ledger": 0,
                "asset_ledger_summary": 1,
                "asset_pnl_ledger": 0,
            },
            "checks": [],
            "errors": [],
            "warnings": [],
        }
        for candidate_id in candidate_ids
    ]
    bundle_path = runtime._ensure_canonical_result_bundle(  # noqa: SLF001
        run_id=run_id,
        backtest_results={
            "portfolio_matrix_summary": {
                "variant_count": len(candidate_ids),
                "rows": [
                    {"backtest_id": candidate_id, "strategy_id": candidate_id}
                    for candidate_id in candidate_ids
                ],
                "shared_artifact_metadata": metadata,
            }
        },
        reports=reports,
    )

    assert bundle_path is not None
    bundle = json.loads(bundle_path.read_text(encoding="utf-8"))
    assert set(bundle["bundle_paths"]) == {
        "execution_equity_curve",
        "asset_trade_ledger",
        "asset_fill_ledger",
        "asset_ledger_summary",
        "asset_pnl_ledger",
    }
    for role in ledger_rows:
        assert Path(bundle["bundle_paths"][role]).resolve() == shared_paths[role]


def test_result_package_publishes_every_table_referenced_by_v2_candidate_index(
    tmp_path: Path,
) -> None:
    runtime = AppRuntimeService(tmp_path)
    run_id = "v2-index-result-package"
    candidate_ids = [
        "calendar:parameter_matrix:monday",
        "calendar:parameter_matrix:tuesday",
    ]
    paths = runtime.registry.build_run_paths(run_id)
    _, locator_path, candidate_tables = _write_two_candidate_shared_tables(
        paths["snapshot_dir"], candidate_ids
    )
    metadata = write_candidate_detail_index(
        {
            "storage_run_id": "two_candidate_storage",
            "candidate_count": len(candidate_ids),
            "locator_path": str(locator_path),
            "candidate_refs": {
                candidate_id: {
                    "candidate_index": index,
                    "tables": {
                        table_name: {
                            "path": table_path,
                            "row_count": len(pd.read_parquet(table_path)),
                        }
                        for table_name, table_path in candidate_tables[
                            candidate_id
                        ].items()
                    },
                }
                for index, candidate_id in enumerate(candidate_ids)
            },
        },
        managed_root=(paths["snapshot_dir"] / "managed_artifacts").resolve(),
    )
    rows = [
        {
            "backtest_id": candidate_id,
            "strategy_id": candidate_id,
            "candidate_detail_artifact": {
                "schema_version": "candidate_artifact_descriptor.v1",
                "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                "artifact_type": "backtest_candidate_detail",
                "storage_mode": "shared_columnar",
                "run_id": run_id,
                "storage_run_id": metadata["storage_run_id"],
                "candidate_id": candidate_id,
                "index_schema": "candidate_detail_index.v1",
                "index_ref": {"candidate_id": candidate_id},
            },
        }
        for candidate_id in candidate_ids
    ]
    backtest_results = {
        "portfolio_matrix_summary": {
            "rows": rows,
            "shared_artifact_metadata": metadata,
        }
    }

    runtime._publish_result_package(  # noqa: SLF001
        run_id=run_id,
        workflow="parameter_matrix",
        artifacts=[],
        backtest_results=backtest_results,
        artifact_manifest={"artifacts": []},
    )

    package = runtime.registry.result_packages.load_committed(run_id)
    published_paths = {
        str((runtime.registry.app_paths["root"] / row["relative_path"]).resolve())
        for row in package["artifacts"]
    }
    expected_paths = {
        str(Path(table_path).resolve())
        for candidate in candidate_tables.values()
        for table_path in candidate.values()
    }
    assert expected_paths.issubset(published_paths)
    detail = CandidateDetailContractService(runtime.registry).load(
        run_id,
        candidate_ids[0],
        {
            "run_id": run_id,
            "rows": rows,
            "shared_artifact_metadata": metadata,
        },
    )
    assert detail["candidate_id"] == candidate_ids[0]
    assert detail["validation"]["shared_tables_verified"] is True


def test_two_candidate_postprocessing_chain_uses_canonical_session_labels(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: {})
    run_id = "two-candidate-postprocessing-smoke"
    candidate_ids = [
        "btc_sma:parameter_matrix:n_10_m_10",
        "btc_sma:parameter_matrix:n_20_m_20",
    ]
    runtime = AppRuntimeService(tmp_path)
    paths = runtime.registry.build_run_paths(run_id)
    source_path, locator_path, candidate_tables = _write_two_candidate_shared_tables(
        paths["snapshot_dir"], candidate_ids
    )
    example_path = (
        Path(__file__).resolve().parents[1]
        / "backtester/contracts/strategy/examples/"
        / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    )
    config = json.loads(example_path.read_text(encoding="utf-8"))
    config["metadata"] = {"strategy_id": "btc_sma"}
    config["platform"]["display_label"] = "BTC SMA smoke"
    config["universe"] = {"symbols": ["BTCUSDT"], "universe_policy": "single_asset"}
    config.get("combo_limits", {}).pop("execution_selection", None)
    config["parameter_domains"] = {
        "n": {"values": [10, 20]}, "m": {"values": [10, 20]}
    }
    runtime.registry.write_snapshot_file(run_id, "strategy_run.json", config)
    runtime.registry.write_snapshot_file(run_id, "execution_plan.json", {"param_axes": [{"name": "n"}, {"name": "m"}]})
    runtime.registry.write_registry_entry({
        "run_id": run_id, "module": "autorunner", "entrypoint": "smoke",
        "status": "completed", "symbol": "BTCUSDT", "display_label": "BTC SMA smoke",
    })

    reports = []
    rows = []
    for index, candidate_id in enumerate(candidate_ids):
        result_hash = hashlib.sha256(candidate_id.encode()).hexdigest()
        report = {
            "schema_version": "result_validation_report.v1", "status": "valid",
            "result_schema_version": "rust_accounting_result_tables.v1",
            "result_hash": result_hash, "table_row_counts": {"equity_curve": 3},
            "checks": [{"check_id": "schema_version", "status": "passed", "message": "ok"}],
            "errors": [], "warnings": [],
        }
        reports.append(report)
        rows.append({
            "backtest_id": candidate_id, "strategy_id": candidate_id,
            "label": candidate_id, "result_type": "portfolio", "result_materialization": "full",
            "semantic_combo": {"n": 10 + index * 10, "m": 10 + index * 10},
            "semantic_fields": ["n", "m"], "total_return": 0.01 + index * 0.01,
            "sharpe": 0.5 + index, "max_drawdown": -0.1,
            "rebalance_count": 1, "trade_count": 1, "avg_turnover": 0.1,
            "avg_gross_exposure": 1.0, "result_validation": report,
            "candidate_detail_artifact": {
                "schema_version": "candidate_artifact_descriptor.v1",
                "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                "artifact_type": "backtest_candidate_detail", "storage_mode": "shared_columnar",
                "run_id": run_id, "storage_run_id": "two_candidate_storage",
                "candidate_id": candidate_id, "request_id": f"request-{index}",
                "request_hash": hashlib.sha256(f"request-{index}".encode()).hexdigest(),
                "locator_schema": "candidate_detail_locator_manifest.v1",
                "locator_path": str(locator_path), "result_validation": report,
            },
        })
    shared_artifact_metadata = {
        "schema_version": "shared_matrix_artifact_metadata.v1",
        "storage_run_id": "two_candidate_storage",
        "locator_schema": "candidate_detail_locator_manifest.v1",
        "locator_path": str(locator_path),
        "table_paths": {
            table_name: [
                str(candidate_tables[candidate_id][table_name])
                for candidate_id in candidate_ids
            ]
            for table_name in candidate_tables[candidate_ids[0]]
        },
        "candidate_refs": {
            candidate_id: {
                "candidate_index": index,
                "tables": {
                    table_name: {"path": str(path)}
                    for table_name, path in candidate_tables[candidate_id].items()
                },
            }
            for index, candidate_id in enumerate(candidate_ids)
        },
        "candidate_count": len(candidate_ids),
        "canonical_metrics_path": str(source_path),
    }
    # The public detail API admits the current one-index contract. Preserve
    # the original table rows while publishing that exact fixture contract.
    for reference in shared_artifact_metadata['candidate_refs'].values():
        for table in reference['tables'].values():
            table['row_count'] = len(pd.read_parquet(table['path']))
    shared_artifact_metadata = write_candidate_detail_index(
        shared_artifact_metadata, managed_root=paths['snapshot_dir'] / 'managed_artifacts')
    shared_artifact_metadata['canonical_metrics_path'] = str(source_path)
    for index, row in enumerate(rows):
        descriptor = row['candidate_detail_artifact']
        descriptor.pop('locator_schema')
        descriptor.pop('locator_path')
        descriptor['index_schema'] = 'candidate_detail_index.v1'
        descriptor['candidate_index'] = index
        descriptor['index_ref'] = {'candidate_id': row['backtest_id'], 'candidate_index': index}
    backtest_results = {
        "exported_files": [str(source_path), shared_artifact_metadata['index_path']],
        "portfolio_matrix_summary": {
            "schema_version": "portfolio_matrix_summary.v1", "variant_count": 2,
            "row_count": 2, "coverage": "all_candidates", "rows": rows,
            "shared_artifact_metadata": shared_artifact_metadata,
        },
    }
    stage_status = runtime._new_stage_status(run_id, "autorunner")
    runtime._write_portfolio_matrix_summary(run_id, backtest_results)
    valid = runtime._run_result_validation_stage(run_id=run_id, stage_status=stage_status,
                                                 backtest_results=backtest_results, emit=lambda *_: None)
    assert valid["status"] == "valid"

    canonical_path = paths["snapshot_dir"] / "canonical_result_bundle.json"
    assert canonical_path.is_file()
    canonical_payload = json.loads(canonical_path.read_text(encoding="utf-8"))
    assert canonical_payload["schema_version"] == "canonical_result_bundle.v1"
    assert canonical_payload["validation"]["status"] == "valid"
    assert canonical_payload["candidate_count"] == 2
    assert str(canonical_path) in backtest_results["exported_files"]
    summary_path = (
        paths["snapshot_dir"]
        / "managed_artifacts"
        / "portfolio"
        / "portfolio_matrix_summary.json"
    )
    summary_payload = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary_path.stat().st_size < 200_000
    assert all(
        "bundle_parts" not in row
        and "bundle_paths" not in row
        and "table_paths" not in row
        for row in summary_payload["rows"]
    )
    # The real backtester export list includes the canonical table paths.  This
    # lets app export discover the sibling metricstracker directory and its
    # metadata sidecar.
    metrics = runtime._run_metrics_stage(
        stage_status, backtest_results, {"enable_metrics_analysis": True, "time_unit": 365, "risk_free_rate": 0.0},
        lambda *_: None,
        metrics_context={
            "bar_time_contract": {
                "schema_version": "bar_time_contract.v1",
                "contract_id": "lo2cin4bt.bar_time_contract.v1",
                "session_model": {
                    "calendar_id": "CRYPTO_24_7",
                    "timezone": "UTC",
                    "session_scope": "24x7",
                    "session_label_policy": "utc_date",
                    "non_session_bar_policy": "reject",
                },
                "timestamp_model": {"time_standard": "UTC"},
                "streams": [
                    {
                        "stream_id": "execution_daily",
                        "role": "execution",
                        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
                        "timestamp_semantics": {"availability_policy": "bar_close"},
                    }
                ],
            }
        },
    )
    assert metrics["success"] == 1 and metrics["failed"] == 0

    stat_config = SimpleNamespace(
        dataloader_config={}, backtester_config={}, metricstracker_config={},
        statanalyser_config={
            "enabled": True,
            "target": {"predictor_column": "SMA", "return_column": "Return"},
            "analysis_types": ["distribution"],
            "report": {"output_dir": str(paths["snapshot_dir"] / "managed_artifacts" / "statanalyser"), "formats": ["json"]},
        },
    )
    stat = runtime._run_statanalyser_stage(
        stage_status,
        pd.DataFrame({
            "Time": pd.date_range("2024-01-01", periods=3, freq="D"),
            "Session_label": ["2024-01-01", "2024-01-02", "2024-01-03"],
            "Close": [100.0, 101.0, 102.0],
            "SMA": [100.0, 100.5, 101.0],
            "Return": [0.0, 0.01, 0.01],
        }),
        stat_config,
        lambda *_: None,
    )
    assert stat and stat.get("success", 0) >= 1

    plot_payload = {
        "schema_version": "plot_bundle.v1", "contract_id": "lo2cin4bt.plot_bundle.v1",
        "run_id": run_id, "source_hashes": [report["result_hash"] for report in reports],
        "artifact_source_refs": [str(canonical_path)],
        "generated_at": "2026-08-22T00:00:00Z",
        "series": [{"series_id": candidate_id, "label": candidate_id,
                     "x": ["2024-01-01", "2024-01-02", "2024-01-03"],
                     "y": [100.0, 101.0, 102.0 + index]}
                    for index, candidate_id in enumerate(candidate_ids)]
                 + [{"series_id": "benchmark", "label": "BTCUSDT Buy & Hold",
                     "x": ["2024-01-01", "2024-01-02", "2024-01-03"], "y": [100.0, 101.0, 102.0]}],
    }
    chart_store = SharedChartSeriesStore(runtime.registry)
    plot_path = paths["chart_payload_dir"] / "asset_curve_compare.json"
    chart_store.write_json(plot_path, chart_store.compact_plot_bundle(run_id, plot_payload))
    artifacts = runtime._collect_autorunner_artifacts(backtest_results=backtest_results, metrics_summary=metrics, stat_summary=stat)
    assert canonical_path.resolve() in {path.resolve() for path in artifacts}
    matrix_path = paths["snapshot_dir"] / "managed_artifacts" / "portfolio" / "portfolio_matrix_summary.json"
    artifacts.append(matrix_path)
    artifact_manifest = runtime._build_artifact_manifest(run_id, artifacts)
    runtime.registry.write_artifact_manifest(run_id, artifact_manifest)
    runtime._publish_result_package(
        run_id=run_id,
        workflow="parameter_matrix",
        artifacts=artifacts,
        backtest_results=backtest_results,
        artifact_manifest=artifact_manifest,
    )

    api = AppAPIService(tmp_path)
    overview = api.metrics_overview(run_id)
    assert len(overview["rows"]) == 2
    api.payloads.ensure_parameter_matrix_payload(run_id, force=True)
    matrix = api.parameter_matrix(run_id)
    assert len(matrix["rows"]) == 2
    detail = api.parameter_matrix_candidate_detail(run_id, candidate_ids[0])
    assert detail["candidate_id"] == candidate_ids[0]
    assert detail["validation"]["shared_tables_verified"] is True
