from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import pytest

from app.api.candidate_detail_contract import CandidateDetailContractService
from app.runtime.candidate_detail_locator import (
    CandidateDetailLocatorError,
    load_candidate_detail_index,
)
from app.runtime.result_package import ResultPackageStore
from backtester.UnifiedBacktestRunner_backtester import (
    UnifiedBacktestRunnerBacktester,
)


REPO_ROOT = Path(__file__).resolve().parents[1]


def _summary_contract_locator(tmp_path):
    """Schema/I/O fixture only; actual financial parity is the native acceptance."""
    import hashlib
    from backtester.PerpetualResult_backtester import CHECKS, _validate_native_report
    from backtester.PerpetualConfig_backtester import bind_model

    candidate = "generic:parameter_matrix:fixed"
    config = json.loads(
        (
            REPO_ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json"
        ).read_text(encoding="utf-8")
    )
    model = bind_model(
        config["simulation"]["perpetual_execution_config"],
        candidate,
        candidate,
        "USDT",
        "BTCUSDT",
        "100000000000",
    )
    terminal = dict.fromkeys(
        (
            "wallet",
            "quantity",
            "entry_basis",
            "realized_pnl",
            "fees",
            "funding_net",
            "unrealized_pnl",
            "equity",
            "initial_margin",
            "maintenance_margin",
            "available_after_position_margin",
            "reserved_margin",
            "available_margin",
        ),
        "0",
    )
    terminal.update(
        wallet="100000000000",
        equity="100000000000",
        mark=None,
        liquidation_required=False,
    )
    account = dict(
        schema_version="perpetual_account_result_receipt.v1",
        result_type="perpetual_account_checkpoint",
        request_hash="a" * 64,
        source_binding_sha256="b" * 64,
        execution_context_sha256="c" * 64,
        journal_head=dict(count=0, digest="d" * 64, payload_bytes=0),
        financial_snapshot=terminal,
    )
    receipt = dict(
        schema_version="perpetual_execution_receipt.v1",
        result_type="perpetual_period_checkpoint",
        execution_contract_sha256="e" * 64,
        market_source_binding_sha256="b" * 64,
        execution_frames=0,
        account_inputs=0,
        terminal_decisions=0,
        delayed_open_decisions=0,
        held_same_target=0,
        actual_fills=0,
        account_receipt=account,
    )
    summary = dict(
        terminal=terminal,
        actual_fills=0,
        account_inputs=0,
        execution_frames=0,
        terminal_decisions=0,
        delayed_open_decisions=0,
        valuation_count=0,
        journal_count=0,
        performance=None,
        final_equity=1000.0,
        closed_trade_statistics_available=True,
        trade_summary=dict(
            available=True,
            completed_count=0,
            open_count=0,
            winning_count=0,
            completed_net_realized_atoms="0",
        ),
    )
    result = dict(
        schema_version="perpetual_backtest_result.v1",
        status="complete",
        run_id="summary_contract",
        candidate_id=candidate,
        request_id=candidate,
        request_hash="a" * 64,
        source_bundle_id="contract-fixture",
        source_content_hash="b" * 64,
        execution_spec=model,
        receipt=receipt,
        summary=summary,
        artifacts={},
        locator_path=str(tmp_path / "candidate_detail_locator.json"),
        result_materialization="summary_only",
        detail_available=False,
        table_row_counts=dict.fromkeys(
            (
                "execution_equity_curve",
                "perpetual_account_history",
                "perpetual_fills",
                "perpetual_valuation_series",
                "perpetual_orders",
                "perpetual_trade_cycles",
            ),
            0,
        ),
        validator="sealed_perpetual_source_journal_and_tables.v1",
    )
    report = dict(
        schema_version="result_validation_report.v1",
        status="valid",
        result_schema_version="perpetual_backtest_result.v1",
        result_hash="f" * 64,
        errors=[],
        table_row_counts=result["table_row_counts"],
        checks=[dict(check_id=check, status="passed") for check in sorted(CHECKS)],
    )
    _validate_native_report(result, report)
    path = tmp_path / "perpetual_backtest_result.v1.json"
    path.write_text(json.dumps(result))
    (tmp_path / "normal_execution_result.json").write_text(
        json.dumps(dict(perpetual_backtest_result=result, result_validation=report))
    )
    ref = dict(
        candidate_id=candidate,
        candidate_index=0,
        tables={},
        result_materialization="summary_only",
        detail_available=False,
        summary_path=str(path),
        summary_sha256="sha256:" + hashlib.sha256(path.read_bytes()).hexdigest(),
        request_hash=result["request_hash"],
        source_content_hash=result["source_content_hash"],
        execution_spec=model,
    )
    locator = tmp_path / "candidate_detail_locator.json"
    locator.write_text(
        json.dumps(
            dict(
                schema_version="candidate_detail_locator_manifest.v1",
                run_id="summary_contract",
                candidate_count=1,
                table_paths={},
                candidates=[ref],
            )
        )
    )
    return candidate, ref, locator


def test_verified_summary_uses_same_index_without_full_curve(tmp_path):
    from runtime_contracts.candidate_detail_locator import (
        load_validated_shared_locator,
        write_candidate_detail_index,
    )

    candidate, ref, locator = _summary_contract_locator(tmp_path)
    context = load_validated_shared_locator(
        locator,
        managed_root=tmp_path,
        expected_run_id="summary_contract",
        expected_candidate_count=1,
    )
    metadata = write_candidate_detail_index(context, managed_root=tmp_path)
    assert metadata["candidate_count"] == 1
    index = load_candidate_detail_index(
        metadata, managed_root=tmp_path, candidate_id=candidate
    )
    assert index["detail_available"] is False
    assert index["tables"] == {}
    assert index["summary_refs"][candidate]["request_hash"] == ref["request_hash"]
    assert index["summary_refs"][candidate]["execution_spec"] == ref["execution_spec"]


@pytest.mark.parametrize("mutation", ["mode", "digest", "request", "model", "checks"])
def test_summary_index_rejects_unverified_identity(tmp_path, mutation):
    from runtime_contracts.candidate_detail_locator import load_validated_shared_locator

    candidate, ref, locator = _summary_contract_locator(tmp_path)
    payload = json.loads(locator.read_text())
    if mutation == "mode":
        payload["candidates"][0]["result_materialization"] = "full"
    elif mutation == "digest":
        payload["candidates"][0]["summary_sha256"] = "sha256:" + "0" * 64
    elif mutation == "request":
        payload["candidates"][0]["request_hash"] = "0" * 64
    elif mutation == "model":
        payload["candidates"][0]["execution_spec"]["account"]["initial_wallet"] = 1
    else:
        envelope_path = tmp_path / "normal_execution_result.json"
        envelope = json.loads(envelope_path.read_text())
        envelope["result_validation"]["checks"].pop()
        envelope_path.write_text(json.dumps(envelope))
    locator.write_text(json.dumps(payload))
    with pytest.raises(CandidateDetailLocatorError):
        load_validated_shared_locator(
            locator,
            managed_root=tmp_path,
            expected_run_id="summary_contract",
            expected_candidate_count=1,
        )


def test_full_candidate_cannot_use_summary_empty_table_exception(tmp_path):
    from runtime_contracts.candidate_detail_locator import write_candidate_detail_index

    locator = tmp_path / "candidate_detail_locator.json"
    locator.write_text("{}")
    with pytest.raises(CandidateDetailLocatorError, match="canonical table"):
        write_candidate_detail_index(
            dict(
                locator_path=str(locator),
                storage_run_id="full_contract",
                candidate_count=1,
                candidate_refs={
                    "generic:parameter_matrix:fixed": {
                        "candidate_index": 0,
                        "tables": {},
                    }
                },
            ),
            managed_root=tmp_path,
        )


PROFILE_ROOT = REPO_ROOT.parent / ".cache" / "400-matrix-performance"
PROFILE_CONFIG = (
    REPO_ROOT
    / "workspace/runs/strategy-run-btcusdt-binance-daily-price-n-m-sma-matrix.json"
)
PROFILE_BUNDLE = REPO_ROOT / (
    "outputs/app/run_snapshots/20260821_90ce0b272ad4/market_data_bundle/"
    "mdbv3-sha256-246621a4ddedf34d7db85df296ea7c99e8aafe6e17d5eb1f91c57b9233832a3e/manifest.json"
)
from runtime_transport.rust_core_bridge import _rust_target_root

PROFILE_ENGINE = (
    _rust_target_root()
    / "release"
    / ("engine_service_cli.exe" if sys.platform == "win32" else "engine_service_cli")
)


class _Registry:
    def __init__(self, snapshot_dir: Path):
        self.snapshot_dir = snapshot_dir
        self.result_packages = ResultPackageStore(snapshot_dir)

    def resolve_run_paths(self, run_id: str):
        return {"snapshot_dir": self.snapshot_dir}


@pytest.mark.parametrize(
    "profile_id",
    ["selection_timing_portfolio", "allocation_portfolio"],
)
def test_shared_locator_profiles_use_managed_target_and_fail_closed_outside(
    tmp_path: Path, profile_id: str
) -> None:
    """Every shared locator profile must stay inside its run-managed root."""
    managed = tmp_path / "managed_artifacts"
    managed.mkdir()
    run_id = f"locator-{profile_id}"
    candidate_id = f"{profile_id}:single_backtest:fixed"
    table_path = managed / f"{profile_id}_equity.parquet"
    pd.DataFrame(
        [{"Backtest_id": candidate_id, "Time": "2026-01-01", "Equity_value": 100.0}]
    ).to_parquet(table_path, index=False)
    manifest_path = managed / f"{profile_id}_candidate_detail_locator.json"
    manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "contract_id": "lo2cin4bt.candidate_detail_locator_manifest.v1",
                "reader": "shared_backtest_detail_reader.v1",
                "source": "managed_rust_result_tables",
                "status": "source_tables_ready",
                "run_id": run_id,
                "result_table_kernel": "rust_arrow_parquet_bundle.v1",
                "candidate_count": 1,
                "table_paths": {"equity_curve": [str(table_path)]},
                "candidates": [
                    {
                        "candidate_index": 0,
                        "candidate_id": candidate_id,
                        "tables": {"equity_curve": {"path": str(table_path)}},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    manifest_payload = manifest_path.read_text(encoding="utf-8")

    runner = UnifiedBacktestRunnerBacktester()
    bundle = {"locator_path": str(manifest_path), "run_id": run_id}
    metadata = runner._capture_shared_artifact_metadata(  # pylint: disable=protected-access
        artifact_bundle=bundle,
        managed_root=managed,
        expected_candidate_ids={candidate_id},
    )
    assert Path(metadata["index_path"]).parent == managed.resolve()
    assert load_candidate_detail_index(metadata, managed_root=managed)["tables"]

    outside_manifest = tmp_path / "repo-root" / manifest_path.name
    outside_manifest.parent.mkdir()
    outside_manifest.write_text(manifest_payload, encoding="utf-8")
    with pytest.raises(CandidateDetailLocatorError) as error:
        runner._capture_shared_artifact_metadata(  # pylint: disable=protected-access
            artifact_bundle={"locator_path": str(outside_manifest), "run_id": run_id},
            managed_root=managed,
            expected_candidate_ids={candidate_id},
        )
    assert error.value.code == "artifact_unavailable"
    assert error.value.to_payload()["stage"] == "backtester"
    assert error.value.to_payload()["details"]["substage"] == "artifact_handoff"


def test_missing_locator_does_not_resolve_to_current_repo_root(tmp_path: Path) -> None:
    """A missing producer field must fail as missing, never as Path('.')."""
    runner = UnifiedBacktestRunnerBacktester()
    with pytest.raises(
        CandidateDetailLocatorError, match="missing its shared artifact locator"
    ):
        runner._capture_shared_artifact_metadata(  # pylint: disable=protected-access
            artifact_bundle={"run_id": "missing-locator"},
            managed_root=tmp_path / "managed_artifacts",
            expected_candidate_ids={"selection_timing_portfolio:single_backtest:fixed"},
        )


def test_shared_locator_rejects_missing_equity_before_index_publication(
    tmp_path: Path,
) -> None:
    managed = tmp_path / "managed_artifacts"
    managed.mkdir()
    holdings = managed / "holdings.parquet"
    pd.DataFrame([{"Backtest_id": "candidate", "Weight": 1.0}]).to_parquet(
        holdings, index=False
    )
    locator = managed / "missing_equity_candidate_detail_locator.json"
    locator.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "run_id": "missing-equity",
                "candidate_count": 1,
                "table_paths": {"holdings": [str(holdings)]},
                "candidates": [
                    {
                        "candidate_index": 0,
                        "candidate_id": "candidate",
                        "tables": {"holdings": {"path": str(holdings)}},
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    runner = UnifiedBacktestRunnerBacktester()
    with pytest.raises(CandidateDetailLocatorError) as error:
        runner._capture_shared_artifact_metadata(  # noqa: SLF001
            artifact_bundle={
                "locator_path": str(locator),
                "run_id": "missing-equity",
            },
            managed_root=managed,
            expected_candidate_ids={"candidate"},
        )

    assert error.value.code == "artifact_required_table_missing"
    assert locator.exists()
    assert not list(managed.glob("*_candidate_detail_index.parquet"))


@pytest.mark.parametrize("candidate_count", [2, 20])
def test_shared_locator_reopens_first_and_last_candidate_without_eager_json(
    tmp_path: Path, candidate_count: int
) -> None:
    run_id = f"shared-locator-{candidate_count}"
    candidate_ids = [
        f"btc_strategy:parameter_matrix:candidate_{index:02d}"
        for index in range(candidate_count)
    ]
    managed = tmp_path / "managed_artifacts"
    managed.mkdir(parents=True)
    table_paths = {}
    for table_name, rows in {
        "equity_curve": [
            {
                "Backtest_id": candidate_id,
                "Time": "2026-01-01",
                "Session_label": "2026-01-01",
                "Equity_value": 100.0 + index,
                "Portfolio_return": 0.0,
            }
            for index, candidate_id in enumerate(candidate_ids)
        ],
        "execution_equity_curve": [],
        "holdings": [],
        "rebalance_audit": [],
        "rebalance_trades": [],
        "risk_gate_events": [],
        "settlements": [],
        "bar_time_audit": [
            {
                "Backtest_id": candidate_id,
                "Section": "mappings",
                "Row_index": 0,
                "Payload": json.dumps({"candidate_id": candidate_id}),
            }
            for candidate_id in candidate_ids
        ],
    }.items():
        path = managed / f"{table_name}.parquet"
        frame = pd.DataFrame(rows)
        if "Backtest_id" not in frame.columns:
            frame = pd.DataFrame({"Backtest_id": []})
        if table_name in {"equity_curve", "bar_time_audit"} and len(frame) > 1:
            part_a = managed / f"{table_name}.part-a.parquet"
            part_b = managed / f"{table_name}.part-b.parquet"
            frame.iloc[:1].to_parquet(part_a, index=False)
            frame.iloc[1:].to_parquet(part_b, index=False)
            table_paths[table_name] = [str(part_a), str(part_b)]
        else:
            frame.to_parquet(path, index=False)
            table_paths[table_name] = str(path)

    manifest_path = managed / "candidate_detail_locator.json"
    manifest_path.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "contract_id": "lo2cin4bt.candidate_detail_locator_manifest.v1",
                "reader": "shared_backtest_detail_reader.v1",
                "source": "managed_rust_result_tables",
                "status": "source_tables_ready",
                "run_id": run_id,
                "result_table_kernel": "rust_arrow_parquet_bundle.v1",
                "candidate_count": candidate_count,
                "table_paths": table_paths,
                "candidates": [
                    {"candidate_id": candidate_id, "tables": {}}
                    for candidate_id in candidate_ids
                ],
            }
        ),
        encoding="utf-8",
    )
    descriptors = [
        {
            "schema_version": "candidate_artifact_descriptor.v1",
            "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
            "artifact_type": "backtest_candidate_detail",
            "storage_mode": "shared_columnar",
            "locator_schema": "candidate_detail_locator_manifest.v1",
            "run_id": run_id,
            "candidate_id": candidate_id,
            "request_id": f"request-{index}",
            "request_hash": f"hash-{index}",
            "locator_path": str(manifest_path),
        }
        for index, candidate_id in enumerate(candidate_ids)
    ]
    matrix = {
        "run_id": run_id,
        "result": {"run_id": run_id},
        "rows": [
            {
                "backtest_id": candidate_id,
                "semantic_combo": {"n": str(index + 1)},
                "total_return": 0.1,
                "sharpe": 1.0,
                "result_validation": {
                    "schema_version": "result_validation_report.v1",
                    "status": "valid",
                    "result_schema_version": "rust_shared_result_tables.v1",
                    "result_hash": "shared-table-result",
                    "checks": [],
                    "errors": [],
                    "warnings": [],
                    "table_row_counts": {},
                },
                "candidate_detail_artifact": descriptor,
            }
            for candidate_id, descriptor, index in zip(
                candidate_ids, descriptors, range(candidate_count)
            )
        ],
    }
    _Registry(tmp_path).result_packages.publish(
        run_id=run_id,
        workflow="matrix",
        candidates=[{"candidate_id": candidate_id} for candidate_id in candidate_ids],
        artifacts=[
            {
                "path": artifact_path,
                "artifact_type": (
                    "candidate_detail_locator"
                    if artifact_path == manifest_path
                    else "shared_result_table"
                ),
                "schema_version": (
                    "candidate_detail_locator_manifest.v1"
                    if artifact_path == manifest_path
                    else "rust_shared_result_table.v1"
                ),
                "row_count": (
                    1
                    if artifact_path == manifest_path
                    else len(pd.read_parquet(artifact_path))
                ),
            }
            for artifact_path in [
                manifest_path,
                *[
                    Path(value)
                    for values in table_paths.values()
                    for value in (values if isinstance(values, list) else [values])
                ],
            ]
        ],
    )

    service = CandidateDetailContractService(_Registry(tmp_path))
    for candidate_id in (candidate_ids[0], candidate_ids[-1]):
        detail = service.load(run_id, candidate_id, matrix)
        assert detail["source"] == "shared_columnar_result_tables"
        assert (
            detail["timeline"]["result_tables"]["equity_curve"][0]["Backtest_id"]
            == candidate_id
        )
        assert detail["bar_time_audit"]["mappings"][0]["candidate_id"] == candidate_id
        assert not list((managed / "candidate_artifacts_cache").glob("*.json"))

    summary = json.dumps(matrix, ensure_ascii=False)
    assert len(summary.encode("utf-8")) < 100_000
    assert not list(managed.glob("candidate_artifacts/*.json"))

    cache_path, cache_descriptor = service.resolve_download(
        run_id, candidate_ids[0], matrix
    )
    assert cache_path.is_file()
    assert cache_descriptor["storage_mode"] == "on_demand_cache"


def _canonical_json(value: object) -> object:
    if isinstance(value, str) and value[:1] in {"[", "{"}:
        try:
            parsed = json.loads(value)
        except json.JSONDecodeError:
            parsed = value
        if parsed is not value:
            return _canonical_json(parsed)
    if isinstance(value, dict):
        return {str(key): _canonical_json(item) for key, item in sorted(value.items())}
    if isinstance(value, list):
        return [_canonical_json(item) for item in value]
    if hasattr(value, "item"):
        try:
            return _canonical_json(value.item())
        except (ValueError, TypeError):
            pass
    if isinstance(value, float) and pd.isna(value):
        return None
    return value


def _benchmark_fields(value: object, path: str = "") -> dict[str, object]:
    found: dict[str, object] = {}
    if isinstance(value, dict):
        for key, item in value.items():
            child_path = f"{path}.{key}" if path else str(key)
            if "benchmark" in str(key).lower():
                found[child_path] = _canonical_json(item)
            found.update(_benchmark_fields(item, child_path))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            found.update(_benchmark_fields(item, f"{path}[{index}]"))
    return found


def _persisted_rows(rows: object, candidate_id: str) -> object:
    if not isinstance(rows, list):
        return rows
    return [
        {
            "Backtest_id": candidate_id,
            **row,
        }
        if isinstance(row, dict) and "Backtest_id" not in row
        else row
        for row in rows
    ]


@pytest.mark.parametrize("candidate_count", [2, 20])
def test_shared_locator_matches_legacy_full_output_row_by_row(
    tmp_path: Path, candidate_count: int
) -> None:
    """The shared tables must reproduce every persisted candidate field and row."""
    from tests.support.bounded_historical_candidate_fixture import (
        produce_bounded_historical_candidates,
    )

    fixture = produce_bounded_historical_candidates(
        tmp_path, candidate_count=candidate_count
    )
    full_response = fixture.full_response
    shared_response = fixture.shared_response
    run_id = fixture.run_id

    full_result = full_response["result"]
    shared_result = shared_response["result"]
    full_candidates = full_result["results"]
    shared_candidates = shared_result["results"]
    descriptors = shared_result.get("candidate_artifact_index")
    if descriptors is None:
        descriptors = shared_response["result"]["result"]["candidate_artifact_index"]
    assert [item["candidate_id"] for item in full_candidates] == [
        item["candidate_id"] for item in shared_candidates
    ]
    assert [item["candidate_id"] for item in shared_candidates] == [
        item["candidate_id"] for item in descriptors
    ]
    full_audits = full_response.get("bar_time_audits")
    assert isinstance(full_audits, list)

    matrix = {
        "run_id": run_id,
        "result": {"run_id": run_id},
        "rows": [
            {
                **candidate,
                "backtest_id": candidate["candidate_id"],
                "semantic_combo": candidate.get("resolved_params", {}),
                "candidate_detail_artifact": descriptor,
            }
            for candidate, descriptor in zip(shared_candidates, descriptors)
        ],
    }
    _Registry(tmp_path).result_packages.publish(
        run_id=run_id,
        workflow="matrix",
        candidates=[
            {"candidate_id": item["candidate_id"]} for item in shared_candidates
        ],
        artifacts=fixture.artifacts,
    )
    service = CandidateDetailContractService(_Registry(tmp_path))
    for full_candidate, shared_candidate in zip(full_candidates, shared_candidates):
        candidate_id = full_candidate["candidate_id"]
        detail = service.load(run_id, candidate_id, matrix)
        for key in (
            "candidate_id",
            "resolved_params",
            "final_equity",
            "total_return",
            "cagr",
            "sharpe",
            "max_drawdown",
            "intraday_max_drawdown",
            "average_turnover",
            "average_gross_exposure",
            "exposure_ratio",
            "days",
            "active_rebalances",
            "nonzero_return_days",
            "result_validation",
        ):
            assert _canonical_json(detail["result"][key]) == _canonical_json(
                full_candidate[key]
            ), f"{candidate_id}: result field mismatch: {key}"

        full_tables = full_candidate["timeline"]["result_tables"]
        shared_tables = detail["timeline"]["result_tables"]
        for table_name in (
            "equity_curve",
            "execution_equity_curve",
            "holdings",
            "rebalance_audit",
            "rebalance_trades",
            "risk_gate_events",
            "settlements",
        ):
            assert _canonical_json(
                shared_tables.get(table_name, [])
            ) == _canonical_json(
                _persisted_rows(full_tables.get(table_name, []), candidate_id)
            ), f"{candidate_id}: table row mismatch: {table_name}"

            full_audit = next(
                item["audit"]
                for item in full_audits
                if item["candidate_id"] == candidate_id
            )
            full_audit = {"candidate_id": candidate_id, **full_audit}
        assert _canonical_json(detail["bar_time_audit"]) == _canonical_json(
            full_audit
        ), f"{candidate_id}: bar-time audit mismatch"
        assert _benchmark_fields(full_candidate) == _benchmark_fields(detail), (
            f"{candidate_id}: benchmark field mismatch"
        )


def test_perpetual_projection_declaration_keeps_old_full_and_rejects_new_missing_roles(
    tmp_path,
):
    """Schema boundary only; saved financial Full bytes are verified separately."""
    import copy
    import jsonschema
    from backtester.PerpetualResult_backtester import _validate_native_report

    _summary_contract_locator(tmp_path)
    envelope = json.loads((tmp_path / "normal_execution_result.json").read_text())
    old = copy.deepcopy(envelope["perpetual_backtest_result"])
    for field in ("result_materialization", "detail_available", "table_row_counts"):
        old.pop(field, None)
    old["summary"].pop("trade_summary")
    old["summary"]["closed_trade_statistics_available"] = False
    old["journal_path"] = str(tmp_path / "period.sqlite")
    old["journal_sha256"] = "sha256:" + "a" * 64
    roles = (
        "execution_equity_curve",
        "perpetual_account_history",
        "perpetual_fills",
        "perpetual_valuation_series",
    )
    old["artifacts"] = {
        role: dict(
            path=str(tmp_path / (role + ".parquet")),
            row_count=0,
            sha256="sha256:" + "b" * 64,
        )
        for role in roles
    }
    report = copy.deepcopy(envelope["result_validation"])
    report["table_row_counts"] = dict.fromkeys(roles, 0)
    _validate_native_report(old, report)
    new = copy.deepcopy(old)
    new["result_materialization"] = "full"
    new["detail_available"] = True
    new["summary"]["closed_trade_statistics_available"] = True
    new["summary"]["trade_summary"] = dict(
        available=True, completed_count=0, open_count=0
    )
    with pytest.raises(
        (ValueError, jsonschema.ValidationError),
        match="perpetual_orders|projection roles",
    ):
        _validate_native_report(new, report)
