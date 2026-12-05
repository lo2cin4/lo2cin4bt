from __future__ import annotations

import hashlib
from dataclasses import replace
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from backtester.EngineRequest_backtester import build_engine_request
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from dataloader.atomic_ingress_handoff import (
    _validate_v3_atomic_ingress_payload,
    materialize_v3_atomic_ingress_seal_request,
)
from dataloader.cash_execution_evidence import (
    CashInstrumentTerms,
    materialize_cash_execution_evidence_v3,
)
from dataloader.market_data_bundle import (
    MarketDataBundleV3,
    _v3_table_fields,
    build_v3_atomic_draft_manifest,
)
from runtime_transport import rust_core_bridge
from runtime_contracts.windows_path_io import io_path
from tests.support.v230_calendar_chain_fixture import (
    build_atomic_request,
    CalendarChainCase,
    _synthetic_rows,
    _vix_config,
    resolve_calendar_window,
    session_window_records,
    stage_synthetic_ingress,
)
from tests.test_cash_v3_ordinary_request_atoms import _cash_v3_config


REPO_ROOT = Path(__file__).resolve().parents[1]


def _cash_request_and_case(
    *,
    start_mode: str,
    history_start: str,
    scoring_start: str,
    scoring_end_exclusive: str,
    first_close: int,
    future_close_override: int | None = None,
) -> tuple[dict[str, Any], Any]:
    resolution = resolve_calendar_window(
        "XNYS", f"{history_start}T00:00:00Z", f"{scoring_end_exclusive}T00:00:00Z",
    )
    reference_config = _vix_config(
        history_start, scoring_end_exclusive, calendar_timezone=resolution.timezone,
    )
    external_features = reference_config["data"]["external_features"]
    source_rows, reference_rows = _synthetic_rows(resolution, reference_features=external_features)
    labels = [str(row["session_label"]) for row in source_rows]
    closes = list(range(first_close, first_close + len(labels)))
    if future_close_override is not None:
        closes[-1] = future_close_override
    execution_rows = []
    for row, close in zip(source_rows, closes, strict=True):
        execution_rows.append(
            {
                **row,
                "open": float(close),
                "high": float(close) + 0.1,
                "low": float(close) - 0.1,
                "close": float(close),
                "volume": 100_000.0,
            }
        )

    config = _cash_v3_config()
    config["data"]["provider"] = "yfinance"
    config["data"]["start_date"] = history_start
    config["data"]["end_date"] = (
        pd.Timestamp(scoring_end_exclusive).date() - pd.Timedelta(days=1)
    ).isoformat()
    config["data"]["evaluation_policy"] = {
        "contract_version": "evaluation-policy.v1",
        "start_mode": start_mode,
    }
    config["data"]["external_features"] = external_features
    config["universe"]["symbols"] = ["SNDK"]
    config["computed_fields"] = [
        {"name": "sma3", "op": "indicator.sma", "source": "close", "period": 3}
    ]
    config["signals"] = {
        "entry": {"field": "close", "op": "gt", "right_field": "sma3"},
        "exit": {"field": "close", "op": "lt", "right": 0},
        "target_weight": 1,
    }
    config["metadata"]["strategy_id"] = f"cash_v3_{start_mode}_window_test"
    capability = config["simulation"]["cash_quantity_capability"]
    capability["settlement_currency_source"].update(
        {"provider": "yfinance", "instrument": "SNDK", "source_identity": "fixture:SNDK:USD"}
    )
    capability["raw_price_source"].update(
        {"provider": "yfinance", "source_identity": "fixture:SNDK:bars"}
    )
    config["simulation"]["instrument_terms"][0].update(
        {"symbol": "SNDK", "instrument_id": "SNDK"}
    )
    config["simulation"]["instrument_terms"][0]["corporate_action_status"] = "none"

    request = build_engine_request(
        config,
        window={
            "history_start": history_start,
            "start": scoring_start,
            "end": labels[-1],
        },
    )
    request_case = CalendarChainCase(
        start_label=history_start,
        end_exclusive=scoring_end_exclusive,
        config=config,
        request=request,
        resolution=resolution,
        feature_spec=request["data_requirements"]["external_features"][0],
        execution_rows=tuple(execution_rows),
        reference_rows=reference_rows,
    )
    return request, request_case


def _sealed_cash_bundle(
    *,
    request: dict[str, Any],
    case: Any,
    tmp_path: Path,
) -> MarketDataBundleV3:
    ingress_root = stage_synthetic_ingress(case, tmp_path / "raw-ingress")
    raw_execution = pd.DataFrame(case.execution_rows)
    opens_by_label = {
        str(item["session_label"]): item["open_timestamp"]
        for item in session_window_records(case.resolution)
    }
    raw_execution["bar_open_timestamp"] = raw_execution["session_label"].map(
        opens_by_label
    )
    terms = CashInstrumentTerms(
        symbol="SNDK",
        instrument_id="SNDK",
        settlement_currency="USD",
        price_scale=2,
        price_increment=1,
        quantity_scale=0,
        quantity_increment=1,
        money_scale=2,
        money_increment=1,
        price_basis="raw_tradable",
        corporate_action_status="none",
        raw_price_source_identity="fixture:SNDK:bars",
        capacity_source_identity="fixture:SNDK:volume",
        currency_source_identity="fixture:SNDK:USD",
    )
    cash_rows = materialize_cash_execution_evidence_v3(raw_execution, terms)
    cash_path = ingress_root / "cash_execution_evidence.parquet"
    arrow_types = {
        "utf8": pa.string(),
        "int64": pa.int64(),
        "timestamp_ns_utc": pa.timestamp("ns", tz="UTC"),
    }
    evidence_schema = pa.schema(
        [
            pa.field(
                field["name"],
                arrow_types[field["arrow_type"]],
                nullable=field["nullable"],
            )
            for field in _v3_table_fields("cash_execution_evidence_v3")
        ]
    )
    pq.write_table(
        pa.Table.from_pandas(
            cash_rows, schema=evidence_schema, preserve_index=False, safe=True
        ),
        cash_path,
    )
    cash_hash = hashlib.sha256(cash_path.read_bytes()).hexdigest()

    ingress_case = replace(case, request=request)
    atomic_request = build_atomic_request(ingress_case, ingress_root)
    atomic_request["execution_artifact"]["capability"][
        "ownership_token"
    ] = "loader-cap-sma-execution"
    atomic_request["execution_artifact"]["source_identity"].update(
        {"source_kind": "local_file", "connector_id": "test_cash_v3_evaluation_policy_v1"}
    )
    for reference_index, reference in enumerate(atomic_request["reference_artifacts"]):
        reference["capability"]["ownership_token"] = (
            f"loader-cap-sma-reference-{reference_index}"
        )
        reference["source_identity"].update(
            {
                "source_kind": "local_file",
                "connector_id": "test_cash_v3_evaluation_policy_v1",
            }
        )
        reference["metadata_accounting"]["reserved_rows"] = len(case.reference_rows)
    atomic_request["execution_artifact"]["metadata_accounting"][
        "reserved_rows"
    ] = len(case.execution_rows)
    atomic_request["aggregate_metadata"]["reserved_rows"] = len(
        case.execution_rows
    ) + len(case.reference_rows)
    cash_bytes = cash_path.stat().st_size
    cash_descriptor = {
        "evidence_schema_version": "cash_execution_evidence.v3",
        "artifact_root": str(ingress_root.resolve()),
        "artifact_relative_path": cash_path.name,
        "content_hash": cash_hash,
        "capability": {
            "schema_version": "loader_artifact_capability.v1",
            "ownership_token": "loader-cap-sma-cash-evidence",
            "allocator_root": str(ingress_root.resolve()),
            "artifact_relative_path": cash_path.name,
            "expected_hash": cash_hash,
            "stream_role": "execution",
            "canonical_source_id": "cash_execution_evidence",
            "cleanup_authority": "exact_allocator_issued_root_only",
        },
        "metadata_accounting": {
            "reserved_rows": len(cash_rows),
            "reserved_encoded_bytes": max(cash_bytes, 1),
            "reservation_phase": "before_python_materialization",
        },
        "connector_id": "test_cash_v3_evaluation_policy_v1",
        "source_identity": {"kind": "cash_execution_evidence", "id": "sma-fixture"},
        "session_windows": atomic_request["execution_artifact"]["session_windows"],
        "calendar_rules_version": case.resolution.calendar_rules_version,
    }
    atomic_request["cash_evidence_artifact"] = cash_descriptor
    atomic_request["aggregate_metadata"]["reserved_encoded_bytes"] += cash_bytes
    atomic_request = materialize_v3_atomic_ingress_seal_request(atomic_request)
    _validate_v3_atomic_ingress_payload(atomic_request)
    spec = __import__(
        "dataloader.market_data_loader", fromlist=["market_data_spec_from_requirements"]
    ).market_data_spec_from_requirements(
        request["data_requirements"], request["strategy"]["stream_binding"]
    )
    draft = build_v3_atomic_draft_manifest(spec, atomic_request)
    sealed = rust_core_bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
        atomic_request,
        draft_manifest=draft,
        output_root=tmp_path / "sealed-bundles",
        timeout=120,
    )
    return MarketDataBundleV3.open(Path(str(sealed["bundle_root"])) / "manifest.json")


def _run_cash(
    *,
    request: dict[str, Any],
    case: Any,
    tmp_path: Path,
) -> tuple[Any, pd.DataFrame, pd.DataFrame]:
    bundle = _sealed_cash_bundle(request=request, case=case, tmp_path=tmp_path)
    result = UnifiedBacktestRunnerBacktester().run(
        market_data_bundle=bundle,
        engine_request=request,
        export_config={
            "output_dir": str(tmp_path / "rust-artifacts"),
            "rust_direct_artifacts": True,
        },
    )
    ledger = result["cash_ledger_result"]
    financial_events = pd.read_parquet(
        io_path(ledger.artifacts["financial_events"]["path"])
    )
    fill_lineage = pd.read_parquet(
        io_path(ledger.artifacts["fill_lineage"]["path"])
    )
    session_by_row_id = {
        str(row["source_row_id"]): str(row["session_label"])
        for row in case.execution_rows
    }
    session_by_fill_id = {
        str(row["fill_id"]): session_by_row_id[str(row["destination_row_id"])]
        for row in fill_lineage.to_dict(orient="records")
    }
    financial_events["session_label"] = financial_events["fill_id"].map(
        session_by_fill_id
    )
    valuation = result["cash_valuation_result"]
    valuation_rows = pd.read_parquet(
        io_path(valuation.artifacts["valuation_series"]["path"])
    )
    valuation_rows["session_label"] = valuation_rows["source_row_id"].map(
        session_by_row_id
    )
    return result, financial_events, valuation_rows


def test_cash_v3_cold_start_sma3_scores_waiting_nav_and_fills_next_session_open(
    tmp_path: Path,
) -> None:
    if not rust_core_bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request, case = _cash_request_and_case(
        start_mode="cold_start",
        history_start="2024-01-02",
        scoring_start="2024-01-02",
        scoring_end_exclusive="2024-01-09",
        first_close=1,
    )

    result, events, nav = _run_cash(request=request, case=case, tmp_path=tmp_path)

    assert result["cash_ledger_result"].status == "filled"
    assert request["workflow"]["window"] == {
        "history_start": "2024-01-02",
        "start": "2024-01-02",
        "end": "2024-01-08",
    }
    fills = events.loc[events["event_kind"] == "fill"]
    assert len(fills) == 1
    assert fills.iloc[0]["session_label"] == "2024-01-05"
    assert nav["session_label"].tolist() == [
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
        "2024-01-05",
        "2024-01-08",
    ]
    assert len(nav) == 5
    waiting = nav.iloc[:3]
    assert waiting["position_quantity_atoms"].astype(str).tolist() == ["0", "0", "0"]
    assert waiting["nav_atoms"].astype(str).tolist() == ["1000000"] * 3


def test_cash_v3_prehistory_keeps_score_window_and_rejects_insufficient_seed(
    tmp_path: Path,
) -> None:
    if not rust_core_bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    request, case = _cash_request_and_case(
        start_mode="prehistory",
        history_start="2024-01-02",
        scoring_start="2024-01-05",
        scoring_end_exclusive="2024-01-12",
        first_close=1,
    )

    result, events, nav = _run_cash(request=request, case=case, tmp_path=tmp_path / "ready")

    assert result["cash_ledger_result"].status == "filled"
    assert [str(row["session_label"]) for row in case.execution_rows[:3]] == [
        "2024-01-02",
        "2024-01-03",
        "2024-01-04",
    ]
    assert nav["session_label"].tolist() == [
        "2024-01-05",
        "2024-01-08",
        "2024-01-09",
        "2024-01-10",
        "2024-01-11",
    ]
    assert len(nav) == 5
    assert not (events["session_label"].astype(str) < "2024-01-05").any()



def test_cash_v3_prehistory_insufficient_seed_fails_closed(
    tmp_path: Path,
) -> None:
    if not rust_core_bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    insufficient_request, insufficient_case = _cash_request_and_case(
        start_mode="prehistory",
        history_start="2024-01-05",
        scoring_start="2024-01-05",
        scoring_end_exclusive="2024-01-12",
        first_close=1,
    )
    bundle = _sealed_cash_bundle(
        request=insufficient_request,
        case=insufficient_case,
        tmp_path=tmp_path,
    )
    with pytest.raises(RuntimeError, match="prehistory_dependency_not_ready"):
        UnifiedBacktestRunnerBacktester().run(
            market_data_bundle=bundle,
            engine_request=insufficient_request,
        )


def test_cash_v3_cold_start_earlier_nav_is_invariant_to_future_price_mutation(
    tmp_path: Path,
) -> None:
    if not rust_core_bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")
    baseline_request, baseline_case = _cash_request_and_case(
        start_mode="cold_start",
        history_start="2024-01-02",
        scoring_start="2024-01-02",
        scoring_end_exclusive="2024-01-09",
        first_close=1,
    )
    mutated_request, mutated_case = _cash_request_and_case(
        start_mode="cold_start",
        history_start="2024-01-02",
        scoring_start="2024-01-02",
        scoring_end_exclusive="2024-01-09",
        first_close=1,
        future_close_override=500,
    )

    _, baseline_events, baseline_nav = _run_cash(
        request=baseline_request, case=baseline_case, tmp_path=tmp_path / "baseline"
    )
    _, mutated_events, mutated_nav = _run_cash(
        request=mutated_request, case=mutated_case, tmp_path=tmp_path / "mutated"
    )

    through_prior_session = baseline_nav["session_label"].astype(str) < "2024-01-08"
    pd.testing.assert_frame_equal(
        baseline_nav.loc[through_prior_session].reset_index(drop=True),
        mutated_nav.loc[through_prior_session].reset_index(drop=True),
        check_dtype=False,
    )
    baseline_order_events = baseline_events.loc[
        baseline_events["event_kind"] != "mark"
    ]
    mutated_order_events = mutated_events.loc[
        mutated_events["event_kind"] != "mark"
    ]
    pd.testing.assert_frame_equal(
        baseline_order_events.drop(columns="session_label").reset_index(drop=True),
        mutated_order_events.drop(columns="session_label").reset_index(drop=True),
        check_dtype=False,
    )


@pytest.mark.parametrize(
    ("workflow_id", "run_scope", "window", "parameter_domains"),
    [
        ("parameter_matrix", "matrix_batch", None, {"period": {"type": "set", "values": [3, 4]}}),
        (
            "walk_forward_analysis",
            "validation_train_window",
            {"history_start": "2024-01-02", "start": "2024-01-02", "end": "2024-01-08"},
            {"period": {"type": "set", "values": [3, 4]}},
        ),
    ],
)
def test_cash_v3_matrix_and_wfa_batches_without_storage_ids_fail_closed(
    tmp_path: Path,
    workflow_id: str,
    run_scope: str,
    window: dict[str, str] | None,
    parameter_domains: dict[str, Any],
) -> None:
    if not rust_core_bridge.rust_core_available():
        pytest.skip("Rust core is unavailable")

    _, case = _cash_request_and_case(
        start_mode="cold_start",
        history_start="2024-01-02",
        scoring_start="2024-01-02",
        scoring_end_exclusive="2024-01-09",
        first_close=1,
    )
    config = case.config
    # This test isolates the existing batch capability gate from the ordinary
    # evaluation-policy readiness contract exercised by the other cases.
    config["data"].pop("evaluation_policy", None)
    config["platform"]["workflow_id"] = workflow_id
    config["parameter_domains"] = parameter_domains
    request = build_engine_request(config, run_scope=run_scope, window=window)
    case = replace(case, request=request)
    bundle = _sealed_cash_bundle(
        request=request, case=case, tmp_path=tmp_path
    )

    with pytest.raises(RuntimeError, match=r"cash_batch_storage_ids_required$"):
        rust_core_bridge._ENGINE_SERVICE_CLIENT.execute_engine_request_batch(
            [request],
            bundle.read_manifest(),
            market_data_bundle_root=str(bundle.manifest_path.parent),
            timeout=20,
        )


def test_full_ordinary_no_entry_publishes_verified_flat_performance(tmp_path):
    _, case = _cash_request_and_case(start_mode="cold_start", history_start="2024-01-02",
                                     scoring_start="2024-01-02", scoring_end_exclusive="2024-01-10",
                                     first_close=100)
    case.config["signals"]["entry"] = {"field": "close", "op": "lt", "right": 0}
    request = build_engine_request(case.config)
    result, events, nav = _run_cash(request=request, case=replace(case, request=request), tmp_path=tmp_path)
    assert not events.event_kind.eq("fill").any()
    assert nav.nav_atoms.nunique() == 1
    assert result["cash_native_validation"]["status"] == "valid"
    assert result["cash_performance"]["result_hash"] == result["cash_native_validation"]["result_hash"]
