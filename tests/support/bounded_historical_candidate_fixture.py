"""Bounded real-Rust replacement coverage for unavailable historical fixtures.

This fixture does not recreate the retired exact-400 or its 6.5 GB outputs. It
derives 1, 2, or 20 candidates from the retained matrix config, admits small
deterministic CSV files through Rust, and compares full versus indexed output.
"""

from __future__ import annotations

import copy
from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import subprocess
import sys

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from backtester.EngineRequest_backtester import build_engine_request
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_transport.engine_service_client import EngineServiceClient
from runtime_transport.matrix_workload_planner import build_matrix_workload_plan
import runtime_transport.rust_core_bridge as rust_core_bridge
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
from tests.v230_contract_oracle import logical_rows_hash


REPO_ROOT = Path(__file__).resolve().parents[2]
BASE_CONFIG = REPO_ROOT / "tests/fixtures/weight_baseline/qqq_sma_cross.json"
MISSING_RETAINED_BUNDLE = REPO_ROOT / (
    "outputs/app/run_snapshots/20260821_90ce0b272ad4/market_data_bundle/"
    "mdbv3-sha256-246621a4ddedf34d7db85df296ea7c99e8aafe6e17d5eb1f91c57b9233832a3e/"
    "manifest.json"
)
FIELDS = ("open", "high", "low", "close", "volume")
ENGINE_ENV = "LO2CIN4BT_HISTORICAL_FIXTURE_ENGINE"
ENGINE_SHA_ENV = "LO2CIN4BT_HISTORICAL_FIXTURE_ENGINE_SHA256"
ORIGINAL_EXACT_400_ENV = "LO2CIN4BT_ORIGINAL_EXACT_400_PROVENANCE"


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@dataclass(frozen=True)
class BoundedHistoricalCandidates:
    run_id: str
    full_response: dict
    shared_response: dict
    full_candidates: list[dict]
    shared_candidates: list[dict]
    descriptors: list[dict]
    matrix: dict
    provenance: dict
    artifacts: list[dict]


def _configured_engine() -> tuple[Path, str]:
    raw_path = os.environ.get(ENGINE_ENV)
    expected_sha256 = os.environ.get(ENGINE_SHA_ENV, "").strip().lower()
    if not raw_path or not expected_sha256:
        pytest.skip(f"set {ENGINE_ENV} and {ENGINE_SHA_ENV} for bounded Rust fixture")
    engine = Path(raw_path).expanduser()
    if engine.is_dir():
        engine /= "engine_service_cli.exe" if sys.platform == "win32" else "engine_service_cli"
    engine = engine.resolve(strict=True)
    actual_sha256 = _sha256(engine)
    if actual_sha256 != expected_sha256:
        raise AssertionError(
            f"configured fixture engine hash mismatch: {actual_sha256} != {expected_sha256}"
        )
    return engine, expected_sha256


def _formal_client(
    spawns: list[list[str]],
) -> tuple[EngineServiceClient, Path, str]:
    engine, expected_sha256 = _configured_engine()

    def process_factory() -> subprocess.Popen[str]:
        command = [str(engine)]
        spawns.append(command)
        options: dict[str, object] = {
            "cwd": REPO_ROOT / "rust/lo2cin4bt_core",
            "stdin": subprocess.PIPE,
            "stdout": subprocess.PIPE,
            "stderr": subprocess.PIPE,
            "text": True,
            "bufsize": 1,
        }
        if sys.platform == "win32":
            options["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
        else:
            options["start_new_session"] = True
        return subprocess.Popen(command, **options)  # type: ignore[arg-type]

    return (
        EngineServiceClient(process_factory, availability_check=lambda: True),
        engine,
        expected_sha256,
    )


def _write_csv_inputs(
    root: Path, periods: int = 240, *, close_prices: list[float] | None = None,
) -> tuple[dict, list[str]]:
    source_root = root / "source-csv"
    source_root.mkdir()
    close = close_prices if close_prices is not None else [
        100.0 + index * 0.04 + 4.0 * math.sin(index / 7.0) for index in range(periods)
    ]
    dates = pd.date_range("2025-01-01", periods=len(close), freq="D", tz="UTC")
    open_values = [close[0], *close[:-1]]
    values = {
        "open": open_values,
        "high": [max(o, c) + 0.5 for o, c in zip(open_values, close)],
        "low": [min(o, c) - 0.5 for o, c in zip(open_values, close)],
        "close": close,
        "volume": [1000.0 + index for index in range(len(close))],
    }
    field_paths = {}
    for field, field_values in values.items():
        path = source_root / f"{field}.csv"
        pd.DataFrame(
            {"Time": [stamp.date().isoformat() for stamp in dates], "BTCUSDT": field_values}
        ).to_csv(path, index=False)
        field_paths[field] = {
            "path": str(path),
            "format": "csv",
            "time_column": "Time",
        }

    fields = [
        {"name": name, "arrow_type": kind, "nullable": False, "semantic_role": role}
        for name, kind, role in (
            ("calendar_id", "utf8", "calendar_identity"),
            ("session_label", "utf8", "official_session_label"),
            ("open_timestamp", "timestamp_ns_utc", "session_open"),
            ("close_timestamp", "timestamp_ns_utc", "session_close"),
            ("session_kind", "utf8", "session_kind"),
        )
    ]
    rows = []
    for stamp in dates:
        next_stamp = stamp + pd.Timedelta(days=1)
        rows.append(
            {
                "calendar_id": "CRYPTO_24_7",
                "session_label": stamp.date().isoformat(),
                "open_timestamp": stamp.isoformat().replace("+00:00", "Z"),
                "close_timestamp": next_stamp.isoformat().replace("+00:00", "Z"),
                "session_kind": "regular",
            }
        )
    schema = pa.schema(
        [
            pa.field(
                field["name"],
                pa.timestamp("ns", tz="UTC")
                if field["arrow_type"] == "timestamp_ns_utc"
                else pa.string(),
                nullable=False,
            )
            for field in fields
        ]
    )
    table_rows = [
        {
            key: pd.Timestamp(value) if key.endswith("timestamp") else value
            for key, value in row.items()
        }
        for row in rows
    ]
    session_path = source_root / "sessions.parquet"
    pq.write_table(pa.Table.from_pylist(table_rows, schema=schema), session_path)
    session_authority = {
        "calendar_id": "CRYPTO_24_7",
        "rules_version": "bounded-fixture-2025-v1",
        "logical_rows_hash": logical_rows_hash(rows, fields),
        "table_path": str(session_path),
    }
    return {
        "field_paths": field_paths,
        "session_window_authority": session_authority,
        "source_hashes": {
            field: _sha256(Path(spec["path"])) for field, spec in field_paths.items()
        },
    }, [stamp.date().isoformat() for stamp in dates]


def _fixture_config(
    root: Path, csv_spec: dict, dates: list[str], *, filename: str = "bounded-matrix-config.json",
) -> tuple[dict, Path]:
    config = json.loads(BASE_CONFIG.read_text(encoding="utf-8"))
    config["universe"]["symbols"] = ["BTCUSDT"]
    config["parameter_domains"] = {
        "short_ma": {"type": "set", "values": list(range(2, 8))},
        "long_ma": {"type": "set", "values": list(range(9, 15))},
    }
    config["simulation"]["account"]["balance_mode"] = "normalized_equity"
    data = config["data"]
    data.pop("benchmark", None)
    data.update(
        provider="csv",
        start_date=f"{dates[0]}T00:00:00Z",
        end_date=f"{dates[-1]}T23:59:59Z",
        session_window_authority=csv_spec["session_window_authority"],
    )
    data.update(csv_spec["field_paths"])
    data["bar_time"]["session_model"].update(
        calendar_id="CRYPTO_24_7",
        timezone="UTC",
        session_scope="24x7",
    )
    data["bar_time"]["streams"][0]["source"] = {
        "kind": "external",
        "provider_id": "csv",
    }
    config["platform"]["display_label"] = (
        "BTCUSDT | bounded daily SMA fixture | local CSV"
    )
    config["metadata"]["strategy_id"] = "bounded_historical_candidate_fixture"
    config["metadata"]["notes"] = [
        "Deterministic test CSV; not historical market evidence.",
        "Replacement coverage for unavailable first-candidate and 2/20 row equality fixtures.",
    ]
    path = root / filename
    path.write_text(json.dumps(config, indent=2), encoding="utf-8")
    return config, path


def produce_bounded_historical_candidates(
    root: Path, *, candidate_count: int
) -> BoundedHistoricalCandidates:
    if candidate_count not in {1, 2, 20}:
        raise ValueError("bounded historical fixture supports 1, 2, or 20 candidates")
    fixture_root = root / f"bounded-{candidate_count}"
    fixture_root.mkdir()
    csv_spec, dates = _write_csv_inputs(
        fixture_root, periods=max(32, candidate_count * 10 + 20)
    )
    config, config_path = _fixture_config(fixture_root, csv_spec, dates)
    normalized = normalize_strategy_run_config(config)
    runner = UnifiedBacktestRunnerBacktester()
    portfolio_config = runner._portfolio_config_from_normalized(normalized)
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config, raw_config=normalized
    )[:candidate_count]
    base_request = build_engine_request(
        config, request_id=f"bounded-historical-{candidate_count}"
    )
    requests = runner._resolved_engine_requests_for_variants(
        engine_request=base_request, variants=variants
    )

    spawns: list[list[str]] = []
    client, engine, engine_sha256 = _formal_client(spawns)
    ingress_path = fixture_root / "rust-csv-ingress.parquet"
    prior_bridge_client = rust_core_bridge._ENGINE_SERVICE_CLIENT
    rust_core_bridge._ENGINE_SERVICE_CLIENT = client
    stream = copy.deepcopy(config["data"]["bar_time"]["streams"][0])
    stream["source"] = {"kind": "local_file", "provider_id": "csv"}
    stream["session_scope"] = "24x7"
    stream["row_key_kind"] = "session_label"
    stream["bar_spec"].pop("alignment", None)
    stream["bar_spec"].setdefault("partial_final_bar_policy", "omit")
    ingress_payload = {
        "schema_version": "csv_market_data_ingress_request.v1",
        "connector_id": "csv_rust_v1",
        "stream_role": "execution",
        "mode": "wide_ohlcv",
        "source_identity": {
            "source_id": stream["stream_id"],
            "provider_id": "csv",
            "connector_id": "csv_rust_v1",
        },
        "symbols": ["BTCUSDT"],
        "field_paths": csv_spec["field_paths"],
        "execution_stream": stream,
        "session_model": config["data"]["bar_time"]["session_model"],
        "session_window_authority": csv_spec["session_window_authority"],
        "ingress_path": str(ingress_path),
        "batch_rows": 64,
        "max_decoded_batch_bytes": 64 * 1024 * 1024,
        "cancellation": {
            "token_id": f"bounded-{candidate_count}",
            "checkpoint": "between_batches",
        },
    }
    try:
        ingress_result = client.execute(
            "csv_market_data_ingress",
            ingress_payload,
            timeout=120,
            max_payload_bytes=8 * 1024 * 1024,
        )
        admitted = pd.read_parquet(ingress_path)
        market_data = {}
        for field in FIELDS:
            frame = admitted.pivot(
                index="session_label", columns="symbol", values=field
            ).sort_index()
            frame.index = pd.to_datetime(frame.index)
            market_data[field] = frame
        bundle = seal_execution_only_v3_bundle(
            market_data=market_data,
            engine_request=requests[0],
            output_root=fixture_root / "bundle",
        )
        plan = build_matrix_workload_plan(
            candidate_count=candidate_count,
            row_count=len(dates),
            symbol_count=1,
            route="parameter_matrix",
            result_materialization="full",
            artifact_retention=candidate_count,
        ).to_dict()
        full_response = client.execute_engine_request_batch(
            requests,
            bundle.read_manifest(),
            market_data_bundle_root=str(bundle.manifest_path.parent),
            result_materialization="full",
            timeout=120,
            workload_plan=plan,
        )
        managed = root / "managed_artifacts"
        managed.mkdir()
        run_id = f"bounded_equality_{candidate_count}"
        shared_response = client.execute_engine_request_batch(
            requests,
            bundle.read_manifest(),
            market_data_bundle_root=str(bundle.manifest_path.parent),
            artifact_output_dir=str(managed),
            artifact_run_id=run_id,
            result_materialization="summary_only",
            timeout=120,
            workload_plan=plan,
        )
    finally:
        rust_core_bridge._ENGINE_SERVICE_CLIENT = prior_bridge_client
        client.close(graceful=True)

    full_candidates = full_response["result"]["results"]
    shared_candidates = shared_response["result"]["results"]
    descriptors = shared_response["result"].get("candidate_artifact_index")
    if descriptors is None:
        descriptors = shared_response["result"]["result"]["candidate_artifact_index"]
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
    provenance = {
        "fixture_kind": "bounded_real_csv_rust_saved_candidates",
        "replacement_scope": (
            "first_candidate_shape_only" if candidate_count == 1 else "full_vs_indexed_rows"
        ),
        "candidate_count": candidate_count,
        "base_config": str(BASE_CONFIG),
        "base_config_sha256": _sha256(BASE_CONFIG),
        "derived_config": str(config_path),
        "derived_config_sha256": _sha256(config_path),
        "retained_bundle_available": MISSING_RETAINED_BUNDLE.is_file(),
        "original_exact_400_provenance": os.environ.get(ORIGINAL_EXACT_400_ENV),
        "original_exact_400_available": (
            Path(os.environ[ORIGINAL_EXACT_400_ENV]).expanduser().is_file()
            if os.environ.get(ORIGINAL_EXACT_400_ENV)
            else False
        ),
        "configured_engine": str(engine),
        "configured_engine_sha256": engine_sha256,
        "engine_spawns": spawns,
        "source_csv_sha256": csv_spec["source_hashes"],
        "rust_csv_ingress_sha256": _sha256(ingress_path),
        "rust_csv_ingress_batches": len(ingress_result["batches"]),
        "row_count": len(dates),
        "historical_claim": False,
        "exact_400_claim": False,
    }
    (fixture_root / "provenance.json").write_text(
        json.dumps(provenance, indent=2), encoding="utf-8"
    )
    return BoundedHistoricalCandidates(
        run_id=run_id,
        full_response=full_response,
        shared_response=shared_response,
        full_candidates=full_candidates,
        shared_candidates=shared_candidates,
        descriptors=descriptors,
        matrix=matrix,
        provenance=provenance,
        artifacts=[
            {"path": path, "artifact_type": "managed_artifact",
             "schema_version": (json.loads(path.read_text(encoding="utf-8")).get("schema_version", "managed_artifact") if path.suffix == ".json" else "managed_artifact"), "row_count": (int(pq.ParquetFile(path).metadata.num_rows) if path.suffix == ".parquet" else 1)}
            for path in sorted(managed.rglob("*")) if path.is_file()
        ],
    )
