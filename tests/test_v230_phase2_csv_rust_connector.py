from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd
from jsonschema import Draft202012Validator

from runtime_contracts.provider_authority import file_connector_authority
from tests.v230_contract_oracle import _validate_ingress_rows


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_ROOT = REPO_ROOT / "backtester" / "contracts" / "runtime"
OHLCV = ("open", "high", "low", "close", "volume")


def _write_wide_csv(
    path: Path,
    values: tuple[str, str],
    *,
    symbol: str = "AAA",
    rows: tuple[str, str] = ("2024-01-02", "2024-01-03"),
) -> None:
    path.write_text(
        f"Time,{symbol}\n{rows[0]},{values[0]}\n{rows[1]},{values[1]}\n",
        encoding="utf-8",
    )


def _write_two_symbol_wide_csv(
    path: Path,
    *,
    symbols: tuple[str, str] = ("AAA", "BBB"),
    rows: tuple[str, str] = ("2024-01-02", "2024-01-03"),
) -> None:
    path.write_text(
        f"Time,{symbols[0]},{symbols[1]}\n{rows[0]},1,11\n{rows[1]},2,12\n",
        encoding="utf-8",
    )


def _execution_spec(tmp_path: Path) -> dict:
    field_values = {
        "open": ("1", "2"),
        "high": ("1.1", "2.1"),
        "low": ("0.9", "1.9"),
        "close": ("1.05", "2.05"),
        "volume": ("10", "20"),
    }
    spec: dict = {
        "provider": "file",
        "symbols": ["AAA"],
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular",
        },
        "session_window_authority": {
            "calendar_id": "XNYS",
            "rules_version": "fixture-2024-v1",
            "logical_rows_hash": (
                "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4"
            ),
            "table_path": str(
                REPO_ROOT
                / "tests"
                / "fixtures"
                / "v230"
                / "cross-market-replay-v1"
                / "tables"
                / "session_windows_xnys.parquet"
            ),
        },
        "execution_stream": {
            "stream_id": "execution_1d",
            "role": "execution",
            "source": {"kind": "local_file", "provider_id": "csv"},
            "session_scope": "regular",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "alignment": "session_open",
                "partial_final_bar_policy": "omit",
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
            },
        },
    }
    for field, values in field_values.items():
        path = tmp_path / f"{field}.csv"
        _write_wide_csv(
            path,
            values,
            rows=("2024-03-08", "2024-03-11"),
        )
        spec[field] = {
            "path": str(path),
            "format": "csv",
            "time_column": "Time",
        }
    return spec


def _batch_metadata(
    *,
    row_count: int = 2,
    source_hash: str = "a" * 64,
    columns: list[str] | None = None,
) -> dict:
    resolved_columns = columns or [
        "source_row_id",
        "execution_stream_id",
        "symbol",
        "session_label",
        "event_timestamp",
        "available_timestamp",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ]
    return {
        "schema_version": "market_data_ingress_batch.v1",
        "contract_id": "lo2cin4bt.market_data_ingress_batch.v1",
        "batch_id": "execution-000000",
        "source_id": "execution_1d",
        "stream_role": "execution",
        "provider_id": "csv",
        "connector_id": "csv_rust_v1",
        "transport": "arrow_record_batch",
        "sequence": 0,
        "row_count": row_count,
        "time_range": {
            "basis": "event_timestamp",
            "timestamp_resolution": "microsecond",
            "end_exclusive_rule": "max_event_plus_one_resolution_unit",
            "start": "2024-01-02T21:00:00Z",
            "end_exclusive": "2024-01-03T21:00:00.000001Z",
        },
        "payload": {
            "kind": "execution_ohlcv_bars",
            "columns": resolved_columns,
        },
        "source_hash": source_hash,
        "progress": {
            "rows_completed_semantics": "batch_completed",
            "rows_completed": row_count,
            "pages_completed": 1,
            "source_unit_kind": "file_chunk",
            "source_unit_id": "execution-chunk-000001",
            "source_unit_ordinal": 1,
            "through_timestamp": "2024-01-03T21:00:00Z",
        },
        "cancellation": {
            "token_id": "cancel-fixture",
            "checkpoint": "between_batches",
        },
    }


def _write_execution_ingress(path: Path) -> None:
    pd.DataFrame(
        [
            {
                "source_row_id": f"row-{row}",
                "execution_stream_id": "execution_1d",
                "symbol": "AAA",
                "session_label": day,
                "event_timestamp": pd.Timestamp(f"{day}T21:00:00Z"),
                "available_timestamp": pd.Timestamp(f"{day}T21:00:00Z"),
                "open": 1.0 + row,
                "high": 1.1 + row,
                "low": 0.9 + row,
                "close": 1.05 + row,
                "volume": 10.0 + row * 10,
            }
            for row, day in enumerate(("2024-01-02", "2024-01-03"))
        ]
    ).to_parquet(path, index=False)


def _validated_rust_result(ingress_path: Path) -> dict:
    artifact_hash = hashlib.sha256(ingress_path.read_bytes()).hexdigest()
    source_hash = "a" * 64
    return {
        "schema_version": "csv_market_data_ingress_result.v1",
        "connector_id": "csv_rust_v1",
        "transport": "arrow_record_batch",
        "output_contract": "market_data_ingress_batch.v1",
        "ingress_path": str(ingress_path),
        "ingress_artifact_hash": artifact_hash,
        "source_hash": source_hash,
        "row_count": 2,
        "batch_count": 1,
        "peak_batch_rows": 2,
        "peak_decoded_batch_bytes": 2048,
        "batches": [_batch_metadata(source_hash=source_hash)],
    }


def _reference_batch_metadata(source_path: Path) -> dict:
    return {
        "schema_version": "market_data_ingress_batch.v1",
        "contract_id": "lo2cin4bt.market_data_ingress_batch.v1",
        "batch_id": "reference-000000",
        "source_id": "reference_market_direction",
        "stream_role": "reference",
        "provider_id": "csv",
        "connector_id": "csv_rust_v1",
        "transport": "arrow_record_batch",
        "sequence": 0,
        "row_count": 2,
        "time_range": {
            "basis": "event_timestamp",
            "timestamp_resolution": "microsecond",
            "end_exclusive_rule": "max_event_plus_one_resolution_unit",
            "start": "2024-01-02T06:30:00Z",
            "end_exclusive": "2024-01-03T06:30:00.000001Z",
        },
        "payload": {
            "kind": "scalar_reference_rows",
            "feature_id": "reference_market_direction",
            "columns": [
                "feature_id",
                "symbol",
                "value",
                "event_timestamp",
                "available_timestamp",
                "source_session_label",
                "source_row_id",
            ],
        },
        "reference_metadata": {
            "source": {
                "kind": "local_file",
                "path": str(source_path),
                "event_time_column": "event_at",
                "available_time_column": "available_at",
            },
            "source_calendar_id": "XKRX",
            "timezone": "Asia/Seoul",
            "columns": {
                "event_timestamp": "event_at",
                "available_timestamp": "available_at",
                "symbol": "ticker",
                "value": "direction",
                "source_session_label": "source_day",
                "source_row_id": "row_id",
            },
            "availability_identity": {
                "model": "explicit_column",
                "lag": "PT0S",
                "lag_semantics": "source_column",
                "identity_component": "available_at",
                "event_time_field": "event_timestamp",
                "available_time_field": "available_timestamp",
                "max_age": "P1D",
            },
        },
        "source_hash": "b" * 64,
        "progress": {
            "rows_completed_semantics": "batch_completed",
            "rows_completed": 2,
            "pages_completed": 1,
            "source_unit_kind": "file_chunk",
            "source_unit_id": "reference-chunk-000001",
            "source_unit_ordinal": 1,
            "through_timestamp": "2024-01-03T06:30:00Z",
        },
        "cancellation": {
            "token_id": "cancel-reference",
            "checkpoint": "between_batches",
        },
    }


def _reference_validation_request(
    result: dict,
    source_path: Path,
    *,
    batch_rows: int = 8192,
    canonical_columns: bool = False,
) -> dict:
    columns = {
        "event_timestamp": "event_timestamp" if canonical_columns else "event_at",
        "available_timestamp": (
            "available_timestamp" if canonical_columns else "available_at"
        ),
        "symbol": "symbol" if canonical_columns else "ticker",
        "value": "value" if canonical_columns else "direction",
        "source_session_label": (
            "source_session_label" if canonical_columns else "source_day"
        ),
        "source_row_id": "source_row_id" if canonical_columns else "row_id",
    }
    availability_identity = {
        "model": "explicit_column",
        "lag": "PT0S",
        "lag_semantics": (
            "not_applicable_explicit_column" if canonical_columns else "source_column"
        ),
        "identity_component": (
            "explicit_available_time" if canonical_columns else "available_at"
        ),
        "event_time_field": "event_timestamp",
        "available_time_field": "available_timestamp",
        "max_age": "P1D",
    }
    return {
        "schema_version": "reference_ingress_validation_request.v1",
        "connector_id": "csv_rust_v1",
        "expected_stream_role": "reference",
        "expected_feature_id": "reference_market_direction",
        "expected_source_path": str(source_path),
        "expected_source_calendar_id": "XKRX",
        "expected_timezone": "Asia/Seoul",
        "expected_columns": columns,
        "expected_availability_identity": availability_identity,
        "result": result,
        "batch_rows": batch_rows,
    }


def test_csv_runtime_authority_is_the_single_rust_arrow_ingress_connector() -> None:
    assert file_connector_authority(".csv") == {
        "source_kind": "file_source",
        "connector_id": "csv_rust_v1",
        "language": "rust",
        "output_contract": "market_data_ingress_batch.v1",
        "transport_shape": "arrow_record_batch",
        "supported_scopes": ["execution", "reference"],
        "activation_state": "active",
        "executable_authority_count": 1,
    }


def test_csv_request_contract_requires_all_time_session_availability_and_resource_identity() -> (
    None
):
    schema_path = RUNTIME_ROOT / "csv-market-data-ingress-request-v1.schema.json"
    example_path = (
        RUNTIME_ROOT / "examples" / "csv-market-data-ingress-request-v1.example.json"
    )
    schema = json.loads(schema_path.read_text(encoding="utf-8"))
    example = json.loads(example_path.read_text(encoding="utf-8"))
    Draft202012Validator(schema).validate(example)

    assert example["connector_id"] == "csv_rust_v1"
    assert set(example["field_paths"]) == set(OHLCV)
    assert example["execution_stream"]["row_key_kind"] == "session_label"
    assert example["execution_stream"]["bar_spec"] == {
        "aggregation": "time",
        "step": 1,
        "unit": "day",
        "price_type": "last",
        "partial_final_bar_policy": "omit",
    }
    assert example["execution_stream"]["timestamp_semantics"] == {
        "timestamp_convention": "bar_close",
        "interval_boundary": "left_open_right_closed",
        "availability_policy": "bar_close",
    }
    assert example["session_model"] == {
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "session_scope": "regular",
    }
    assert example["max_decoded_batch_bytes"] == 64 * 1024 * 1024
    assert example["cancellation"]["checkpoint"] == "between_batches"
    assert "ingress_path" in example
    assert "projection_path" not in example


def test_real_rust_execution_batches_pass_the_phase0_logical_row_oracle(
    tmp_path: Path,
) -> None:
    from runtime_transport.rust_core_bridge import (
        run_csv_market_data_ingress_via_cli,
    )

    spec = _execution_spec(tmp_path)
    ingress_path = tmp_path / "oracle-execution.parquet"
    payload = {
        "schema_version": "csv_market_data_ingress_request.v1",
        "connector_id": "csv_rust_v1",
        "stream_role": "execution",
        "mode": "wide_ohlcv",
        "source_identity": {
            "source_id": "execution_1d",
            "provider_id": "csv",
            "connector_id": "csv_rust_v1",
        },
        "symbols": ["AAA"],
        "field_paths": {field: spec[field] for field in OHLCV},
        "execution_stream": {
            **spec["execution_stream"],
            "bar_spec": {
                key: value
                for key, value in spec["execution_stream"]["bar_spec"].items()
                if key != "alignment"
            },
        },
        "session_model": spec["session_model"],
        "session_window_authority": spec["session_window_authority"],
        "ingress_path": str(ingress_path),
        "batch_rows": 1,
        "max_decoded_batch_bytes": 64 * 1024 * 1024,
        "cancellation": {
            "token_id": "oracle-cancel",
            "checkpoint": "between_batches",
        },
    }
    result = run_csv_market_data_ingress_via_cli(payload, timeout=60)
    rows = pd.read_parquet(ingress_path).to_dict(orient="records")
    ordered_fields = json.loads(
        (RUNTIME_ROOT / "examples" / "market-data-bundle-v3.example.json").read_text(
            encoding="utf-8"
        )
    )["tables"]["execution_rows"]["ordered_fields"]
    assert len(result["batches"]) == 2
    offset = 0
    for batch in result["batches"]:
        batch_rows = rows[offset : offset + batch["row_count"]]
        _validate_ingress_rows(batch, batch_rows, ordered_fields)
        offset += batch["row_count"]
    assert offset == len(rows)
    assert [str(row["event_timestamp"]) for row in rows] == [
        "2024-03-08 21:00:00+00:00",
        "2024-03-11 20:00:00+00:00",
    ]
    assert [str(row["available_timestamp"]) for row in rows] == [
        "2024-03-08 21:00:00+00:00",
        "2024-03-11 20:00:00+00:00",
    ]


def test_real_rust_reference_batches_pass_the_phase0_logical_row_oracle(
    tmp_path: Path,
) -> None:
    from runtime_transport.rust_core_bridge import (
        run_csv_market_data_ingress_via_cli,
        run_reference_ingress_validate_via_cli,
    )

    source = tmp_path / "reference.csv"
    source.write_text(
        "event_timestamp,available_timestamp,symbol,value,source_session_label,source_row_id\n"
        "2024-03-08T06:30:00Z,2024-03-08T06:30:01Z,^KS11,-1,2024-03-08,ks11-1\n"
        "2024-03-11T06:30:00Z,2024-03-11T06:30:01Z,^KS11,1,2024-03-11,ks11-2\n",
        encoding="utf-8",
    )
    ingress_path = tmp_path / "oracle-reference.parquet"
    result = run_csv_market_data_ingress_via_cli(
        {
            "schema_version": "csv_market_data_ingress_request.v1",
            "connector_id": "csv_rust_v1",
            "stream_role": "reference",
            "mode": "reference_table",
            "source_identity": {
                "source_id": "reference_market_direction",
                "provider_id": "csv",
                "connector_id": "csv_rust_v1",
            },
            "source_path": str(source),
            "reference": {
                "feature_id": "reference_market_direction",
                "source_calendar_id": "XKRX",
                "timezone": "Asia/Seoul",
                "columns": {
                    "event_timestamp": "event_timestamp",
                    "available_timestamp": "available_timestamp",
                    "symbol": "symbol",
                    "value": "value",
                    "source_session_label": "source_session_label",
                    "source_row_id": "source_row_id",
                },
                "availability_identity": {
                    "model": "explicit_column",
                    "lag": "PT0S",
                    "lag_semantics": "not_applicable_explicit_column",
                    "identity_component": "explicit_available_time",
                    "event_time_field": "event_timestamp",
                    "available_time_field": "available_timestamp",
                    "max_age": "P1D",
                },
            },
            "ingress_path": str(ingress_path),
            "batch_rows": 1,
            "max_decoded_batch_bytes": 64 * 1024 * 1024,
            "cancellation": {
                "token_id": "oracle-reference-cancel",
                "checkpoint": "between_batches",
            },
        },
        timeout=60,
    )
    rows = pd.read_parquet(ingress_path).to_dict(orient="records")
    ordered_fields = json.loads(
        (RUNTIME_ROOT / "examples" / "market-data-bundle-v3.example.json").read_text(
            encoding="utf-8"
        )
    )["tables"]["reference_rows"]["reference_market_direction"]["ordered_fields"]
    assert len(result["batches"]) == 2
    for batch, row in zip(result["batches"], rows, strict=True):
        _validate_ingress_rows(batch, [row], ordered_fields)
    validation = run_reference_ingress_validate_via_cli(
        _reference_validation_request(
            result,
            source,
            canonical_columns=True,
        ),
        timeout=60,
    )
    assert validation == {
        "schema_version": "reference_ingress_validation_result.v1",
        "status": "valid",
        "stream_role": "reference",
        "row_count": 2,
        "batch_count": 2,
    }
