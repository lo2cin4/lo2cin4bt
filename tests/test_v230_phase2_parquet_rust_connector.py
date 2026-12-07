from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
import inspect
import json
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from jsonschema import Draft202012Validator

from runtime_transport import EngineServiceError
from dataloader.market_data_loader import (
    MultiAssetMarketDataLoader,
)
from runtime_contracts.provider_authority import file_connector_authority
from tests.v230_contract_oracle import _validate_ingress_rows


RUNTIME_ROOT = Path("backtester/contracts/runtime")
OHLCV = ("open", "high", "low", "close", "volume")


def _execution_stream() -> dict:
    return {
        "stream_id": "execution_1d",
        "role": "execution",
        "row_key_kind": "session_label",
        "bar_spec": {
            "aggregation": "time",
            "step": 1,
            "unit": "day",
            "price_type": "last",
            "partial_final_bar_policy": "omit",
        },
        "timestamp_semantics": {
            "timestamp_convention": "bar_close",
            "interval_boundary": "left_open_right_closed",
            "availability_policy": "bar_close",
        },
    }


def _session_model() -> dict:
    return {
        "calendar_id": "XNYS",
        "timezone": "America/New_York",
        "session_scope": "regular",
    }


def _session_window_authority() -> dict:
    return {
        "calendar_id": "XNYS",
        "rules_version": "fixture-2024-v1",
        "logical_rows_hash": (
            "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4"
        ),
        "table_path": str(
            Path(__file__).resolve().parent
            / "fixtures"
            / "v230"
            / "cross-market-replay-v1"
            / "tables"
            / "session_windows_xnys.parquet"
        ),
    }


def _wide_parquet_spec(tmp_path: Path, *, suffix: str = ".parquet") -> dict:
    spec = {
        "symbols": ["AAA"],
        "execution_stream": _execution_stream(),
        "session_model": _session_model(),
        "session_window_authority": _session_window_authority(),
    }
    for ordinal, field in enumerate(OHLCV, start=1):
        path = tmp_path / f"{field}{suffix}"
        values = (
            [ordinal * 10, (ordinal + 1) * 10]
            if field == "volume"
            else [float(ordinal), float(ordinal + 1)]
        )
        pd.DataFrame({"Time": ["2024-01-02", "2024-01-03"], "AAA": values}).to_parquet(
            path, index=False
        )
        spec[field] = {"path": str(path), "time_column": "Time"}
    return spec


def _write_arrow_wide(
    path: Path,
    *,
    times: list[object],
    values: list[object],
    value_type: pa.DataType,
    row_group_size: int = 2,
    symbol: str = "AAA",
    use_dictionary: bool = False,
    write_page_checksum: bool = False,
) -> None:
    table = pa.table(
        {
            "Time": pa.array(times),
            symbol: pa.array(values, type=value_type),
        }
    )
    pq.write_table(
        table,
        path,
        row_group_size=row_group_size,
        use_dictionary=use_dictionary,
        compression="NONE",
        write_page_checksum=write_page_checksum,
    )


def _valid_parquet_sources(
    tmp_path: Path,
    *,
    suffix: str = ".parquet",
    row_group_sizes: dict[str, int] | None = None,
) -> dict[str, dict[str, str]]:
    times = ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
    field_paths: dict[str, dict[str, str]] = {}
    for ordinal, field in enumerate(OHLCV, start=1):
        path = tmp_path / f"{field}{suffix}"
        if field == "volume":
            values: list[object] = [10, 20, 30, 40]
            value_type = pa.int64()
        else:
            values = [float(ordinal + offset) for offset in range(4)]
            value_type = pa.float64()
        _write_arrow_wide(
            path,
            times=times,
            values=values,
            value_type=value_type,
            row_group_size=(row_group_sizes or {}).get(field, 2),
        )
        field_paths[field] = {
            "path": str(path),
            "format": "parquet",
            "time_column": "Time",
        }
    return field_paths


def _parquet_execution_payload(
    tmp_path: Path,
    *,
    suffix: str = ".parquet",
    batch_rows: int = 2,
    row_group_sizes: dict[str, int] | None = None,
) -> dict:
    return {
        "schema_version": "parquet_market_data_ingress_request.v1",
        "connector_id": "parquet_rust_v1",
        "stream_role": "execution",
        "mode": "wide_ohlcv",
        "source_identity": {
            "source_id": "execution_1d",
            "provider_id": "parquet",
            "connector_id": "parquet_rust_v1",
        },
        "symbols": ["AAA"],
        "field_paths": _valid_parquet_sources(
            tmp_path,
            suffix=suffix,
            row_group_sizes=row_group_sizes,
        ),
        "execution_stream": _execution_stream(),
        "session_model": _session_model(),
        "session_window_authority": _session_window_authority(),
        "ingress_path": str(tmp_path / "execution-ingress.parquet"),
        "batch_rows": batch_rows,
        "max_decoded_batch_bytes": 64 * 1024 * 1024,
        "cancellation": {
            "token_id": "parquet-red",
            "checkpoint": "between_batches",
        },
    }


def _run_parquet_ingress(payload: dict, *, timeout: int = 60) -> dict:
    from runtime_transport import rust_core_bridge as bridge

    run = getattr(bridge, "run_parquet_market_data_ingress_via_cli")
    return run(payload, timeout=timeout)


def _assert_no_parquet_publish_or_scratch(tmp_path: Path, output: Path) -> None:
    assert not output.exists()
    assert not [
        path
        for path in tmp_path.iterdir()
        if path.name.startswith(".parquet-rust-ingress-")
    ]


def _parquet_reference_payload(tmp_path: Path, *, batch_rows: int = 2) -> dict:
    source = tmp_path / "reference.parquet"
    pq.write_table(
        pa.table(
            {
                "event_at": pa.array(
                    [
                        "2024-03-08T06:30:00Z",
                        "2024-03-11T06:30:00Z",
                        "2024-07-03T06:30:00Z",
                        "2024-07-05T06:30:00Z",
                    ]
                ),
                "available_at": pa.array(
                    [
                        "2024-03-08T06:30:01Z",
                        "2024-03-11T06:30:01Z",
                        "2024-07-03T06:30:01Z",
                        "2024-07-05T06:30:01Z",
                    ]
                ),
                "ticker": pa.array(["^KS11"] * 4),
                "direction": pa.array([-1.0, 1.0, 1.0, 1.0], type=pa.float64()),
                "source_day": pa.array(
                    ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
                ),
                "row_id": pa.array(["ks11-1", "ks11-2", "ks11-3", "ks11-4"]),
            }
        ),
        source,
        row_group_size=2,
    )
    return {
        "schema_version": "parquet_market_data_ingress_request.v1",
        "connector_id": "parquet_rust_v1",
        "stream_role": "reference",
        "mode": "reference_table",
        "source_identity": {
            "source_id": "reference_market_direction",
            "provider_id": "parquet",
            "connector_id": "parquet_rust_v1",
        },
        "source_path": str(source),
        "reference": {
            "feature_id": "reference_market_direction",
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
        "ingress_path": str(tmp_path / "reference-ingress.parquet"),
        "batch_rows": batch_rows,
        "max_decoded_batch_bytes": 64 * 1024 * 1024,
        "cancellation": {
            "token_id": "parquet-reference-red",
            "checkpoint": "between_batches",
        },
    }


def _reference_validation_payload(request: dict, result: dict) -> dict:
    reference = request["reference"]
    return {
        "schema_version": "reference_ingress_validation_request.v1",
        "connector_id": "parquet_rust_v1",
        "expected_connector_id": "parquet_rust_v1",
        "expected_provider_id": "parquet",
        "expected_result_schema_version": "parquet_market_data_ingress_result.v1",
        "expected_stream_role": "reference",
        "expected_feature_id": "reference_market_direction",
        "expected_source_path": request["source_path"],
        "expected_source_calendar_id": "XKRX",
        "expected_timezone": "Asia/Seoul",
        "expected_columns": reference["columns"],
        "expected_availability_identity": reference["availability_identity"],
        "result": result,
        "batch_rows": request["batch_rows"],
    }


def test_parquet_runtime_authority_is_the_single_rust_arrow_ingress_connector() -> None:
    assert file_connector_authority(".parquet") == {
        "source_kind": "file_source",
        "connector_id": "parquet_rust_v1",
        "language": "rust",
        "output_contract": "market_data_ingress_batch.v1",
        "transport_shape": "arrow_record_batch",
        "supported_scopes": ["execution", "reference"],
        "activation_state": "active",
        "executable_authority_count": 1,
    }
    assert file_connector_authority(".pq") == file_connector_authority(".parquet")


def test_parquet_request_contract_locks_execution_reference_and_hard_limits() -> None:
    schema = json.loads(
        (RUNTIME_ROOT / "parquet-market-data-ingress-request-v1.schema.json").read_text(
            encoding="utf-8"
        )
    )
    examples = [
        json.loads(
            (
                RUNTIME_ROOT
                / "examples"
                / "parquet-market-data-ingress-request-v1.example.json"
            ).read_text(encoding="utf-8")
        ),
        json.loads(
            (
                RUNTIME_ROOT
                / "examples"
                / "parquet-market-data-ingress-reference-request-v1.example.json"
            ).read_text(encoding="utf-8")
        ),
    ]
    validator = Draft202012Validator(schema)
    for example in examples:
        validator.validate(example)
        assert example["schema_version"] == "parquet_market_data_ingress_request.v1"
        assert example["connector_id"] == "parquet_rust_v1"
        assert example["batch_rows"] == 8192
        assert example["max_decoded_batch_bytes"] == 64 * 1024 * 1024
        assert example["cancellation"]["checkpoint"] == "between_batches"
    assert {example["stream_role"] for example in examples} == {
        "execution",
        "reference",
    }


def test_real_parquet_execution_emits_two_phase0_valid_batches_with_float64_volume(
    tmp_path: Path,
) -> None:
    result = _run_parquet_ingress(_parquet_execution_payload(tmp_path, batch_rows=2))
    rows = pd.read_parquet(result["ingress_path"]).to_dict(orient="records")
    ordered_fields = json.loads(
        (RUNTIME_ROOT / "examples" / "market-data-bundle-v3.example.json").read_text(
            encoding="utf-8"
        )
    )["tables"]["execution_rows"]["ordered_fields"]

    assert result["connector_id"] == "parquet_rust_v1"
    assert result["batch_count"] == 2
    assert result["row_count"] == 4
    assert pd.api.types.is_float_dtype(
        pd.read_parquet(result["ingress_path"])["volume"]
    )
    offset = 0
    for batch in result["batches"]:
        next_offset = offset + batch["row_count"]
        _validate_ingress_rows(batch, rows[offset:next_offset], ordered_fields)
        offset = next_offset
    assert offset == len(rows)


def test_parquet_and_pq_with_different_row_group_boundaries_are_value_for_value(
    tmp_path: Path,
) -> None:
    left_root = tmp_path / "left"
    right_root = tmp_path / "right"
    left_root.mkdir()
    right_root.mkdir()
    left = _parquet_execution_payload(
        left_root,
        suffix=".parquet",
        batch_rows=2,
        row_group_sizes={field: ordinal for ordinal, field in enumerate(OHLCV, 1)},
    )
    right = _parquet_execution_payload(
        right_root,
        suffix=".pq",
        batch_rows=2,
        row_group_sizes={field: 4 for field in OHLCV},
    )

    left_result = _run_parquet_ingress(left)
    right_result = _run_parquet_ingress(right)
    left_rows = pd.read_parquet(left_result["ingress_path"]).to_dict(orient="records")
    right_rows = pd.read_parquet(right_result["ingress_path"]).to_dict(orient="records")

    assert left_rows == right_rows
    assert [batch["source_hash"] for batch in left_result["batches"]] == [
        batch["source_hash"] for batch in right_result["batches"]
    ]


@pytest.mark.parametrize(
    ("case", "array", "expected_code"),
    [
        (
            "list",
            pa.array([[1.0], [2.0], [3.0], [4.0]]),
            "parquet_nested_type_unsupported",
        ),
        (
            "map",
            pa.array(
                [[("x", 1.0)], [("x", 2.0)], [("x", 3.0)], [("x", 4.0)]],
                type=pa.map_(pa.string(), pa.float64()),
            ),
            "parquet_nested_type_unsupported",
        ),
        (
            "struct",
            pa.array(
                [{"x": 1.0}, {"x": 2.0}, {"x": 3.0}, {"x": 4.0}],
                type=pa.struct([("x", pa.float64())]),
            ),
            "parquet_nested_type_unsupported",
        ),
        (
            "binary",
            pa.array([b"1", b"2", b"3", b"4"], type=pa.binary()),
            "parquet_nested_type_unsupported",
        ),
        (
            "dictionary",
            pa.array(["1", "2", "3", "4"]).dictionary_encode(),
            "parquet_schema_invalid",
        ),
        (
            "decimal",
            pa.array(
                [Decimal("1.0"), Decimal("2.0"), Decimal("3.0"), Decimal("4.0")],
                type=pa.decimal128(8, 1),
            ),
            "parquet_schema_invalid",
        ),
        (
            "null",
            pa.array([1.0, 2.0, None, 4.0], type=pa.float64()),
            "parquet_missing_value",
        ),
        (
            "nan",
            pa.array([1.0, 2.0, float("nan"), 4.0], type=pa.float64()),
            "parquet_non_finite_value",
        ),
        (
            "infinity",
            pa.array([1.0, 2.0, float("inf"), 4.0], type=pa.float64()),
            "parquet_non_finite_value",
        ),
    ],
)
def test_parquet_physical_type_and_nonfinite_matrix_fail_closed(
    case: str,
    array: pa.Array,
    expected_code: str,
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    close_path = Path(payload["field_paths"]["close"]["path"])
    pq.write_table(
        pa.table(
            {
                "Time": pa.array(
                    ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
                ),
                "AAA": array,
            }
        ),
        close_path,
        row_group_size=2,
    )
    output = Path(payload["ingress_path"])

    with pytest.raises(EngineServiceError) as captured:
        _run_parquet_ingress(payload)
    assert captured.value.code == expected_code, case
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


@pytest.mark.parametrize(
    ("case", "field", "array", "expected_code"),
    [
        (
            "ambiguous_price_integer",
            "open",
            pa.array([2**53 + 1] * 4, type=pa.int64()),
            "parquet_numeric_conversion_ambiguous",
        ),
        (
            "uint64_volume_not_exactly_representable",
            "volume",
            pa.array([10, 20, 2**63, 40], type=pa.uint64()),
            "parquet_numeric_conversion_ambiguous",
        ),
        (
            "negative_volume_rejected",
            "volume",
            pa.array(
                [10.0, 20.0, float(-(2**63) - 2048), 40.0],
                type=pa.float64(),
            ),
            "parquet_volume_negative",
        ),
    ],
)
def test_parquet_numeric_conversion_rejects_ambiguous_or_negative_values(
    case: str,
    field: str,
    array: pa.Array,
    expected_code: str,
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    path = Path(payload["field_paths"][field]["path"])
    pq.write_table(
        pa.table(
            {
                "Time": pa.array(
                    ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
                ),
                "AAA": array,
            }
        ),
        path,
        row_group_size=2,
    )
    output = Path(payload["ingress_path"])

    with pytest.raises(EngineServiceError) as captured:
        _run_parquet_ingress(payload)
    assert captured.value.code == expected_code, case
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


def test_parquet_fractional_volume_is_preserved_as_float64(tmp_path: Path) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    path = Path(payload["field_paths"]["volume"]["path"])
    pq.write_table(
        pa.table(
            {
                "Time": pa.array(
                    ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
                ),
                "AAA": pa.array([10.0, 20.0, 30.5, 40.0], type=pa.float64()),
            }
        ),
        path,
        row_group_size=2,
    )

    result = _run_parquet_ingress(payload)
    table = pq.read_table(result["ingress_path"])
    assert table.schema.field("volume").type == pa.float64()
    assert table["volume"].to_pylist() == [10.0, 20.0, 30.5, 40.0]


def test_parquet_float32_prices_and_bounded_integer_volume_convert_to_float64(
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    times = ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
    for field in ("open", "high", "low", "close"):
        _write_arrow_wide(
            Path(payload["field_paths"][field]["path"]),
            times=times,
            values=[1.0, 2.0, 3.0, 4.0],
            value_type=pa.float32(),
        )
    _write_arrow_wide(
        Path(payload["field_paths"]["volume"]["path"]),
        times=times,
        values=[10, 20, 30, 40],
        value_type=pa.uint32(),
    )

    result = _run_parquet_ingress(payload)
    table = pq.read_table(result["ingress_path"])
    assert all(
        table.schema.field(field).type == pa.float64()
        for field in ("open", "high", "low", "close")
    )
    assert table.schema.field("volume").type == pa.float64()


@pytest.mark.parametrize(
    ("case", "expected_code"),
    [
        ("symbol_name", "parquet_field_manifest_invalid"),
        ("symbol_order", "parquet_field_manifest_invalid"),
        ("mapped_time_column", "parquet_field_manifest_invalid"),
    ],
)
def test_parquet_source_manifests_reject_symbol_or_mapped_column_mismatch(
    case: str,
    expected_code: str,
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    times = ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
    close_path = Path(payload["field_paths"]["close"]["path"])

    if case == "symbol_name":
        pq.write_table(
            pa.table({"Time": times, "BBB": [4.0, 5.0, 6.0, 7.0]}),
            close_path,
            row_group_size=2,
        )
    elif case == "symbol_order":
        payload["symbols"] = ["AAA", "BBB"]
        for field in OHLCV:
            path = Path(payload["field_paths"][field]["path"])
            value_type = pa.int64() if field == "volume" else pa.float64()
            aaa = pa.array([1, 2, 3, 4], type=value_type)
            bbb = pa.array([5, 6, 7, 8], type=value_type)
            columns = {"Time": times, "AAA": aaa, "BBB": bbb}
            if field == "close":
                columns = {"Time": times, "BBB": bbb, "AAA": aaa}
            pq.write_table(pa.table(columns), path, row_group_size=2)
    else:
        payload["field_paths"]["close"]["time_column"] = "event_at"

    output = Path(payload["ingress_path"])
    with pytest.raises(EngineServiceError) as captured:
        _run_parquet_ingress(payload)
    assert captured.value.code == expected_code, case
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


@pytest.mark.parametrize(
    ("case", "times", "expected_code"),
    [
        (
            "duplicate",
            ["2024-03-08", "2024-03-08", "2024-07-03", "2024-07-05"],
            "parquet_duplicate_row_key",
        ),
        (
            "out_of_order",
            ["2024-03-11", "2024-03-08", "2024-07-03", "2024-07-05"],
            "parquet_out_of_order_row_key",
        ),
        (
            "missing_middle",
            ["2024-03-08", "2024-07-03", "2024-07-05"],
            "parquet_row_alignment_mismatch",
        ),
        (
            "extra_middle",
            [
                "2024-03-08",
                "2024-03-11",
                "2024-07-03",
                "2024-07-04",
                "2024-07-05",
            ],
            "parquet_row_alignment_mismatch",
        ),
    ],
)
def test_parquet_row_identity_failures_never_publish(
    case: str,
    times: list[str],
    expected_code: str,
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    volume_path = Path(payload["field_paths"]["volume"]["path"])
    _write_arrow_wide(
        volume_path,
        times=times,
        values=list(range(10, 10 + len(times))),
        value_type=pa.int64(),
        row_group_size=2,
    )
    output = Path(payload["ingress_path"])

    with pytest.raises(EngineServiceError) as captured:
        _run_parquet_ingress(payload)
    assert captured.value.code == expected_code, case
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


@pytest.mark.parametrize("failure", ["truncated_footer", "late_null", "late_page"])
def test_parquet_truncated_or_late_fifth_field_failure_is_atomic(
    failure: str,
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    volume_path = Path(payload["field_paths"]["volume"]["path"])
    expected_code = "parquet_footer_invalid"
    if failure == "truncated_footer":
        raw = volume_path.read_bytes()
        volume_path.write_bytes(raw[:-8])
    elif failure == "late_null":
        _write_arrow_wide(
            volume_path,
            times=["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"],
            values=[10, 20, None, 40],
            value_type=pa.int64(),
            row_group_size=2,
        )
        expected_code = "parquet_missing_value"
    else:
        _write_arrow_wide(
            volume_path,
            times=["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"],
            values=[10, 20, 30, 40],
            value_type=pa.int64(),
            row_group_size=2,
            write_page_checksum=True,
        )
        metadata = pq.ParquetFile(volume_path).metadata
        offset = metadata.row_group(1).column(1).data_page_offset
        raw = bytearray(volume_path.read_bytes())
        raw[offset + 16] ^= 0xFF
        volume_path.write_bytes(raw)
        expected_code = "parquet_decode_failed"
    output = Path(payload["ingress_path"])

    with pytest.raises(EngineServiceError) as captured:
        _run_parquet_ingress(payload)
    assert captured.value.code == expected_code
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


@pytest.mark.parametrize(
    ("batch_rows", "decoded_bytes", "expected_code"),
    [
        (0, 64 * 1024 * 1024, "parquet_batch_rows_limit_exceeded"),
        (8193, 64 * 1024 * 1024, "parquet_batch_rows_limit_exceeded"),
        (1, 64 * 1024 * 1024 - 1, "parquet_decoded_batch_limit_invalid"),
        (8192, 64 * 1024 * 1024 + 1, "parquet_decoded_batch_limit_invalid"),
    ],
)
def test_parquet_resource_contract_rejects_invalid_values_before_source_io(
    batch_rows: int,
    decoded_bytes: int,
    expected_code: str,
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=1)
    payload["batch_rows"] = batch_rows
    payload["max_decoded_batch_bytes"] = decoded_bytes
    for field in OHLCV:
        Path(payload["field_paths"][field]["path"]).unlink()
    output = Path(payload["ingress_path"])

    with pytest.raises(EngineServiceError) as captured:
        _run_parquet_ingress(payload)
    assert captured.value.code == expected_code
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


def test_large_row_groups_split_into_bounded_batches_instead_of_being_rejected(
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(
        tmp_path,
        batch_rows=1,
        row_group_sizes={field: 4 for field in OHLCV},
    )
    result = _run_parquet_ingress(payload)

    assert result["row_count"] == 4
    assert result["batch_count"] == 4
    assert result["peak_batch_rows"] == 1
    assert result["peak_decoded_batch_bytes"] <= 64 * 1024 * 1024


def test_parquet_daily_timeline_reuses_dst_and_half_day_session_authority(
    tmp_path: Path,
) -> None:
    from runtime_transport.rust_core_bridge import (
        run_market_data_ingress_timeline_via_cli,
    )

    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    result = _run_parquet_ingress(payload)
    timeline = run_market_data_ingress_timeline_via_cli(
        {
            "schema_version": "market_data_ingress_timeline_request.v1",
            "connector_id": "parquet_rust_v1",
            "ingress_path": result["ingress_path"],
            "ingress_artifact_hash": result["ingress_artifact_hash"],
            "source_hash": result["source_hash"],
            "execution_stream": payload["execution_stream"],
            "session_model": payload["session_model"],
            "session_window_authority": payload["session_window_authority"],
            "batch_rows": 2,
        },
        timeout=60,
    )
    rows = timeline["rows"]

    assert [row["bar_close_timestamp"] for row in rows] == [
        "2024-03-08T21:00:00Z",
        "2024-03-11T20:00:00Z",
        "2024-07-03T17:00:00Z",
        "2024-07-05T20:00:00Z",
    ]
    assert [row["available_timestamp"] for row in rows] == [
        row["bar_close_timestamp"] for row in rows
    ]


@pytest.mark.parametrize("physical_type", ["utf8", "date32", "timestamp_utc"])
def test_parquet_time_physical_types_canonicalize_to_identical_session_rows(
    physical_type: str,
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    labels = ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
    if physical_type == "utf8":
        times = pa.array(labels, type=pa.string())
    elif physical_type == "date32":
        times = pa.array(
            [date(2024, 3, 8), date(2024, 3, 11), date(2024, 7, 3), date(2024, 7, 5)],
            type=pa.date32(),
        )
    else:
        times = pa.array(
            [
                datetime(2024, 3, 8, tzinfo=timezone.utc),
                datetime(2024, 3, 11, tzinfo=timezone.utc),
                datetime(2024, 7, 3, tzinfo=timezone.utc),
                datetime(2024, 7, 5, tzinfo=timezone.utc),
            ],
            type=pa.timestamp("ns", tz="UTC"),
        )
    for ordinal, field in enumerate(OHLCV, start=1):
        values = (
            pa.array([10, 20, 30, 40], type=pa.int64())
            if field == "volume"
            else pa.array([float(ordinal)] * 4, type=pa.float64())
        )
        pq.write_table(
            pa.table({"Time": times, "AAA": values}),
            payload["field_paths"][field]["path"],
            row_group_size=2,
        )

    result = _run_parquet_ingress(payload)
    table = pd.read_parquet(result["ingress_path"])
    assert table["session_label"].tolist() == labels


def test_parquet_mixed_time_physical_types_are_rejected_before_publish(
    tmp_path: Path,
) -> None:
    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    high_path = Path(payload["field_paths"]["high"]["path"])
    pq.write_table(
        pa.table(
            {
                "Time": pa.array(
                    [
                        date(2024, 3, 8),
                        date(2024, 3, 11),
                        date(2024, 7, 3),
                        date(2024, 7, 5),
                    ],
                    type=pa.date32(),
                ),
                "AAA": pa.array([1.0, 2.0, 3.0, 4.0], type=pa.float64()),
            }
        ),
        high_path,
        row_group_size=2,
    )
    output = Path(payload["ingress_path"])

    with pytest.raises(EngineServiceError) as captured:
        _run_parquet_ingress(payload)
    assert captured.value.code == "parquet_time_physical_type_mismatch"
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


def test_parquet_intraday_timestamp_rows_use_shared_next_available_bar_close(
    tmp_path: Path,
) -> None:
    from runtime_transport.rust_core_bridge import (
        run_market_data_ingress_timeline_via_cli,
    )

    payload = _parquet_execution_payload(tmp_path, batch_rows=2)
    timestamps = pa.array(
        [
            datetime(2024, 3, 11, 13, 30, tzinfo=timezone.utc),
            datetime(2024, 3, 11, 13, 31, tzinfo=timezone.utc),
            datetime(2024, 3, 11, 13, 32, tzinfo=timezone.utc),
            datetime(2024, 3, 11, 13, 33, tzinfo=timezone.utc),
        ],
        type=pa.timestamp("ns", tz="UTC"),
    )
    for ordinal, field in enumerate(OHLCV, start=1):
        values = (
            pa.array([10, 20, 30, 40], type=pa.int64())
            if field == "volume"
            else pa.array([float(ordinal)] * 4, type=pa.float64())
        )
        pq.write_table(
            pa.table({"Time": timestamps, "AAA": values}),
            payload["field_paths"][field]["path"],
            row_group_size=3,
        )
    payload["execution_stream"] = {
        "stream_id": "execution_1m",
        "role": "execution",
        "row_key_kind": "event_timestamp",
        "bar_spec": {
            "aggregation": "time",
            "step": 1,
            "unit": "minute",
            "price_type": "last",
            "partial_final_bar_policy": "omit",
        },
        "timestamp_semantics": {
            "timestamp_convention": "bar_open",
            "interval_boundary": "left_closed_right_open",
            "availability_policy": "bar_close",
        },
    }
    payload["source_identity"]["source_id"] = "execution_1m"
    result = _run_parquet_ingress(payload)
    timeline = run_market_data_ingress_timeline_via_cli(
        {
            "schema_version": "market_data_ingress_timeline_request.v1",
            "connector_id": "parquet_rust_v1",
            "ingress_path": result["ingress_path"],
            "ingress_artifact_hash": result["ingress_artifact_hash"],
            "source_hash": result["source_hash"],
            "execution_stream": payload["execution_stream"],
            "session_model": payload["session_model"],
            "session_window_authority": payload["session_window_authority"],
            "batch_rows": 2,
        },
        timeout=60,
    )

    assert [row["bar_open_timestamp"] for row in timeline["rows"]] == [
        "2024-03-11T13:30:00Z",
        "2024-03-11T13:31:00Z",
        "2024-03-11T13:32:00Z",
        "2024-03-11T13:33:00Z",
    ]
    assert [row["available_timestamp"] for row in timeline["rows"]] == [
        "2024-03-11T13:31:00Z",
        "2024-03-11T13:32:00Z",
        "2024-03-11T13:33:00Z",
        "2024-03-11T13:34:00Z",
    ]


def test_real_parquet_reference_two_batches_pass_phase0_and_shared_validator(
    tmp_path: Path,
) -> None:
    from runtime_transport.rust_core_bridge import (
        run_reference_ingress_validate_via_cli,
    )

    request = _parquet_reference_payload(tmp_path, batch_rows=2)
    result = _run_parquet_ingress(request)
    rows = pd.read_parquet(result["ingress_path"]).to_dict(orient="records")
    ordered_fields = json.loads(
        (RUNTIME_ROOT / "examples" / "market-data-bundle-v3.example.json").read_text(
            encoding="utf-8"
        )
    )["tables"]["reference_rows"]["reference_market_direction"]["ordered_fields"]
    offset = 0
    for batch in result["batches"]:
        next_offset = offset + batch["row_count"]
        _validate_ingress_rows(batch, rows[offset:next_offset], ordered_fields)
        offset = next_offset

    validation = run_reference_ingress_validate_via_cli(
        _reference_validation_payload(request, result),
        timeout=60,
    )
    assert validation == {
        "schema_version": "reference_ingress_validation_result.v1",
        "status": "valid",
        "stream_role": "reference",
        "row_count": 4,
        "batch_count": 2,
    }


@pytest.mark.parametrize(
    ("corruption", "expected_code"),
    [
        ("available_before_event", "parquet_reference_availability_invalid"),
        ("duplicate_row_id", "parquet_duplicate_row_key"),
        ("out_of_order", "parquet_out_of_order_row_key"),
        ("logical_hash", "reference_ingress_logical_rows_hash_mismatch"),
    ],
)
def test_parquet_reference_semantic_and_hash_failures_are_typed(
    corruption: str,
    expected_code: str,
    tmp_path: Path,
) -> None:
    from runtime_transport.rust_core_bridge import (
        run_reference_ingress_validate_via_cli,
    )

    request = _parquet_reference_payload(tmp_path, batch_rows=2)
    source = Path(request["source_path"])
    table = pq.read_table(source).to_pydict()
    if corruption == "available_before_event":
        table["available_at"][2] = "2024-07-03T06:29:59Z"
        pq.write_table(pa.table(table), source, row_group_size=2)
    elif corruption == "duplicate_row_id":
        table["row_id"][2] = table["row_id"][1]
        pq.write_table(pa.table(table), source, row_group_size=2)
    elif corruption == "out_of_order":
        for column in table.values():
            column[2], column[3] = column[3], column[2]
        pq.write_table(pa.table(table), source, row_group_size=2)
    if corruption != "logical_hash":
        with pytest.raises(EngineServiceError, match=expected_code):
            _run_parquet_ingress(request)
        return

    result = _run_parquet_ingress(request)
    result["batches"][1]["source_hash"] = "0" * 64

    with pytest.raises(EngineServiceError) as captured:
        run_reference_ingress_validate_via_cli(
            _reference_validation_payload(request, result),
            timeout=60,
        )
    assert captured.value.code == expected_code


@pytest.mark.parametrize(
    "typed_code",
    [
        "parquet_footer_invalid",
        "parquet_decoded_batch_limit_exceeded",
        "parquet_canceled_between_batches",
        "market_data_ingress_timeline_identity_invalid",
        "reference_ingress_identity_mismatch",
    ],
)
def test_parquet_bridge_restores_connector_timeline_and_reference_typed_errors(
    typed_code: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from runtime_transport import rust_core_bridge as bridge

    run = getattr(bridge, "run_parquet_market_data_ingress_via_cli")

    def fail(*_args: object, **_kwargs: object) -> dict:
        raise EngineServiceError("operation_failed", typed_code)

    monkeypatch.setattr(bridge, "_run_engine_service_operation", fail)
    with pytest.raises(EngineServiceError) as captured:
        run({})
    assert captured.value.code == typed_code


def test_five_live_source_batches_exceeding_aggregate_ceiling_fail_closed(
    tmp_path: Path,
) -> None:
    from runtime_transport import rust_core_bridge as bridge

    run = getattr(bridge, "run_parquet_market_data_ingress_via_cli")
    row_count = 4096
    oversized_keys = [f"{row:04d}" + "x" * 3396 for row in range(row_count)]
    field_paths: dict[str, dict[str, str]] = {}
    source_live_bytes = 0
    for ordinal, field in enumerate(OHLCV, start=1):
        path = tmp_path / f"oversized-{field}.parquet"
        value_array = (
            pa.array([ordinal * 10] * row_count, type=pa.int64())
            if field == "volume"
            else pa.array([float(ordinal)] * row_count, type=pa.float64())
        )
        table = pa.table({"Time": pa.array(oversized_keys), "AAA": value_array})
        source_live_bytes += table.nbytes
        assert table.nbytes < 64 * 1024 * 1024
        pq.write_table(table, path, row_group_size=row_count, compression="NONE")
        field_paths[field] = {
            "path": str(path),
            "format": "parquet",
            "time_column": "Time",
        }
    assert source_live_bytes > 64 * 1024 * 1024
    payload = _parquet_execution_payload(tmp_path, batch_rows=row_count)
    payload["field_paths"] = field_paths
    output = Path(payload["ingress_path"])

    with pytest.raises(EngineServiceError) as captured:
        run(payload, timeout=60)
    assert captured.value.code == "parquet_decoded_batch_limit_exceeded"
    _assert_no_parquet_publish_or_scratch(tmp_path, output)


def test_parquet_operation_is_registered_once_in_bridge_and_rust_service() -> None:
    from runtime_transport import rust_core_bridge as bridge

    bridge_source = inspect.getsource(bridge)
    rust_service = Path("rust/lo2cin4bt_core/src/engine_service.rs").read_text(
        encoding="utf-8"
    )
    assert bridge_source.count('"parquet_market_data_ingress"') == 1
    assert rust_service.count('"parquet_market_data_ingress"') == 2


def test_retired_python_parquet_projection_routes_remain_absent() -> None:
    retired = {
        "_load_wide_frames",
        "_load_rust_file_wide_ingress",
        "_read_file_connector_frame",
        "_ingress_to_active_bundle_projection",
        "_load_external_feature_frame",
    }
    assert retired.isdisjoint(vars(MultiAssetMarketDataLoader))
