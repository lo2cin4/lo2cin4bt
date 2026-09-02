from __future__ import annotations

import copy
import json
import threading
from decimal import Decimal
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from jsonschema import Draft202012Validator, ValidationError  # type: ignore[import-untyped]

import dataloader.market_data_bundle as market_data_bundle_module
import tests.v230_contract_oracle as v230_contract_oracle
from app.api.scheduler import AppBatchScheduler
from runtime_transport import EngineServiceError
from backtester.EngineRequest_backtester import (
    build_engine_request,
    canonical_parameter_suffix as python_candidate_suffix,
)
from backtester.StrategyRunConfig_backtester import (
    StrategyRunConfigError,
    expand_parameter_combinations,
    normalize_strategy_run_config,
    validate_strategy_run_config,
)
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_transport.rust_core_bridge import rust_core_available
from dataloader.market_data_loader import (
    provider_timeframe_capability,
)
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
from tests.v230_contract_oracle import (
    ContractSemanticError,
    canonical_decimal,
    expected_candidates,
    logical_rows_hash,
    market_data_bundle_seal_descriptor,
    market_data_bundle_seal_hash,
    stable_hash,
    tampered,
    validate_canceled_lifecycle,
    validate_candidate_artifact_identity,
    validate_mdb_v3_replay,
    validate_provider_authority,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_CONTRACT_ROOT = REPO_ROOT / "backtester" / "contracts" / "runtime"
EXAMPLE_ROOT = RUNTIME_CONTRACT_ROOT / "examples"
PHASE0_CONTRACTS = (
    "market-data-ingress-batch-v1",
    "market-data-bundle-v3",
    "provider-connector-authority-v1",
    "run-job-lifecycle-v1",
    "candidate-evaluation-v1",
    "external-feature-time-v1",
)
REPLAY_FIXTURE_PATH = (
    REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1.json"
)
REPLAY_PARQUET_ROOT = (
    REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1"
)


def test_contract_oracle_filters_cutoff_before_candidate_tie_break() -> None:
    manifest = json.loads(
        (EXAMPLE_ROOT / "market-data-bundle-v3.example.json").read_text(
            encoding="utf-8"
        )
    )
    fixture = json.loads(REPLAY_FIXTURE_PATH.read_text(encoding="utf-8"))
    stream = manifest["reference_streams"][0]
    stream["source"] = {
        "kind": "local_file",
        "path": "reference.csv",
        "event_time_column": "event_timestamp",
        "available_time_column": "available_timestamp",
    }
    stream["availability_identity"] = {
        "model": "explicit_column",
        "lag": "PT0S",
        "lag_semantics": "not_applicable_explicit_column",
        "identity_component": "explicit_available_time",
        "event_time_field": "event_timestamp",
        "available_time_field": "available_timestamp",
    }
    fixture["session_windows"]["XKRX"][0]["close_timestamp"] = "2024-03-08T14:31:00Z"
    rows = fixture["reference_rows"]["reference_market_direction"]
    rows.insert(
        1,
        {
            **rows[0],
            "source_row_id": "ks11-20240308-post-cutoff",
            "event_timestamp": "2024-03-08T14:30:00Z",
            "available_timestamp": "2024-03-08T14:30:01Z",
        },
    )
    expected = v230_contract_oracle._expected_eligibility_rows(manifest, fixture)
    first = next(row for row in expected if row["source_session_label"] == "2024-03-08")
    assert first["source_row_id"] == "ks11-20240308"
    assert first["eligible"] is True


class ExpectedPhaseGap(RuntimeError):
    def __init__(self, code: str, node: str, message: str) -> None:
        self.code = code
        self.node = node
        super().__init__(f"{code} [{node}] {message}")


def _expected_gap(code: str, node: str, message: str) -> None:
    raise ExpectedPhaseGap(code, node, message) from None


def _stable_hash_for_test(value: Any) -> str:
    return stable_hash(value)


def _fixture_hash_for_test(fixture: dict[str, Any]) -> str:
    return stable_hash(
        {
            key: value
            for key, value in fixture.items()
            if key not in {"section_hashes", "fixture_content_hash"}
        }
    )


def _reseal_replay_for_test(
    manifest: dict[str, Any],
    fixture: dict[str, Any],
) -> None:
    fixture["section_hashes"] = {
        "execution_rows": stable_hash(fixture["execution_rows"]),
        "reference_rows.reference_market_direction": stable_hash(
            fixture["reference_rows"]["reference_market_direction"]
        ),
        "reference_metadata.reference_market_direction": stable_hash(
            fixture["reference_metadata"]["reference_market_direction"]
        ),
        "session_windows.XNYS": stable_hash(fixture["session_windows"]["XNYS"]),
        "session_windows.XKRX": stable_hash(fixture["session_windows"]["XKRX"]),
        "eligibility_mapping": stable_hash(fixture["eligibility_mapping"]),
        "candidate_execution_oracle": stable_hash(
            fixture["candidate_execution_oracle"]
        ),
    }
    fixture["fixture_content_hash"] = _fixture_hash_for_test(fixture)
    _reseal_v3_for_test(manifest, fixture)


def _add_second_reference_feature_for_test(
    manifest: dict[str, Any],
    fixture: dict[str, Any],
) -> None:
    feature_id = "reference_market_close"
    source = tampered(fixture["reference_rows"]["reference_market_direction"][0])
    source["feature_id"] = feature_id
    fixture["reference_rows"][feature_id] = [source]
    fixture["reference_metadata"][feature_id] = tampered(
        fixture["reference_metadata"]["reference_market_direction"]
    )
    mapping = tampered(fixture["expected_mapping"][0])
    mapping["feature_id"] = feature_id
    fixture["expected_mapping"].append(mapping)
    manifest["tables"]["expected_mapping"]["row_count"] = len(
        fixture["expected_mapping"]
    )

    stream = tampered(manifest["reference_streams"][0])
    stream["feature_id"] = feature_id
    stream["table"] = feature_id
    manifest["reference_streams"].append(stream)
    table = tampered(manifest["tables"]["reference_rows"]["reference_market_direction"])
    table["path"] = f"tables/{feature_id}.parquet"
    table["row_count"] = 1
    manifest["tables"]["reference_rows"][feature_id] = table
    lineage = tampered(manifest["lineage"]["references"]["reference_market_direction"])
    manifest["lineage"]["references"][feature_id] = lineage

    _reseal_replay_for_test(manifest, fixture)


def _add_reference_metadata_for_test(
    manifest: dict[str, Any],
    fixture: dict[str, Any],
) -> None:
    metadata: dict[str, Any] = {}
    for stream in manifest["reference_streams"]:
        feature_id = stream["feature_id"]
        metadata[feature_id] = {
            "ingress_contract": "market_data_ingress_batch.v1",
            "payload_kind": "scalar_reference_rows",
            "source": copy.deepcopy(stream["source"]),
            "connector_id": stream["connector_id"],
            "availability": {
                "model": "provider_session_close_plus_assumed_lag",
                "lag": fixture["identity"]["availability_lag"],
                "lag_semantics": fixture["identity"]["lag_semantics"],
                "identity_component": fixture["identity"][
                    "artifact_identity_component"
                ],
                "event_time_field": stream["event_time_field"],
                "available_time_field": stream["available_time_field"],
            },
        }
    fixture["reference_metadata"] = metadata


def _fixed_execution_ingress_for_test(fixture: dict[str, Any]) -> dict[str, Any]:
    batch = tampered(_example("market-data-ingress-batch-v1"))
    bundle = _example("market-data-bundle-v3")
    execution_stream = bundle["execution_stream"]
    execution_table = bundle["tables"]["execution_rows"]
    rows = fixture["execution_rows"]
    batch.update(
        {
            "batch_id": "yfinance-sndk-execution-000001",
            "source_id": execution_stream["stream_id"],
            "provider_id": execution_stream["provider_id"],
            "connector_id": execution_stream["connector_id"],
            "row_count": len(rows),
            "source_hash": logical_rows_hash(
                rows,
                execution_table["ordered_fields"],
            ),
            "time_range": {
                "basis": "event_timestamp",
                "timestamp_resolution": "microsecond",
                "end_exclusive_rule": "max_event_plus_one_resolution_unit",
                "start": rows[0]["event_timestamp"],
                "end_exclusive": "2024-07-05T20:00:00.000001Z",
            },
            "progress": {
                "rows_completed_semantics": "batch_completed",
                "rows_completed": len(rows),
                "pages_completed": 1,
                "source_unit_kind": "source_page",
                "source_unit_id": "execution-source-page-000001",
                "source_unit_ordinal": 1,
                "through_timestamp": rows[-1]["available_timestamp"],
            },
        }
    )
    batch["payload"]["columns"] = [
        field["name"] for field in execution_table["ordered_fields"]
    ]
    return batch


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _schema(name: str) -> dict[str, Any]:
    return _load(RUNTIME_CONTRACT_ROOT / f"{name}.schema.json")


def _example(name: str) -> dict[str, Any]:
    return _load(EXAMPLE_ROOT / f"{name}.example.json")


@pytest.mark.parametrize("contract_name", PHASE0_CONTRACTS)
def test_phase0_contract_schema_and_example_are_valid(contract_name: str) -> None:
    schema = _schema(contract_name)
    Draft202012Validator.check_schema(schema)
    Draft202012Validator(schema).validate(_example(contract_name))


def test_ingress_contract_is_one_discriminated_union_for_bars_and_scalar_references() -> (
    None
):
    schema = _schema("market-data-ingress-batch-v1")
    execution = _example("market-data-ingress-batch-v1")
    reference = _load(
        EXAMPLE_ROOT / "market-data-ingress-reference-batch-v1.example.json"
    )

    Draft202012Validator(schema).validate(execution)
    Draft202012Validator(schema).validate(reference)
    assert execution["stream_role"] == "execution"
    assert execution["payload"]["kind"] == "execution_ohlcv_bars"
    assert reference["stream_role"] == "reference"
    assert reference["payload"]["kind"] == "scalar_reference_rows"
    assert reference["reference_metadata"]["source"] == {
        "kind": "provider_bars",
        "provider_id": "yfinance",
        "symbol": "^KS11",
    }
    assert reference["reference_metadata"]["availability_identity"]["lag"] == "PT1S"
    assert reference["payload"]["columns"] == [
        "feature_id",
        "symbol",
        "value",
        "event_timestamp",
        "available_timestamp",
        "source_session_label",
        "source_row_id",
    ]


def test_provider_availability_lag_is_exactly_bound_to_every_raw_row() -> None:
    manifest = tampered(_example("market-data-bundle-v3"))
    fixture = tampered(_load(REPLAY_FIXTURE_PATH))
    fixture["reference_rows"]["reference_market_direction"][0][
        "available_timestamp"
    ] = "2024-03-08T06:30:02Z"
    _reseal_replay_for_test(manifest, fixture)

    with pytest.raises(ContractSemanticError) as exc_info:
        validate_mdb_v3_replay(manifest, fixture)
    assert exc_info.value.code == "V230_REFERENCE_AVAILABILITY_LAG_MISMATCH"


def test_local_file_explicit_availability_uses_columns_without_fixed_lag() -> None:
    metadata = {
        "source": {
            "kind": "local_file",
            "path": "reference.xlsx",
            "event_time_column": "event_timestamp",
            "available_time_column": "available_timestamp",
        },
        "availability": {
            "model": "explicit_column",
            "lag": "PT0S",
            "event_time_field": "event_timestamp",
            "available_time_field": "available_timestamp",
        },
    }
    rows = [
        {
            "event_timestamp": "2024-03-08T06:30:00Z",
            "available_timestamp": "2024-03-08T08:15:00Z",
        }
    ]

    v230_contract_oracle.validate_reference_availability_rows(metadata, rows)


def test_execution_and_reference_ingress_examples_bind_fixed_rows_exactly() -> None:
    manifest = _example("market-data-bundle-v3")
    fixture = _load(REPLAY_FIXTURE_PATH)
    execution = _fixed_execution_ingress_for_test(fixture)
    reference = _load(
        EXAMPLE_ROOT / "market-data-ingress-reference-batch-v1.example.json"
    )

    v230_contract_oracle.validate_ingress_batch_binding(
        execution,
        fixture["execution_rows"],
        manifest,
    )
    v230_contract_oracle.validate_ingress_batch_binding(
        reference,
        fixture["reference_rows"]["reference_market_direction"],
        manifest,
        reference_metadata=fixture["reference_metadata"]["reference_market_direction"],
    )


def _sixth_review_ingress_batch(
    role: str,
    fixture: dict[str, Any],
) -> dict[str, Any]:
    if role == "reference":
        batch = tampered(
            _load(EXAMPLE_ROOT / "market-data-ingress-reference-batch-v1.example.json")
        )
        last_event = "2024-07-05T06:30:00.000001Z"
    else:
        batch = _fixed_execution_ingress_for_test(fixture)
        last_event = "2024-07-05T20:00:00.000001Z"
    batch["time_range"].update(
        {
            "basis": "event_timestamp",
            "timestamp_resolution": "microsecond",
            "end_exclusive_rule": "max_event_plus_one_resolution_unit",
            "end_exclusive": last_event,
        }
    )
    batch["progress"].update(
        {
            "rows_completed_semantics": "batch_completed",
            "source_unit_kind": "source_page",
            "source_unit_id": f"{role}-source-page-000001",
            "source_unit_ordinal": 1,
        }
    )
    return batch


def test_ingress_schema_freezes_exact_time_range_and_source_unit_progress() -> None:
    schema = _schema("market-data-ingress-batch-v1")
    time_range = schema["properties"]["time_range"]
    progress = schema["properties"]["progress"]

    assert time_range["required"] == [
        "basis",
        "timestamp_resolution",
        "end_exclusive_rule",
        "start",
        "end_exclusive",
    ]
    assert time_range["properties"]["basis"] == {"const": "event_timestamp"}
    assert time_range["properties"]["timestamp_resolution"] == {"const": "microsecond"}
    assert time_range["properties"]["end_exclusive_rule"] == {
        "const": "max_event_plus_one_resolution_unit"
    }
    assert progress["required"] == [
        "rows_completed_semantics",
        "rows_completed",
        "pages_completed",
        "source_unit_kind",
        "source_unit_id",
        "source_unit_ordinal",
        "through_timestamp",
    ]
    assert progress["properties"]["rows_completed_semantics"] == {
        "const": "batch_completed"
    }


@pytest.mark.parametrize("role", ["reference", "execution"])
@pytest.mark.parametrize(
    ("tamper", "value", "expected_code"),
    [
        ("basis", "available_timestamp", "V230_INGRESS_TIME_RANGE_BASIS_MISMATCH"),
        ("resolution", "millisecond", "V230_INGRESS_TIME_RANGE_RESOLUTION_MISMATCH"),
        ("rule", "greater_than_latest", "V230_INGRESS_TIME_RANGE_RULE_MISMATCH"),
        ("end_2099", "2099-01-01T00:00:00Z", "V230_INGRESS_END_EXCLUSIVE_MISMATCH"),
        (
            "end_too_large",
            "2024-07-05T06:30:00.000002Z",
            "V230_INGRESS_END_EXCLUSIVE_MISMATCH",
        ),
        ("end_equal", "2024-07-05T06:30:00Z", "V230_INGRESS_END_EXCLUSIVE_MISMATCH"),
        (
            "end_too_small",
            "2024-07-05T06:29:59.999999Z",
            "V230_INGRESS_END_EXCLUSIVE_MISMATCH",
        ),
    ],
)
def test_ingress_time_range_is_uniquely_recomputable(
    role: str,
    tamper: str,
    value: str,
    expected_code: str,
) -> None:
    fixture = _load(REPLAY_FIXTURE_PATH)
    manifest = _example("market-data-bundle-v3")
    batch = _sixth_review_ingress_batch(role, fixture)
    if role == "execution" and tamper.startswith("end_") and "2099" not in tamper:
        value = value.replace("06:30:00", "20:00:00")
    target = {
        "basis": "basis",
        "resolution": "timestamp_resolution",
        "rule": "end_exclusive_rule",
    }.get(tamper, "end_exclusive")
    batch["time_range"][target] = value

    with pytest.raises(ContractSemanticError) as exc_info:
        v230_contract_oracle.validate_ingress_batch_binding(
            batch,
            fixture["execution_rows" if role == "execution" else "reference_rows"]
            if role == "execution"
            else fixture["reference_rows"]["reference_market_direction"],
            manifest,
            reference_metadata=(
                fixture["reference_metadata"]["reference_market_direction"]
                if role == "reference"
                else None
            ),
        )
    assert exc_info.value.code == expected_code


@pytest.mark.parametrize("role", ["reference", "execution"])
@pytest.mark.parametrize(
    "tamper",
    [
        "pages_999",
        "wrong_ordinal",
        "wrong_sequence",
        "empty_unit_id",
        "wrong_unit_kind",
        "wrong_rows_semantics",
    ],
)
def test_ingress_progress_binds_one_source_unit_per_batch(
    role: str,
    tamper: str,
) -> None:
    fixture = _load(REPLAY_FIXTURE_PATH)
    manifest = _example("market-data-bundle-v3")
    batch = _sixth_review_ingress_batch(role, fixture)
    if tamper == "pages_999":
        batch["progress"]["pages_completed"] = 999
    elif tamper == "wrong_ordinal":
        batch["progress"]["source_unit_ordinal"] = 2
    elif tamper == "wrong_sequence":
        batch["sequence"] = 1
    elif tamper == "empty_unit_id":
        batch["progress"]["source_unit_id"] = ""
    elif tamper == "wrong_unit_kind":
        batch["progress"]["source_unit_kind"] = "aggregate"
    else:
        batch["progress"]["rows_completed_semantics"] = "cumulative"

    rows = (
        fixture["execution_rows"]
        if role == "execution"
        else fixture["reference_rows"]["reference_market_direction"]
    )
    with pytest.raises(ContractSemanticError) as exc_info:
        v230_contract_oracle.validate_ingress_batch_binding(
            batch,
            rows,
            manifest,
            reference_metadata=(
                fixture["reference_metadata"]["reference_market_direction"]
                if role == "reference"
                else None
            ),
        )
    assert exc_info.value.code == "V230_INGRESS_SOURCE_UNIT_PROGRESS_MISMATCH"


@pytest.mark.parametrize(
    ("tamper", "expected_code"),
    [
        ("role", "V230_INGRESS_ROLE_PAYLOAD_MISMATCH"),
        ("kind", "V230_INGRESS_ROLE_PAYLOAD_MISMATCH"),
        ("source_id", "V230_INGRESS_REFERENCE_FEATURE_MISMATCH"),
        ("payload_feature", "V230_INGRESS_REFERENCE_FEATURE_MISMATCH"),
        ("provider", "V230_INGRESS_PROVIDER_MISMATCH"),
        ("connector", "V230_INGRESS_CONNECTOR_MISMATCH"),
        ("source_kind", "V230_INGRESS_REFERENCE_SOURCE_MISMATCH"),
        ("source_provider", "V230_INGRESS_REFERENCE_SOURCE_MISMATCH"),
        ("source_symbol", "V230_INGRESS_REFERENCE_SOURCE_MISMATCH"),
        ("availability", "V230_INGRESS_REFERENCE_AVAILABILITY_MISMATCH"),
        ("hash", "V230_INGRESS_SOURCE_HASH_MISMATCH"),
        ("row_count", "V230_INGRESS_ROW_COUNT_MISMATCH"),
        ("columns", "V230_INGRESS_COLUMNS_MISMATCH"),
        ("start", "V230_INGRESS_TIME_RANGE_MISMATCH"),
        ("end", "V230_INGRESS_END_EXCLUSIVE_MISMATCH"),
        ("through", "V230_INGRESS_PROGRESS_MISMATCH"),
    ],
)
def test_reference_ingress_header_is_exactly_bound(
    tamper: str,
    expected_code: str,
) -> None:
    manifest = _example("market-data-bundle-v3")
    fixture = _load(REPLAY_FIXTURE_PATH)
    batch = tampered(
        _load(EXAMPLE_ROOT / "market-data-ingress-reference-batch-v1.example.json")
    )
    if tamper == "role":
        batch["stream_role"] = "execution"
    elif tamper == "kind":
        batch["payload"]["kind"] = "execution_ohlcv_bars"
    elif tamper == "source_id":
        batch["source_id"] = "another_feature"
    elif tamper == "payload_feature":
        batch["payload"]["feature_id"] = "another_feature"
    elif tamper == "provider":
        batch["provider_id"] = "binance"
    elif tamper == "connector":
        batch["connector_id"] = "binance_rust_v1"
    elif tamper == "source_kind":
        batch["reference_metadata"]["source"]["kind"] = "local_file"
    elif tamper == "source_provider":
        batch["reference_metadata"]["source"]["provider_id"] = "binance"
    elif tamper == "source_symbol":
        batch["reference_metadata"]["source"]["symbol"] = "WRONG"
    elif tamper == "availability":
        batch["reference_metadata"]["availability_identity"]["lag"] = "PT2S"
    elif tamper == "hash":
        batch["source_hash"] = "f" * 64
    elif tamper == "row_count":
        batch["row_count"] += 1
    elif tamper == "columns":
        batch["payload"]["columns"].append("ghost_column")
    elif tamper == "start":
        batch["time_range"]["start"] = "2024-03-09T00:00:00Z"
    elif tamper == "end":
        batch["time_range"]["end_exclusive"] = "2024-07-05T06:30:01Z"
    else:
        batch["progress"]["through_timestamp"] = "2024-07-05T06:30:00Z"

    with pytest.raises(ContractSemanticError) as exc_info:
        v230_contract_oracle.validate_ingress_batch_binding(
            batch,
            fixture["reference_rows"]["reference_market_direction"],
            manifest,
            reference_metadata=fixture["reference_metadata"][
                "reference_market_direction"
            ],
        )
    assert exc_info.value.code == expected_code


@pytest.mark.parametrize(
    ("tamper", "expected_code"),
    [
        ("role", "V230_INGRESS_ROLE_PAYLOAD_MISMATCH"),
        ("kind", "V230_INGRESS_ROLE_PAYLOAD_MISMATCH"),
        ("source_id", "V230_INGRESS_EXECUTION_SOURCE_MISMATCH"),
        ("provider", "V230_INGRESS_PROVIDER_MISMATCH"),
        ("connector", "V230_INGRESS_CONNECTOR_MISMATCH"),
        ("hash", "V230_INGRESS_SOURCE_HASH_MISMATCH"),
        ("row_count", "V230_INGRESS_ROW_COUNT_MISMATCH"),
        ("columns", "V230_INGRESS_COLUMNS_MISMATCH"),
        ("start", "V230_INGRESS_TIME_RANGE_MISMATCH"),
        ("end", "V230_INGRESS_END_EXCLUSIVE_MISMATCH"),
        ("through", "V230_INGRESS_PROGRESS_MISMATCH"),
    ],
)
def test_execution_ingress_header_is_exactly_bound(
    tamper: str,
    expected_code: str,
) -> None:
    manifest = _example("market-data-bundle-v3")
    fixture = _load(REPLAY_FIXTURE_PATH)
    batch = _fixed_execution_ingress_for_test(fixture)
    if tamper == "role":
        batch["stream_role"] = "reference"
    elif tamper == "kind":
        batch["payload"]["kind"] = "scalar_reference_rows"
    elif tamper == "source_id":
        batch["source_id"] = "another_stream"
    elif tamper == "provider":
        batch["provider_id"] = "binance"
    elif tamper == "connector":
        batch["connector_id"] = "binance_rust_v1"
    elif tamper == "hash":
        batch["source_hash"] = "f" * 64
    elif tamper == "row_count":
        batch["row_count"] += 1
    elif tamper == "columns":
        batch["payload"]["columns"].append("ghost_column")
    elif tamper == "start":
        batch["time_range"]["start"] = "2024-03-09T00:00:00Z"
    elif tamper == "end":
        batch["time_range"]["end_exclusive"] = "2024-07-05T20:00:01Z"
    else:
        batch["progress"]["through_timestamp"] = "2024-07-05T20:00:00Z"

    with pytest.raises(ContractSemanticError) as exc_info:
        v230_contract_oracle.validate_ingress_batch_binding(
            batch,
            fixture["execution_rows"],
            manifest,
        )
    assert exc_info.value.code == expected_code


def test_mdb_v3_seal_descriptor_is_canonical_typed_and_non_circular() -> None:
    manifest = _example("market-data-bundle-v3")

    assert manifest["seal"] == {
        "state": "sealed",
        "descriptor_version": "market_data_bundle_seal_descriptor.v1",
        "canonicalization": "rfc8785-jcs",
        "unicode_policy": "reject_non_nfc",
        "hash_algorithm": "sha256",
        "content_hash": manifest["seal"]["content_hash"],
    }
    assert len(manifest["seal"]["content_hash"]) == 64
    assert manifest["bundle_id"] == f"mdbv3-sha256-{manifest['seal']['content_hash']}"
    assert "content_hash" not in manifest
    assert "seal_state" not in manifest["lineage"]
    assert "validator_replay" not in manifest
    assert manifest["mapping_derivation_policy"]["policy_id"] == (
        "cross_market_session_eligibility.v1"
    )
    assert manifest["mapping_derivation_policy"]["order_cutoff"] == {
        "basis": "destination_open_minus",
        "offset": "PT1S",
        "available_time_comparison": "less_than_or_equal",
    }
    assert manifest["mapping_derivation_policy"]["missing_destination_session"] == (
        "skip_no_carry"
    )
    assert manifest["mapping_derivation_policy"]["selection_tie_break"] == [
        "available_timestamp_desc",
        "event_timestamp_desc",
        "source_row_id_asc",
    ]
    for table in (
        manifest["tables"]["execution_rows"],
        *manifest["tables"]["reference_rows"].values(),
        *manifest["tables"]["session_windows"].values(),
        manifest["tables"]["eligibility_mapping"],
    ):
        assert table["logical_rows_hash_algorithm"] == ("arrow-logical-row-sha256.v1")
        assert table["ordered_fields"]
        assert all(
            set(field) == {"name", "arrow_type", "nullable", "semantic_role"}
            for field in table["ordered_fields"]
        )
        assert "columns" not in table
        assert "content_hash" not in table


def _v3_rows_for_table(fixture: dict[str, Any], table_id: str) -> list[dict[str, Any]]:
    if table_id in {"execution_rows", "eligibility_mapping"}:
        return fixture[table_id]
    namespace, key = table_id.split(".", 1)
    return fixture[namespace][key]


def _v3_tables(manifest: dict[str, Any]) -> list[dict[str, Any]]:
    tables = manifest["tables"]
    values = [tables["execution_rows"]]
    values.extend(tables["reference_rows"].values())
    values.extend(tables["session_windows"].values())
    if tables["eligibility_mapping"] is not None:
        values.append(tables["eligibility_mapping"])
    return values


def _reseal_v3_for_test(
    manifest: dict[str, Any],
    fixture: dict[str, Any],
) -> None:
    hashes: dict[str, str] = {}
    for table in _v3_tables(manifest):
        table_id = table["table_id"]
        rows = _v3_rows_for_table(fixture, table_id)
        table["row_count"] = len(rows)
        table["logical_rows_hash"] = logical_rows_hash(
            rows,
            table["ordered_fields"],
        )
        hashes[table_id] = table["logical_rows_hash"]
    manifest["lineage"]["execution"]["source_hash"] = hashes["execution_rows"]
    for feature_id, lineage in manifest["lineage"]["references"].items():
        lineage["source_hash"] = hashes[f"reference_rows.{feature_id}"]
    for calendar_id, calendar in manifest["calendars"].items():
        calendar["logical_rows_hash"] = hashes[f"session_windows.{calendar_id}"]
    for table_id, units in manifest["lineage"]["source_units"].items():
        units[0]["logical_rows_hash"] = hashes[table_id]
    root_hash = market_data_bundle_seal_hash(manifest)
    manifest["seal"]["content_hash"] = root_hash
    manifest["bundle_id"] = f"mdbv3-sha256-{root_hash}"


def test_mdb_v3_replay_fixture_is_hash_bound_and_candidate_oracle_is_external() -> None:
    manifest = _example("market-data-bundle-v3")
    fixture = _load(REPLAY_FIXTURE_PATH)

    validate_mdb_v3_replay(manifest, fixture)
    body = {
        key: value
        for key, value in fixture.items()
        if key not in {"section_hashes", "fixture_content_hash"}
    }
    assert stable_hash(body) == fixture["fixture_content_hash"]
    assert (
        stable_hash(fixture["eligibility_mapping"])
        == (fixture["section_hashes"]["eligibility_mapping"])
    )
    assert (
        stable_hash(fixture["candidate_execution_oracle"])
        == (fixture["section_hashes"]["candidate_execution_oracle"])
    )
    descriptor_text = json.dumps(
        market_data_bundle_seal_descriptor(manifest),
        sort_keys=True,
    )
    assert "candidate_execution_oracle" not in descriptor_text
    assert "fixture_content_hash" not in json.dumps(manifest, sort_keys=True)


def test_mdb_v3_seal_and_all_logical_table_hashes_recompute_exactly() -> None:
    manifest = _example("market-data-bundle-v3")
    fixture = _load(REPLAY_FIXTURE_PATH)

    expected_hashes = {
        "execution_rows": "ade29158971af18feeb6520d4051c7730b3eca69ff1f4a3920738312d7ea5ca0",
        "reference_rows.reference_market_direction": "e60eeed553f5cd0ddb8ea2ac863a50b248628f49a18716f18c17ed33db4b4053",
        "session_windows.XNYS": "5f70b9e6178b55ed9303217a06abbf21f3145834e57eb1990a180238391ab0d4",
        "session_windows.XKRX": "a1c24966f77725acfe5b5a1febde9578a5929397b04cf854194b4401ecbd0658",
        "eligibility_mapping": "8e54e56a130e83f60b6e3d3a0732953315b8a25575943513bbe6533a6be5e581",
    }
    for table in _v3_tables(manifest):
        table_id = table["table_id"]
        assert (
            logical_rows_hash(
                _v3_rows_for_table(fixture, table_id),
                table["ordered_fields"],
            )
            == expected_hashes[table_id]
        )
        assert table["logical_rows_hash"] == expected_hashes[table_id]
    assert market_data_bundle_seal_hash(manifest) == (
        "aef673a318fabfec51c68257d4daee368a491d4c830c834a004d4994fa700047"
    )
    assert manifest["seal"]["content_hash"] == market_data_bundle_seal_hash(manifest)


@pytest.mark.parametrize(
    ("tamper", "expected_code"),
    [
        ("raw_value", "V230_TABLE_LOGICAL_HASH_MISMATCH"),
        ("declared_table_hash", "V230_TABLE_LOGICAL_HASH_MISMATCH"),
        ("source_unit_hash", "V230_SOURCE_UNIT_HASH_MISMATCH"),
        ("metadata", "V230_BUNDLE_SEAL_HASH_MISMATCH"),
        ("calendar", "V230_CALENDAR_LINEAGE_MISMATCH"),
    ],
)
def test_mdb_v3_seal_rejects_raw_table_and_metadata_tamper(
    tamper: str,
    expected_code: str,
) -> None:
    manifest = tampered(_example("market-data-bundle-v3"))
    fixture = tampered(_load(REPLAY_FIXTURE_PATH))
    if tamper == "raw_value":
        fixture["reference_rows"]["reference_market_direction"][0]["value"] = 99.0
    elif tamper == "declared_table_hash":
        manifest["tables"]["execution_rows"]["logical_rows_hash"] = "f" * 64
    elif tamper == "source_unit_hash":
        manifest["lineage"]["source_units"]["execution_rows"][0][
            "logical_rows_hash"
        ] = "f" * 64
    elif tamper == "metadata":
        manifest["reference_streams"][0]["source"]["symbol"] = "WRONG"
    else:
        manifest["calendars"]["XNYS"]["logical_rows_hash"] = "f" * 64

    with pytest.raises(ContractSemanticError) as exc_info:
        validate_mdb_v3_replay(manifest, fixture)
    assert exc_info.value.code == expected_code


@pytest.mark.parametrize(
    ("tamper", "expected_code"),
    [
        ("available_after_cutoff", "V230_ELIGIBILITY_RECOMPUTE_MISMATCH"),
        ("holiday_marked_eligible", "V230_ELIGIBILITY_RECOMPUTE_MISMATCH"),
        ("selected_row_changed", "V230_ELIGIBILITY_RECOMPUTE_MISMATCH"),
    ],
)
def test_mdb_v3_eligibility_is_recomputed_not_self_certified(
    tamper: str,
    expected_code: str,
) -> None:
    manifest = tampered(_example("market-data-bundle-v3"))
    fixture = tampered(_load(REPLAY_FIXTURE_PATH))
    if tamper == "available_after_cutoff":
        fixture["session_windows"]["XNYS"][0]["open_timestamp"] = "2024-03-08T06:30:01Z"
    elif tamper == "holiday_marked_eligible":
        holiday = fixture["eligibility_mapping"][3]
        holiday.update(
            {
                "destination_session_label": "2024-07-04",
                "order_cutoff_timestamp": "2024-07-04T13:29:59Z",
                "destination_open_timestamp": "2024-07-04T13:30:00Z",
                "eligible": True,
                "reason": "eligible_available_by_cutoff",
            }
        )
    else:
        fixture["eligibility_mapping"][0]["source_row_id"] = "another-row"
    _reseal_v3_for_test(manifest, fixture)

    with pytest.raises(ContractSemanticError) as exc_info:
        validate_mdb_v3_replay(manifest, fixture)
    assert exc_info.value.code == expected_code


def test_mdb_v3_cutoff_boundary_is_inclusive_and_holiday_never_carries() -> None:
    fixture = _load(REPLAY_FIXTURE_PATH)
    cases = {case["case_id"]: case for case in fixture["cutoff_cases"]}

    assert cases["available_before"]["expected"] == "eligible"
    assert cases["available_equal"]["expected"] == "eligible"
    assert cases["available_after"]["expected"] == "reject_after_cutoff"
    holiday = fixture["eligibility_mapping"][3]
    assert holiday == {
        "feature_id": "reference_market_direction",
        "source_row_id": "ks11-20240704",
        "source_session_label": "2024-07-04",
        "destination_session_label": None,
        "order_cutoff_timestamp": None,
        "destination_open_timestamp": None,
        "selected_event_timestamp": "2024-07-04T06:30:00Z",
        "selected_available_timestamp": "2024-07-04T06:30:01Z",
        "eligible": False,
        "reason": "destination_session_missing",
    }


def test_mdb_v3_schema_requires_ordered_typed_eligibility_fields() -> None:
    schema = Draft202012Validator(_schema("market-data-bundle-v3"))
    manifest = _example("market-data-bundle-v3")
    schema.validate(manifest)

    invalid = tampered(manifest)
    del invalid["tables"]["eligibility_mapping"]["ordered_fields"][0]["semantic_role"]
    assert list(schema.iter_errors(invalid))

    invalid = tampered(manifest)
    invalid["tables"]["execution_rows"]["logical_rows_hash_algorithm"] = (
        "sha256-rfc8785-jcs"
    )
    assert list(schema.iter_errors(invalid))


def test_external_feature_schema_binds_source_kind_to_availability_model() -> None:
    schema = Draft202012Validator(_schema("external-feature-time-v1"))
    provider = _example("external-feature-time-v1")
    local_file = _load(
        EXAMPLE_ROOT / "external-feature-time-local-file-v1.example.json"
    )
    schema.validate(provider)
    schema.validate(local_file)
    assert provider["availability"]["lag_semantics"] == (
        "fixture_assumption_not_historical_provider_fact"
    )
    assert provider["availability"]["identity_component"] == "assumed_lag_pt1s"
    assert provider["alignment"]["destination_execution_stream_id"] == "execution_1d"
    assert provider["alignment"]["destination_calendar_id"] == "XNYS"
    assert provider["alignment"]["order_cutoff"]["timestamp_field"] == (
        "order_cutoff_timestamp"
    )

    invalid_local = tampered(provider)
    invalid_local["source"] = {
        "kind": "local_file",
        "path": "reference.csv",
        "event_time_column": "event_timestamp",
        "available_time_column": "available_timestamp",
    }
    assert list(schema.iter_errors(invalid_local))


def test_provider_authority_oracle_rejects_duplicate_ids_and_executable_aliases() -> (
    None
):
    authority = _example("provider-connector-authority-v1")
    validate_provider_authority(authority)

    duplicate = tampered(authority)
    duplicate["connectors"]["coinbase"]["connector_id"] = duplicate["connectors"][
        "binance"
    ]["connector_id"]
    with pytest.raises(ContractSemanticError, match="V230_CONNECTOR_ID_COLLISION"):
        validate_provider_authority(duplicate)

    executable_alias = tampered(authority)
    executable_alias["aliases"]["yf"]["executable"] = True
    with pytest.raises(ContractSemanticError, match="V230_ALIAS_EXECUTABLE_FORBIDDEN"):
        validate_provider_authority(executable_alias)


def test_canceled_lifecycle_oracle_requires_ownership_and_timestamp_order() -> None:
    lifecycle = _example("run-job-lifecycle-v1")
    validate_canceled_lifecycle(lifecycle)

    missing_proof = tampered(lifecycle)
    missing_proof["process"]["owner_token"] = ""
    assert list(
        Draft202012Validator(_schema("run-job-lifecycle-v1")).iter_errors(missing_proof)
    )
    with pytest.raises(
        ContractSemanticError, match="V230_CANCEL_OWNERSHIP_PROOF_MISSING"
    ):
        validate_canceled_lifecycle(missing_proof)

    reversed_time = tampered(lifecycle)
    reversed_time["cancellation"]["terminal_at"] = "2026-08-02T00:59:59Z"
    with pytest.raises(ContractSemanticError, match="V230_CANCEL_CHRONOLOGY_INVALID"):
        validate_canceled_lifecycle(reversed_time)


def test_candidate_contract_freezes_ordered_620_ids_decimal_scale_and_artifacts() -> (
    None
):
    contract = _example("candidate-evaluation-v1")
    candidates = validate_candidate_artifact_identity(contract)
    ids = [item["candidate_id"] for item in candidates]
    params = [item["resolved_params"] for item in candidates]

    assert (
        len(params)
        == len(set(json.dumps(item, sort_keys=True) for item in params))
        == 620
    )
    assert len(ids) == len(set(ids)) == 620
    assert stable_hash(ids) == (
        "7f252d57bb9c9029c01240fa7967af174990faa3e913b1314ba6147055f232ee"
    )
    assert candidates[0] == {
        "resolved_params": {"entry_drop_pct": "2.0", "hold_bars": "1"},
        "parameter_suffix": "entry_drop_pct_2p0_hold_bars_1",
        "candidate_id": (
            "btcusdt_binance_1m_drop_hold:parameter_matrix:"
            "entry_drop_pct_2p0_hold_bars_1"
        ),
    }
    assert candidates[309]["resolved_params"] == {
        "entry_drop_pct": "3.5",
        "hold_bars": "10",
    }
    assert candidates[-1]["resolved_params"] == {
        "entry_drop_pct": "5.0",
        "hold_bars": "20",
    }
    assert (
        canonical_decimal("2.0", step="0.1")
        == canonical_decimal("2.00", step="0.1")
        == "2.0"
    )
    assert python_candidate_suffix({"entry_drop_pct": 2.0, "hold_bars": 1}) == (
        "entry_drop_pct_2p0_hold_bars_1"
    )
    assert contract["identity"]["format"] == (
        "base_strategy_id:workflow_id:parameter_suffix"
    )
    wfa = contract["artifact_identity"]["wfa"]
    assert wfa["candidate_id_field"] == "candidate_id"
    assert wfa["window_backtest_id_field"] == "window_backtest_id"
    assert wfa["window_backtest_id_role"] == "execution_identity_only"
    assert wfa["candidate_identity_replacement"] == "forbidden"

    same_id = tampered(contract)
    same_id_sample = same_id["artifact_identity"]["wfa"]["identity_sample"]
    same_id_sample["window_backtest_id"] = same_id_sample["candidate_id"]
    with pytest.raises(ContractSemanticError, match="V230_WFA_WINDOW_IDENTITY_INVALID"):
        validate_candidate_artifact_identity(same_id)

    wrong_workflow = tampered(contract)
    wrong_sample = wrong_workflow["artifact_identity"]["wfa"]["identity_sample"]
    wrong_sample["candidate_id"] = wrong_sample["candidate_id"].replace(
        ":walk_forward_analysis:", ":parameter_matrix:"
    )
    wrong_sample["selector_candidate_id"] = wrong_sample["candidate_id"]
    with pytest.raises(
        ContractSemanticError, match="V230_WFA_CANDIDATE_WORKFLOW_INVALID"
    ):
        validate_candidate_artifact_identity(wrong_workflow)

    guessed = tampered(contract)
    guessed_sample = guessed["artifact_identity"]["wfa"]["identity_sample"]
    guessed_sample["selector_source"] = "window_backtest_id_guess"
    guessed_sample["selector_candidate_id"] = guessed_sample["window_backtest_id"]
    with pytest.raises(
        ContractSemanticError, match="V230_WFA_SELECTOR_GUESS_FORBIDDEN"
    ):
        validate_candidate_artifact_identity(guessed)

    mismatched_replay = tampered(contract)
    mismatched_replay["artifact_identity"]["full_replay"]["identity_sample"][
        "artifact_candidate_id"
    ] = candidates[1]["candidate_id"]
    with pytest.raises(
        ContractSemanticError, match="V230_FULL_REPLAY_IDENTITY_MISMATCH"
    ):
        validate_candidate_artifact_identity(mismatched_replay)

    zero_step = tampered(contract)
    zero_step["parameter_domains"]["entry_drop_pct"]["step"] = "0"
    schema_errors = list(
        Draft202012Validator(_schema("candidate-evaluation-v1")).iter_errors(zero_step)
    )
    assert schema_errors
    with pytest.raises(ContractSemanticError, match="V230_DECIMAL_STEP_NON_POSITIVE"):
        validate_candidate_artifact_identity(zero_step)

    set_domain = tampered(contract)
    set_domain["parameter_domains"]["hold_bars"] = {
        "type": "set",
        "values": ["1", "2", "3"],
        "canonical_scale_step": "1",
        "number_format": "exact_decimal",
        "normalization": "quantize_to_step_scale",
    }
    Draft202012Validator(_schema("candidate-evaluation-v1")).validate(set_domain)


def test_exact_decimal_range_uses_start_relative_grid_and_lossless_domain_scale() -> (
    None
):
    contract: dict[str, Any] = {
        "parameter_domains": {
            "offset": {
                "type": "range",
                "start": "2.05",
                "end": "2.25",
                "step": "0.1",
                "inclusive_end": True,
                "number_format": "exact_decimal",
                "normalization": "start_relative_grid_preserve_domain_scale",
                "grid_origin": "start",
                "canonical_scale": "max_start_end_step_lexical_scale",
            }
        },
        "identity": {
            "base_strategy_id": "offset_grid",
            "workflow_id": "parameter_matrix",
        },
    }

    schema_contract = tampered(_example("candidate-evaluation-v1"))
    schema_contract["parameter_domains"] = tampered(contract["parameter_domains"])
    schema_contract["expected_candidate_count"] = 3
    Draft202012Validator(_schema("candidate-evaluation-v1")).validate(schema_contract)

    candidates = expected_candidates(contract)
    assert [item["resolved_params"]["offset"] for item in candidates] == [
        "2.05",
        "2.15",
        "2.25",
    ]
    assert [item["parameter_suffix"] for item in candidates] == [
        "offset_2p05",
        "offset_2p15",
        "offset_2p25",
    ]

    unreachable = tampered(contract)
    unreachable["parameter_domains"]["offset"]["end"] = "2.26"
    schema_contract["parameter_domains"] = tampered(unreachable["parameter_domains"])
    Draft202012Validator(_schema("candidate-evaluation-v1")).validate(schema_contract)
    with pytest.raises(
        ContractSemanticError,
        match="V230_DECIMAL_INCLUSIVE_END_UNREACHABLE",
    ):
        expected_candidates(unreachable)


def test_reset_timer_fixture_uses_three_part_display_label() -> None:
    fixture = _load(
        REPO_ROOT
        / "tests"
        / "fixtures"
        / "v230"
        / "strategy-run-btcusdt-1m-computed-reset-timer.json"
    )
    assert len(fixture["platform"]["display_label"].split(" | ")) == 3


def test_provider_authority_declares_exactly_one_connector_without_fallback() -> None:
    authority = _example("provider-connector-authority-v1")

    assert authority["fallback_policy"] == "forbidden"
    assert authority["migration_policy"] == "atomic_cutover"
    assert set(authority["connectors"]) == {
        "binance",
        "coinbase",
        "yfinance",
        "futu",
        "ibkr",
        "csv",
        "parquet",
        "xlsx",
    }
    assert all(
        connector["executable_authority_count"] == 1
        for connector in authority["connectors"].values()
    )
    assert len(
        {connector["connector_id"] for connector in authority["connectors"].values()}
    ) == len(authority["connectors"])


def test_canceled_job_contract_rejects_status_only_finalization() -> None:
    payload = _example("run-job-lifecycle-v1")
    payload["process"]["exit_observed"] = False
    payload["resources"]["network_active"] = True
    payload["resources"]["capacity_held"] = True

    errors = list(
        Draft202012Validator(_schema("run-job-lifecycle-v1")).iter_errors(payload)
    )

    assert errors


def test_candidate_contract_locks_exact_620_and_summary_only_first_pass() -> None:
    contract = _example("candidate-evaluation-v1")

    entry = contract["parameter_domains"]["entry_drop_pct"]
    hold = contract["parameter_domains"]["hold_bars"]
    entry_count = (
        int((Decimal(entry["end"]) - Decimal(entry["start"])) / Decimal(entry["step"]))
        + 1
    )
    hold_count = (
        int((Decimal(hold["end"]) - Decimal(hold["start"])) / Decimal(hold["step"])) + 1
    )

    assert entry_count * hold_count == contract["expected_candidate_count"] == 620
    assert contract["first_pass"]["timeline_points_per_candidate"] == 0
    assert contract["retained_replay"] == {
        "limit": 10,
        "materialization": "full",
        "identity_policy": "exact_candidate_id",
    }
    assert contract["workflow_reuse"] == [
        "parameter_matrix",
        "walk_forward_analysis",
    ]


def test_external_feature_time_contract_locks_strict_cutoff_and_no_carry() -> None:
    contract = _example("external-feature-time-v1")

    assert contract["availability"]["event_time_field"] == "event_timestamp"
    assert contract["availability"]["available_time_field"] == "available_timestamp"
    assert contract["alignment"]["session_relation"] == "same_official_session_label"
    assert contract["alignment"]["carry_policy"] == "forbidden"
    assert contract["alignment"]["order_cutoff"] == {
        "model": "explicit_utc_timestamp_evidence",
        "timestamp_field": "order_cutoff_timestamp",
        "destination_open_field": "destination_open_timestamp",
        "comparison": "available_time <= order_cutoff < destination_session_open",
    }
    assert contract["alignment"]["close_action"] == (
        "pre_scheduled_destination_session_close"
    )
    assert contract["alignment"]["missing_destination_close"] == "fail_run"
    assert contract["validator_replay"]["policy"] == "non_circular_recompute"


def test_market_data_bundle_v3_is_replayed_by_the_public_bundle_validator() -> None:
    manifest = _example("market-data-bundle-v3")
    fixture = _load(REPLAY_FIXTURE_PATH)
    validate_mdb_v3_replay(manifest, fixture)
    replay_validator = getattr(
        market_data_bundle_module,
        "validate_market_data_bundle_v3_replay",
        None,
    )
    if not callable(replay_validator):
        raise AssertionError(
            "v3 manifest was accepted without the required replay validator"
        )
    report = replay_validator(manifest, REPLAY_PARQUET_ROOT, batch_rows=2)
    assert report["status"] == "pass"
    assert report["policy"] == "non_circular_recompute"
    assert report["peak_batch_rows"] <= 2


def test_provider_public_capability_exposes_connector_authority_and_preflight() -> None:
    capability = provider_timeframe_capability(_provider_spec("binance"))
    assert capability.get("connector") == {
        "source_kind": "provider",
        "connector_id": "binance_rust_v1",
        "language": "rust",
        "output_contract": "market_data_ingress_batch.v1",
        "transport_shape": "arrow_record_batch",
        "supported_scopes": ["execution", "reference"],
        "activation_state": "active",
        "executable_authority_count": 1,
    }
    assert capability.get("request_preflight") == {
        "connector_id": "binance_rust_v1",
        "requested_range": {
            "start": "2020-01-01T00:00:00Z",
            "end": "2026-08-01T00:00:00Z",
            "interval_boundary": "left_closed_right_open",
        },
        "estimated_rows": 3_461_760,
        "estimated_pages": 3_462,
        "estimated_requests": None,
        "pagination_kind": "pages",
        "estimate_kind": "exact",
        "estimate_basis": "crypto_24_7_duration",
        "size_policy": "explicit_user_visible",
    }


def test_scheduler_public_canceled_state_proves_process_and_resource_release() -> None:
    scheduler = AppBatchScheduler.__new__(AppBatchScheduler)
    scheduler.server_session_id = "phase0-session"
    scheduler._lock = threading.Lock()
    scheduler._batches = {"phase0-batch": _current_canceled_batch()}

    job = scheduler.get_batch("phase0-batch")["jobs"][0]

    assert job["status"] == "canceled"
    if "process" not in job and "resources" not in job:
        _expected_gap(
            "V230_GAP_CANCEL_PROOF_MISSING",
            "scheduler.public_job.canceled_proof",
            "canceled is visible without process/resource observation evidence",
        )
    assert job.get("process") == {"exit_observed": True}
    assert job.get("resources") == {
        "network_active": False,
        "capacity_held": False,
        "unsealed_temp_artifacts": 0,
    }


def test_shared_matrix_wfa_expander_produces_exact_620_decimal_candidates() -> None:
    candidates = expand_parameter_combinations(
        {
            "entry_drop_pct": {"type": "range", "start": 2.0, "end": 5.0, "step": 0.1},
            "hold_bars": {"type": "range", "start": 1, "end": 20, "step": 1},
        }
    )

    if candidates == []:
        _expected_gap(
            "V230_GAP_DECIMAL_620_EXPANSION_EMPTY",
            "matrix_wfa.parameter_expander",
            "exact decimal range expansion produced zero candidates",
        )
    assert len(candidates) == 620
    assert candidates[0] == {"entry_drop_pct": 2.0, "hold_bars": 1}
    assert candidates[-1] == {"entry_drop_pct": 5.0, "hold_bars": 20}


def test_reset_timer_executes_from_rust_computed_one_bar_return(tmp_path: Path) -> None:
    if not rust_core_available():
        pytest.skip("Rust core is unavailable")
    config_path = (
        REPO_ROOT
        / "tests"
        / "fixtures"
        / "v230"
        / "strategy-run-btcusdt-1m-computed-reset-timer.json"
    )
    normalized = normalize_strategy_run_config(
        _load(config_path),
        source_path=config_path,
    )
    # This execution-only fixture does not seal a reference stream. The test
    # covers reset-timer execution, so an undeclared benchmark must not leak
    # into its EngineRequest.
    normalized["data"].pop("benchmark", None)
    request = build_engine_request(normalized)
    runner = UnifiedBacktestRunnerBacktester()
    portfolio_config = runner._portfolio_config_from_normalized(normalized)
    portfolio_config["strategy_id"] = normalized["metadata"]["strategy_id"]
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config,
        raw_config=normalized,
    )
    market_data = _reset_timer_market_data()
    bundle = seal_execution_only_v3_bundle(
        market_data=market_data,
        engine_request=request,
        output_root=tmp_path / "bundle",
    )

    try:
        results, _exported, summary = runner._run_portfolio_variant_batch(
            variants=variants,
            market_data=market_data,
            market_data_bundle=bundle,
            engine_request=copy.deepcopy(request),
            export_config={"output_dir": str(tmp_path / "output")},
            run_id_base="phase0_reset_timer_computed_field",
            cache_dir=None,
            portfolio_config=portfolio_config,
        )
    except EngineServiceError as exc:
        if str(exc) != (
            "operation_failed: invalid MarketDataBundle: "
            "one_bar_return table is missing"
        ):
            raise
        _expected_gap(
            "V230_GAP_RESET_TIMER_COMPUTED_FIELD_MISSING",
            "rust_engine.market_data_bundle.computed_field",
            str(exc),
        )

    assert len(results) == 1
    assert summary["candidate_count"] == 1


def test_strategy_config_rejects_external_feature_without_available_time() -> None:
    config = _load(
        REPO_ROOT
        / "backtester"
        / "contracts"
        / "strategy"
        / "examples"
        / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    )
    config["data"]["external_features"] = [
        {
            "name": "reference_market_direction",
            "source": {
                "kind": "provider_bars",
                "provider_id": "yfinance",
                "symbol": "^KS11",
            },
            "field": "close",
        }
    ]

    try:
        validate_strategy_run_config(config)
    except StrategyRunConfigError as exc:
        if "available_time" not in str(exc).lower():
            raise
        return
    _expected_gap(
        "V230_GAP_EXTERNAL_AVAILABLE_TIME_ACCEPTED",
        "strategy_run.external_features.available_time",
        "external feature without available-time semantics was accepted",
    )


def test_expected_gap_type_cannot_swallow_other_assertion_or_runtime_failures() -> None:
    assert not issubclass(AssertionError, ExpectedPhaseGap)
    assert not issubclass(EngineServiceError, ExpectedPhaseGap)
    assert not issubclass(ValidationError, ExpectedPhaseGap)


def _provider_spec(provider: str) -> dict[str, Any]:
    return {
        "provider": provider,
        "symbols": ["BTCUSDT"],
        "start": "2020-01-01T00:00:00Z",
        "end": "2026-08-01T00:00:00Z",
        "adjustment_policy": "raw",
        "calendar_id": "CRYPTO_24_7",
        "timezone": "UTC",
        "session_model": {
            "calendar_id": "CRYPTO_24_7",
            "timezone": "UTC",
            "session_scope": "24x7",
        },
        "execution_stream": {
            "stream_id": "execution_1m",
            "role": "execution",
            "source": {"kind": "external", "provider_id": provider},
            "session_scope": "24x7",
            "row_key_kind": "event_timestamp",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "minute",
                "price_type": "last",
                "alignment": "session_open",
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
                "external_execution_sequence_column": "external_execution_sequence",
                "bar_open_time_column": "bar_open_timestamp",
                "bar_close_time_column": "bar_close_timestamp",
                "available_time_column": "available_timestamp",
                "session_label_column": "session_label",
            },
            "timeline_table": "execution_timeline",
            "ohlcv_tables": {
                "open": "open",
                "high": "high",
                "low": "low",
                "close": "close",
                "volume": "volume",
            },
        },
    }


def _current_canceled_batch() -> dict[str, Any]:
    timestamp = "2026-08-02T01:00:00+00:00"
    return {
        "batch_id": "phase0-batch",
        "module": "autorunner",
        "status": "canceled",
        "created_at": timestamp,
        "updated_at": timestamp,
        "completed_at": timestamp,
        "events": [],
        "jobs": [
            {
                "job_id": "phase0-job",
                "module": "autorunner",
                "label": "phase0.json",
                "status": "canceled",
                "stage": "canceled",
                "stage_message": "Canceled after stop request timeout (5s)",
                "weight": 1,
                "run_id": None,
                "created_at": timestamp,
                "started_at": timestamp,
                "updated_at": timestamp,
                "stage_started_at": timestamp,
                "stage_durations": {},
                "completed_at": timestamp,
                "error": None,
                "cancel_requested": True,
                "cancel_requested_at": timestamp,
                "process": {"exit_observed": True},
                "resources": {
                    "network_active": False,
                    "capacity_held": False,
                    "unsealed_temp_artifacts": 0,
                },
                "logs": [],
                "result_refs": {},
            }
        ],
    }


def _reset_timer_market_data() -> dict[str, pd.DataFrame]:
    times = pd.date_range("2024-01-01T00:01:00Z", periods=20, freq="min")
    close = pd.DataFrame(
        {"BTCUSDT": [100.0, 97.0] + [98.0 + index for index in range(18)]},
        index=times,
    )
    open_frame = close.shift(1).fillna(close.iloc[0])
    high_values = pd.concat([open_frame["BTCUSDT"], close["BTCUSDT"]], axis=1).max(
        axis=1
    )
    low_values = pd.concat([open_frame["BTCUSDT"], close["BTCUSDT"]], axis=1).min(
        axis=1
    )
    frames = {
        "open": open_frame,
        "high": pd.DataFrame({"BTCUSDT": high_values * 1.001}, index=times),
        "low": pd.DataFrame({"BTCUSDT": low_values * 0.999}, index=times),
        "close": close,
        "volume": pd.DataFrame(1_000.0, index=times, columns=close.columns),
    }
    return frames
