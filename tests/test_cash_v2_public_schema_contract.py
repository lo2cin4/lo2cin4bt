from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator
from referencing import Registry, Resource


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME = REPO_ROOT / "backtester" / "contracts" / "runtime"


def _load(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _validator(name: str) -> Draft202012Validator:
    schema = _load(RUNTIME / name)
    bar_schema = _load(RUNTIME / "bar-time-contract-v1.schema.json")
    feature_schema = _load(RUNTIME / "external-feature-time-v1.schema.json")
    registry = (
        Registry()
        .with_resource(
            bar_schema["$id"], Resource.from_contents(bar_schema)
        )
        .with_resource(
            "https://lo2cin4bt/contracts/runtime/bar-time-contract-v1.schema.json",
            Resource.from_contents(bar_schema),
        )
        .with_resource(
            feature_schema["$id"], Resource.from_contents(feature_schema)
        )
        .with_resource(
            "https://lo2cin4bt/contracts/runtime/external-feature-time-v1.schema.json",
            Resource.from_contents(feature_schema),
        )
    )
    return Draft202012Validator(schema, registry=registry)


def _cash_capability(version: str) -> dict[str, Any]:
    capability: dict[str, Any] = {
        "schema_version": version,
        "model": "cash_spot_quantity",
        "account_scope": "cash",
        "position_scope": "long_only_netting",
        "settlement_scope": "single_currency",
        "base_currency": "USD",
        "order_type": "market",
        "time_in_force": "ioc",
        "price_basis": "raw_tradable",
        "price_scale": 2,
        "quantity_scale": 0,
        "money_scale": 2,
        "price_increment": 1,
        "quantity_increment": 1,
        "money_increment": 1,
        "rounding": "round_half_even",
        "sizing_rounding": "floor_to_quantity_increment",
        "fee_model": {
            "kind": "fixed_plus_notional_bps",
            "fixed_fee_atoms": "0",
            "notional_bps": 0,
            "fee_currency": "USD",
        },
        "slippage_model": {"kind": "basis_points", "bps": 0},
        "settlement_currency_source": {
            "provider": "market-data",
            "connector": "sealed-currency-v1",
            "canonical_source_id": "instrument_currency",
            "instrument": "SNDK",
            "currency_field": "settlement_currency",
            "source_identity": "resolver:synthetic:SNDK:USD",
        },
        "raw_price_source": {
            "basis": "raw_tradable",
            "instrument_price_field": "close",
            "execution_price_field": "open",
            "provider": "market-data",
            "connector": "synthetic-open-quote-v1",
            "canonical_source_id": "cash_open_quote_evidence",
            "source_identity": "provider:synthetic:SNDK:open-quote",
            "corporate_action_policy": "reject_if_unresolved",
        },
        "capacity_policy": {
            "kind": "prior_completed_bar",
            "quantity_field": "volume",
            "completed_at_field": "close_timestamp",
            "source_id_field": "source_id",
            "identity_field": "source_identity",
            "max_fills_per_order": 1,
        },
    }
    if version == "cash_quantity_execution.v2":
        capability["execution_timing"] = {
            "mode": "strict_next_execution_open_quote"
        }
    return capability


def _engine_request() -> dict[str, Any]:
    fixture = _load(
        RUNTIME / "examples" / "engine-request-profile-fixtures-v2.json"
    )
    request = copy.deepcopy(fixture["requests"][0])
    request["simulation"]["cash_quantity_capability"] = _cash_capability(
        "cash_quantity_execution.v1"
    )
    return request


def _quote_table() -> dict[str, Any]:
    fields = [
        ("quote_row_id", "utf8", "quote_row_identity"),
        ("execution_source_row_id", "utf8", "execution_row_identity"),
        ("stream_id", "utf8", "execution_stream_identity"),
        ("symbol", "utf8", "instrument_identity"),
        ("instrument_id", "utf8", "instrument_identity"),
        ("session_label", "utf8", "session_identity"),
        ("quote_event_timestamp", "timestamp_ns_utc", "quote_event_time"),
        ("quote_available_timestamp", "timestamp_ns_utc", "quote_available_time"),
        ("external_execution_sequence", "int64", "execution_event_sequence"),
        ("raw_price_atoms", "utf8", "raw_tradable_price_atoms"),
        ("price_scale", "int64", "price_scale"),
        ("price_increment", "int64", "price_increment"),
        ("price_field", "utf8", "raw_price_field"),
        ("raw_price_source_identity", "utf8", "raw_price_source"),
        ("price_basis", "utf8", "price_basis"),
        ("corporate_action_status", "utf8", "corporate_action_status"),
    ]
    return {
        "table_id": "cash_open_quote_evidence",
        "role": "cash_open_quote_evidence_v1",
        "transport": "parquet",
        "path": "tables/cash_open_quote_evidence.parquet",
        "row_count": 1,
        "ordered_fields": [
            {
                "name": name,
                "arrow_type": arrow_type,
                "nullable": False,
                "semantic_role": semantic_role,
            }
            for name, arrow_type, semantic_role in fields
        ],
        "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
        "logical_rows_hash": "0" * 64,
    }


def _cash_evidence_table() -> dict[str, Any]:
    return {
        "table_id": "cash_execution_evidence",
        "role": "cash_execution_evidence",
        "transport": "parquet",
        "path": "tables/cash_execution_evidence.parquet",
        "row_count": 1,
        "ordered_fields": [
            {
                "name": "source_row_id",
                "arrow_type": "utf8",
                "nullable": False,
                "semantic_role": "execution_row_identity",
            }
        ],
        "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
        "logical_rows_hash": "0" * 64,
    }


def _quote_descriptor() -> dict[str, Any]:
    return {
        "artifact_root": "/connector-owned/quotes-001",
        "artifact_relative_path": "cash_open_quote_evidence.parquet",
        "content_hash": "0" * 64,
        "capability": {
            "ownership_token": "synthetic-open-quotes",
            "allocator_root": "/connector-owned/quotes-001",
            "artifact_relative_path": "cash_open_quote_evidence.parquet",
            "expected_hash": "0" * 64,
        },
        "metadata_accounting": {
            "reserved_rows": 1,
            "reserved_encoded_bytes": 4096,
            "reservation_phase": "before_python_materialization",
        },
        "provider_id": "synthetic-fixture",
        "connector_id": "synthetic-open-quote-v1",
        "source_identity": {
            "kind": "synthetic_open_quote",
            "id": "synthetic-SNDK-2024-07-03",
        },
        "session_windows": [{"session_label": "2024-07-03"}],
        "calendar_rules_version": "fixture-v1",
    }


def test_engine_request_cash_capability_preserves_v1_and_requires_closed_v2_timing() -> None:
    validator = _validator("engine-request-v2.schema.json")
    base = _engine_request()

    v1 = copy.deepcopy(base)
    v1["simulation"]["cash_quantity_capability"] = _cash_capability(
        "cash_quantity_execution.v1"
    )
    assert list(validator.iter_errors(v1)) == []

    v1_with_timing = copy.deepcopy(v1)
    v1_with_timing["simulation"]["cash_quantity_capability"]["execution_timing"] = {
        "mode": "strict_next_execution_open_quote"
    }
    assert list(validator.iter_errors(v1_with_timing))

    v2 = copy.deepcopy(base)
    v2["simulation"]["cash_quantity_capability"] = _cash_capability(
        "cash_quantity_execution.v2"
    )
    assert list(validator.iter_errors(v2)) == []

    for invalid_timing in (
        None,
        {},
        {"mode": "other"},
        {"mode": "strict_next_execution_open_quote", "fallback": "open"},
    ):
        invalid = copy.deepcopy(v2)
        invalid["simulation"]["cash_quantity_capability"][
            "execution_timing"
        ] = invalid_timing
        assert list(validator.iter_errors(invalid)), invalid_timing

    missing_timing = copy.deepcopy(v2)
    del missing_timing["simulation"]["cash_quantity_capability"]["execution_timing"]
    assert list(validator.iter_errors(missing_timing))


def test_bundle_schema_accepts_optional_quote_table_with_rust_role_and_ordered_fields() -> None:
    validator = _validator("market-data-bundle-v3.schema.json")
    manifest = _load(RUNTIME / "examples" / "market-data-bundle-v3.example.json")
    assert list(validator.iter_errors(manifest)) == []

    with_quote = copy.deepcopy(manifest)
    with_quote["tables"]["cash_execution_evidence"] = _cash_evidence_table()
    with_quote["tables"]["cash_open_quote_evidence"] = _quote_table()
    assert list(validator.iter_errors(with_quote)) == []

    quote_without_cash_evidence = copy.deepcopy(manifest)
    quote_without_cash_evidence["tables"]["cash_open_quote_evidence"] = _quote_table()
    assert list(validator.iter_errors(quote_without_cash_evidence))

    null_quote = copy.deepcopy(with_quote)
    null_quote["tables"]["cash_open_quote_evidence"] = None
    assert list(validator.iter_errors(null_quote))

    wrong_role = copy.deepcopy(with_quote)
    wrong_role["tables"]["cash_open_quote_evidence"]["role"] = "cash_open_quote"
    assert list(validator.iter_errors(wrong_role))

    empty_quote = copy.deepcopy(with_quote)
    empty_quote["tables"]["cash_open_quote_evidence"]["row_count"] = 0
    assert list(validator.iter_errors(empty_quote))


def test_atomic_handoff_schema_accepts_optional_non_null_quote_descriptor() -> None:
    schema = _load(
        RUNTIME / "market-data-loader-v3-reference-handoff-v1.schema.json"
    )
    atomic_payload_schema = {
        "$schema": schema["$schema"],
        "$id": schema["$id"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/atomicSealPayload",
    }
    validator = Draft202012Validator(atomic_payload_schema)
    handoff = _load(
        RUNTIME
        / "examples"
        / "market-data-loader-v3-reference-handoff-v1.example.json"
    )
    payload = {
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": handoff["happy_path"]["execution_artifact"],
        "reference_artifacts": [],
        "aggregate_metadata": handoff["happy_path"]["aggregate_metadata"],
    }
    assert list(validator.iter_errors(payload)) == []

    with_quote = copy.deepcopy(payload)
    with_quote["cash_open_quote_artifact"] = _quote_descriptor()
    assert list(validator.iter_errors(with_quote)) == []

    null_quote = copy.deepcopy(with_quote)
    null_quote["cash_open_quote_artifact"] = None
    assert list(validator.iter_errors(null_quote))

    unknown_quote_field = copy.deepcopy(with_quote)
    unknown_quote_field["cash_open_quote_artifact"]["unspecified_fallback"] = True
    assert list(validator.iter_errors(unknown_quote_field))
