"""Phase 0 expected-contract oracle; never imported by product runtime."""

from __future__ import annotations

import hashlib
import itertools
import json
import struct
import unicodedata
from copy import deepcopy
from collections import Counter
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from math import isfinite
from typing import Any, Mapping, Sequence


class ContractSemanticError(ValueError):
    def __init__(self, code: str, node: str, message: str) -> None:
        self.code = code
        self.node = node
        super().__init__(f"{code} [{node}] {message}")


def stable_hash(value: Any) -> str:
    encoded = json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _timestamp(value: str, *, code: str, node: str) -> datetime:
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except (AttributeError, ValueError) as exc:
        raise ContractSemanticError(code, node, "invalid UTC timestamp") from exc


def validate_provider_authority(payload: Mapping[str, Any]) -> None:
    connectors = dict(payload.get("connectors") or {})
    expected = {
        "binance",
        "coinbase",
        "yfinance",
        "futu",
        "ibkr",
        "csv",
        "parquet",
        "xlsx",
    }
    if set(connectors) != expected:
        raise ContractSemanticError(
            "V230_PROVIDER_AUTHORITY_SET",
            "provider_authority.connectors",
            "provider/file-source authority set must match exactly",
        )
    ids = [str(item.get("connector_id") or "") for item in connectors.values()]
    if len(ids) != len(set(ids)):
        raise ContractSemanticError(
            "V230_CONNECTOR_ID_COLLISION",
            "provider_authority.connectors.*.connector_id",
            "connector_id must be globally unique",
        )
    if any(item.get("executable_authority_count") != 1 for item in connectors.values()):
        raise ContractSemanticError(
            "V230_PROVIDER_AUTHORITY_COUNT",
            "provider_authority.connectors.*.executable_authority_count",
            "each provider must have exactly one executable authority",
        )
    role = payload.get("registry_role")
    expected_state = {"active_runtime": "active", "target_blueprint": "target"}.get(
        role
    )
    expected_bundle = {
        "active_runtime": "market_data_bundle.v3",
        "target_blueprint": "market_data_bundle.v3",
    }.get(role)
    if expected_state is None or payload.get("bundle_contract") != expected_bundle:
        raise ContractSemanticError(
            "V230_PROVIDER_AUTHORITY_ROLE_INVALID",
            "provider_authority.registry_role",
            "registry role must bind its bundle contract",
        )
    if any(
        item.get("activation_state") != expected_state for item in connectors.values()
    ):
        raise ContractSemanticError(
            "V230_PROVIDER_ACTIVATION_STATE_INVALID",
            "provider_authority.connectors.*.activation_state",
            "connector state must match registry role",
        )
    for source_id, connector in connectors.items():
        expected_source_kind = (
            "file_source" if source_id in {"csv", "parquet", "xlsx"} else "provider"
        )
        if connector.get("source_kind") != expected_source_kind:
            raise ContractSemanticError(
                "V230_PROVIDER_SOURCE_KIND_INVALID",
                f"provider_authority.connectors.{source_id}.source_kind",
                "connector source kind does not match canonical identity",
            )
        expected_scopes = (
            ["execution", "reference"]
            if expected_source_kind == "file_source"
            or payload.get("bundle_contract") == "market_data_bundle.v3"
            else ["execution"]
        )
        if connector.get("supported_scopes") != expected_scopes:
            raise ContractSemanticError(
                "V230_PROVIDER_SCOPE_INVALID",
                f"provider_authority.connectors.{source_id}.supported_scopes",
                "connector scopes do not match its runtime role",
            )
        output_contract = connector.get("output_contract")
        transport_shape = connector.get("transport_shape")
        if output_contract is None and transport_shape not in {
            "python_dict_of_wide_dataframes",
            "python_reference_dataframe",
        }:
            raise ContractSemanticError(
                "V230_PROVIDER_TRANSPORT_SHAPE_INVALID",
                f"provider_authority.connectors.{source_id}.transport_shape",
                "internal output requires an explicit internal transport shape",
            )
        if (
            output_contract == "market_data_ingress_batch.v1"
            and transport_shape != "arrow_record_batch"
        ):
            raise ContractSemanticError(
                "V230_PROVIDER_TRANSPORT_SHAPE_INVALID",
                f"provider_authority.connectors.{source_id}.transport_shape",
                "ingress v1 requires Arrow record batches",
            )
        if (
            role == "active_runtime"
            and payload.get("bundle_contract") == "market_data_bundle.v3"
            and output_contract != "market_data_ingress_batch.v1"
        ):
            raise ContractSemanticError(
                "V230_PROVIDER_ACTIVE_V3_INGRESS_REQUIRED",
                f"provider_authority.connectors.{source_id}.output_contract",
                "active v3 connectors must emit ingress v1",
            )
    for alias, binding in dict(payload.get("aliases") or {}).items():
        if alias in connectors:
            raise ContractSemanticError(
                "V230_ALIAS_SHADOWS_PROVIDER",
                f"provider_authority.aliases.{alias}",
                "alias must not shadow a canonical provider_id",
            )
        canonical_source_id = binding.get("canonical_source_id")
        if canonical_source_id not in connectors:
            raise ContractSemanticError(
                "V230_ALIAS_UNKNOWN_PROVIDER",
                f"provider_authority.aliases.{alias}",
                "alias must resolve to a canonical source identity",
            )
        if binding.get("source_kind") != connectors[canonical_source_id].get(
            "source_kind"
        ):
            raise ContractSemanticError(
                "V230_ALIAS_SOURCE_KIND_MISMATCH",
                f"provider_authority.aliases.{alias}",
                "alias source kind must match its canonical connector",
            )
        if (
            binding.get("executable") is not False
            or binding.get("connector_id") is not None
        ):
            raise ContractSemanticError(
                "V230_ALIAS_EXECUTABLE_FORBIDDEN",
                f"provider_authority.aliases.{alias}",
                "aliases normalize identity only and cannot execute",
            )


def validate_canceled_lifecycle(payload: Mapping[str, Any]) -> None:
    if payload.get("state") != "canceled":
        return
    process = dict(payload.get("process") or {})
    resources = dict(payload.get("resources") or {})
    cancellation = dict(payload.get("cancellation") or {})
    proof_fields = {
        "process.owner_token": process.get("owner_token"),
        "process.exit_event_id": process.get("exit_event_id"),
        "resources.network_stop_event_id": resources.get("network_stop_event_id"),
        "resources.capacity_release_event_id": resources.get(
            "capacity_release_event_id"
        ),
        "resources.cleanup_event_id": resources.get("cleanup_event_id"),
    }
    missing = [
        name for name, value in proof_fields.items() if not str(value or "").strip()
    ]
    if missing:
        raise ContractSemanticError(
            "V230_CANCEL_OWNERSHIP_PROOF_MISSING",
            "run_job_lifecycle.canceled.proof",
            ", ".join(missing),
        )
    ordered_fields = [
        ("cancellation.requested_at", cancellation.get("requested_at")),
        ("cancellation.acknowledged_at", cancellation.get("acknowledged_at")),
        ("process.exit_observed_at", process.get("exit_observed_at")),
        (
            "resources.network_stop_observed_at",
            resources.get("network_stop_observed_at"),
        ),
        (
            "resources.capacity_release_observed_at",
            resources.get("capacity_release_observed_at"),
        ),
        ("resources.cleanup_observed_at", resources.get("cleanup_observed_at")),
        ("cancellation.terminal_at", cancellation.get("terminal_at")),
    ]
    parsed = [
        _timestamp(str(value), code="V230_CANCEL_TIMESTAMP_INVALID", node=node)
        for node, value in ordered_fields
    ]
    if parsed != sorted(parsed):
        raise ContractSemanticError(
            "V230_CANCEL_CHRONOLOGY_INVALID",
            "run_job_lifecycle.cancellation",
            "requested <= acknowledged <= exit <= network <= capacity <= cleanup <= terminal",
        )


def _decimal_scale(value: str) -> int:
    exponent = Decimal(value).as_tuple().exponent
    if not isinstance(exponent, int):
        raise ContractSemanticError(
            "V230_DECIMAL_NOT_FINITE",
            "candidate_evaluation.parameter_domains",
            "decimal domain values must be finite",
        )
    return max(0, -exponent)


def canonical_decimal(
    value: str | int | float | Decimal,
    *,
    step: str,
    origin: str | int | float | Decimal = "0",
    scale: int | None = None,
) -> str:
    try:
        decimal_value = Decimal(str(value))
        decimal_step = Decimal(step)
        decimal_origin = Decimal(str(origin))
    except InvalidOperation as exc:
        raise ContractSemanticError(
            "V230_DECIMAL_NOT_FINITE",
            "candidate_evaluation.parameter_domains",
            "decimal domain values must be finite",
        ) from exc
    if not all(
        item.is_finite() for item in (decimal_value, decimal_step, decimal_origin)
    ):
        raise ContractSemanticError(
            "V230_DECIMAL_NOT_FINITE",
            "candidate_evaluation.parameter_domains",
            "decimal domain values must be finite",
        )
    if decimal_step <= 0:
        raise ContractSemanticError(
            "V230_DECIMAL_STEP_NON_POSITIVE",
            "candidate_evaluation.parameter_domains.*.step",
            "step must be greater than zero",
        )
    units = (decimal_value - decimal_origin) / decimal_step
    if units != units.to_integral_value():
        raise ContractSemanticError(
            "V230_DECIMAL_OFF_GRID",
            "candidate_evaluation.resolved_params",
            "value must be aligned to the start-relative domain step",
        )
    canonical_scale = _decimal_scale(step) if scale is None else scale
    return f"{decimal_value:.{canonical_scale}f}"


def _domain_values(domain: Mapping[str, Any]) -> list[str]:
    if domain.get("type") == "set":
        canonical_step = str(domain["canonical_scale_step"])
        return [
            canonical_decimal(value, step=canonical_step) for value in domain["values"]
        ]
    start = Decimal(str(domain["start"]))
    end = Decimal(str(domain["end"]))
    range_step = Decimal(str(domain["step"]))
    if range_step <= 0:
        raise ContractSemanticError(
            "V230_DECIMAL_STEP_NON_POSITIVE",
            "candidate_evaluation.parameter_domains.*.step",
            "step must be greater than zero",
        )
    if domain.get("inclusive_end") is not True:
        raise ContractSemanticError(
            "V230_DECIMAL_END_NOT_INCLUSIVE",
            "candidate_evaluation.parameter_domains.*.inclusive_end",
            "range end must be inclusive",
        )
    if end < start:
        raise ContractSemanticError(
            "V230_DECIMAL_RANGE_REVERSED",
            "candidate_evaluation.parameter_domains.*.end",
            "range end must not be less than start",
        )
    units = (end - start) / range_step
    if units != units.to_integral_value():
        raise ContractSemanticError(
            "V230_DECIMAL_INCLUSIVE_END_UNREACHABLE",
            "candidate_evaluation.parameter_domains.*.end",
            "inclusive end must equal start + n * step for an integer n",
        )
    count = int(units) + 1
    domain_scale = max(
        _decimal_scale(str(domain["start"])),
        _decimal_scale(str(domain["end"])),
        _decimal_scale(str(domain["step"])),
    )
    return [
        canonical_decimal(
            start + range_step * index,
            step=str(domain["step"]),
            origin=start,
            scale=domain_scale,
        )
        for index in range(count)
    ]


def _slug(value: str) -> str:
    return value.replace("-", "m").replace(".", "p")


def expected_candidates(contract: Mapping[str, Any]) -> list[dict[str, Any]]:
    domains = dict(contract["parameter_domains"])
    names = sorted(domains)
    values = [_domain_values(domains[name]) for name in names]
    base = contract["identity"]["base_strategy_id"]
    workflow = contract["identity"]["workflow_id"]
    results: list[dict[str, Any]] = []
    for combination in itertools.product(*values):
        params = dict(zip(names, combination, strict=True))
        suffix = "_".join(f"{name}_{_slug(value)}" for name, value in params.items())
        results.append(
            {
                "resolved_params": params,
                "parameter_suffix": suffix,
                "candidate_id": f"{base}:{workflow}:{suffix}",
            }
        )
    return results


def validate_candidate_artifact_identity(
    contract: Mapping[str, Any],
) -> list[dict[str, Any]]:
    candidates = expected_candidates(contract)
    ids = [item["candidate_id"] for item in candidates]
    if len(ids) != contract["expected_candidate_count"] or len(ids) != len(set(ids)):
        raise ContractSemanticError(
            "V230_CANDIDATE_SET_INVALID",
            "candidate_evaluation.first_pass",
            "ordered candidate IDs must be complete and unique",
        )
    artifact = contract["artifact_identity"]
    if artifact["first_pass"]["candidate_count"] != len(ids):
        raise ContractSemanticError(
            "V230_FIRST_PASS_INCOMPLETE",
            "candidate_evaluation.artifact_identity.first_pass",
            "first-pass summary must cover the full candidate set",
        )
    top = artifact["retained_top10"]["candidate_ids"]
    if len(top) != 10 or len(top) != len(set(top)) or not set(top).issubset(ids):
        raise ContractSemanticError(
            "V230_TOP10_NOT_EXACT_SUBSET",
            "candidate_evaluation.artifact_identity.retained_top10",
            "top-10 IDs must be a unique subset of first-pass IDs",
        )
    if (
        artifact["full_replay"]["candidate_id_match"]
        != "request_equals_artifact_exactly"
    ):
        raise ContractSemanticError(
            "V230_REPLAY_IDENTITY_FALLBACK",
            "candidate_evaluation.artifact_identity.full_replay",
            "full replay must use the exact requested candidate_id",
        )
    replay_sample = artifact["full_replay"]["identity_sample"]
    replay_ids = {
        replay_sample["request_candidate_id"],
        replay_sample["summary_candidate_id"],
        replay_sample["artifact_candidate_id"],
    }
    if len(replay_ids) != 1 or not replay_ids.issubset(ids):
        raise ContractSemanticError(
            "V230_FULL_REPLAY_IDENTITY_MISMATCH",
            "candidate_evaluation.artifact_identity.full_replay.identity_sample",
            "request, first-pass summary and full artifact must use one exact candidate_id",
        )
    wfa = artifact["wfa"]
    if wfa["candidate_id_field"] == wfa["window_backtest_id_field"]:
        raise ContractSemanticError(
            "V230_WFA_IDENTITY_COLLAPSE",
            "candidate_evaluation.artifact_identity.wfa",
            "candidate_id and window_backtest_id must remain separate",
        )
    sample = wfa["identity_sample"]
    candidate_id = str(sample.get("candidate_id") or "")
    parts = candidate_id.split(":")
    if len(parts) != 3 or parts[1] != "walk_forward_analysis":
        raise ContractSemanticError(
            "V230_WFA_CANDIDATE_WORKFLOW_INVALID",
            "candidate_evaluation.artifact_identity.wfa.identity_sample.candidate_id",
            "WFA candidate_id must retain the canonical walk_forward_analysis workflow segment",
        )
    window_backtest_id = str(sample.get("window_backtest_id") or "").strip()
    if not window_backtest_id or window_backtest_id == candidate_id:
        raise ContractSemanticError(
            "V230_WFA_WINDOW_IDENTITY_INVALID",
            "candidate_evaluation.artifact_identity.wfa.identity_sample.window_backtest_id",
            "window execution identity must be non-empty and distinct from candidate_id",
        )
    if (
        sample.get("selector_source") != "explicit_candidate_id"
        or sample.get("selector_candidate_id") != candidate_id
    ):
        raise ContractSemanticError(
            "V230_WFA_SELECTOR_GUESS_FORBIDDEN",
            "candidate_evaluation.artifact_identity.wfa.identity_sample.selector",
            "artifact selection must use the explicit candidate_id, never window identity or ordering",
        )
    if artifact["selector_fallback_policy"] != "forbidden":
        raise ContractSemanticError(
            "V230_ARTIFACT_SELECTOR_FALLBACK",
            "candidate_evaluation.artifact_identity",
            "selector fallback and ordering guesses are forbidden",
        )
    return candidates


def _section(fixture: Mapping[str, Any], name: str) -> Any:
    if name.startswith("session_windows."):
        return fixture["session_windows"][name.split(".", 1)[1]]
    if name.startswith("reference_rows."):
        return fixture["reference_rows"][name.split(".", 1)[1]]
    if name.startswith("reference_metadata."):
        return fixture["reference_metadata"][name.split(".", 1)[1]]
    return fixture[name]


def _validate_table_metadata(
    table: Mapping[str, Any],
    rows: list[Mapping[str, Any]],
    *,
    node: str,
) -> None:
    if table.get("row_count") != len(rows):
        raise ContractSemanticError(
            "V230_TABLE_ROW_COUNT_MISMATCH",
            f"{node}.row_count",
            "manifest row_count must equal the exact number of fixture rows",
        )
    declared = set(table.get("columns") or [])
    actual = {column for row in rows for column in row}
    if declared != actual:
        raise ContractSemanticError(
            "V230_TABLE_COLUMNS_MISMATCH",
            f"{node}.columns",
            "manifest columns must equal the exact union of fixture row keys",
        )


def _iso_seconds(value: Any, *, node: str) -> Decimal:
    text = str(value or "")
    if not text.startswith("PT") or not text.endswith("S"):
        raise ContractSemanticError(
            "V230_REFERENCE_AVAILABILITY_LAG_INVALID",
            node,
            "availability lag must be an ISO PT seconds duration",
        )
    try:
        seconds = Decimal(text[2:-1])
    except InvalidOperation as exc:
        raise ContractSemanticError(
            "V230_REFERENCE_AVAILABILITY_LAG_INVALID",
            node,
            "availability lag must use exact decimal seconds",
        ) from exc
    if not seconds.is_finite() or seconds < 0:
        raise ContractSemanticError(
            "V230_REFERENCE_AVAILABILITY_LAG_INVALID",
            node,
            "availability lag must be finite and non-negative",
        )
    return seconds


def _elapsed_seconds(start: datetime, end: datetime) -> Decimal:
    delta = end - start
    return Decimal(delta.days * 86_400 + delta.seconds) + Decimal(
        delta.microseconds
    ) / Decimal(1_000_000)


def validate_reference_availability_rows(
    metadata: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
) -> None:
    source = metadata.get("source") or {}
    availability = metadata.get("availability") or {}
    event_field = str(availability.get("event_time_field") or "")
    available_field = str(availability.get("available_time_field") or "")
    if not event_field or not available_field:
        raise ContractSemanticError(
            "V230_REFERENCE_AVAILABILITY_FIELDS_INVALID",
            "reference_metadata.availability",
            "event and available timestamp fields must be explicit",
        )
    if source.get("kind") == "local_file":
        if (
            availability.get("model") != "explicit_column"
            or source.get("event_time_column") != event_field
            or source.get("available_time_column") != available_field
        ):
            raise ContractSemanticError(
                "V230_REFERENCE_AVAILABILITY_FIELDS_INVALID",
                "reference_metadata.availability",
                "local-file availability must bind its explicit event and available columns",
            )
        declared_lag: Decimal | None = None
    elif source.get("kind") == "provider_bars":
        if availability.get("model") not in {
            "provider_session_close_plus_assumed_lag",
            "provider_bar_close_plus_assumed_lag",
        }:
            raise ContractSemanticError(
                "V230_REFERENCE_AVAILABILITY_METADATA_MISMATCH",
                "reference_metadata.availability.model",
                "provider rows require a declared provider session-close or bar-close lag model",
            )
        declared_lag = _iso_seconds(
            availability.get("lag"),
            node="reference_metadata.availability.lag",
        )
    else:
        raise ContractSemanticError(
            "V230_REFERENCE_SOURCE_METADATA_MISMATCH",
            "reference_metadata.source.kind",
            "reference source kind must be provider_bars or local_file",
        )
    for row in rows:
        if event_field not in row or available_field not in row:
            raise ContractSemanticError(
                "V230_REFERENCE_AVAILABILITY_FIELDS_INVALID",
                "reference_rows.availability",
                "every reference row must contain the declared timestamp columns",
            )
        event = _timestamp(
            str(row[event_field]),
            code="V230_REFERENCE_EVENT_TIME_INVALID",
            node=f"reference_rows.{event_field}",
        )
        available = _timestamp(
            str(row[available_field]),
            code="V230_AVAILABLE_TIME_INVALID",
            node=f"reference_rows.{available_field}",
        )
        if event > available:
            raise ContractSemanticError(
                "V230_REFERENCE_AVAILABILITY_PRECEDES_EVENT",
                f"reference_rows.{available_field}",
                "reference available timestamp cannot precede its event timestamp",
            )
        if (
            declared_lag is not None
            and _elapsed_seconds(event, available) != declared_lag
        ):
            raise ContractSemanticError(
                "V230_REFERENCE_AVAILABILITY_LAG_MISMATCH",
                f"reference_rows.{available_field}",
                "provider available timestamp must equal event timestamp plus the exact declared lag",
            )


def _validate_ingress_rows(
    batch: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
    ordered_fields: Sequence[Mapping[str, Any]],
) -> None:
    if batch.get("source_hash") != logical_rows_hash(rows, ordered_fields):
        raise ContractSemanticError(
            "V230_INGRESS_SOURCE_HASH_MISMATCH",
            "market_data_ingress_batch.source_hash",
            "ingress source hash must bind the exact fixed rows",
        )
    if batch.get("row_count") != len(rows):
        raise ContractSemanticError(
            "V230_INGRESS_ROW_COUNT_MISMATCH",
            "market_data_ingress_batch.row_count",
            "ingress row_count must equal the exact fixed row count",
        )
    actual_columns = {column for row in rows for column in row}
    if set(batch.get("payload", {}).get("columns") or []) != actual_columns:
        raise ContractSemanticError(
            "V230_INGRESS_COLUMNS_MISMATCH",
            "market_data_ingress_batch.payload.columns",
            "ingress payload columns must equal the exact fixed row-key union",
        )
    events = [
        _timestamp(
            str(row["event_timestamp"]),
            code="V230_INGRESS_EVENT_TIME_INVALID",
            node="market_data_ingress_batch.rows.event_timestamp",
        )
        for row in rows
    ]
    available = [
        _timestamp(
            str(row["available_timestamp"]),
            code="V230_INGRESS_AVAILABLE_TIME_INVALID",
            node="market_data_ingress_batch.rows.available_timestamp",
        )
        for row in rows
    ]
    time_range = batch.get("time_range") or {}
    if time_range.get("basis") != "event_timestamp":
        raise ContractSemanticError(
            "V230_INGRESS_TIME_RANGE_BASIS_MISMATCH",
            "market_data_ingress_batch.time_range.basis",
            "ingress range basis must be event_timestamp",
        )
    if time_range.get("timestamp_resolution") != "microsecond":
        raise ContractSemanticError(
            "V230_INGRESS_TIME_RANGE_RESOLUTION_MISMATCH",
            "market_data_ingress_batch.time_range.timestamp_resolution",
            "ingress timestamp resolution must be microsecond",
        )
    if time_range.get("end_exclusive_rule") != ("max_event_plus_one_resolution_unit"):
        raise ContractSemanticError(
            "V230_INGRESS_TIME_RANGE_RULE_MISMATCH",
            "market_data_ingress_batch.time_range.end_exclusive_rule",
            "ingress end must use max_event_plus_one_resolution_unit",
        )
    start = _timestamp(
        str(time_range.get("start") or ""),
        code="V230_INGRESS_TIME_RANGE_MISMATCH",
        node="market_data_ingress_batch.time_range.start",
    )
    end = _timestamp(
        str(time_range.get("end_exclusive") or ""),
        code="V230_INGRESS_END_EXCLUSIVE_MISMATCH",
        node="market_data_ingress_batch.time_range.end_exclusive",
    )
    if start != min(events):
        raise ContractSemanticError(
            "V230_INGRESS_TIME_RANGE_MISMATCH",
            "market_data_ingress_batch.time_range.start",
            "ingress range must start at the earliest event timestamp",
        )
    expected_end = max(events) + timedelta(microseconds=1)
    if end != expected_end:
        raise ContractSemanticError(
            "V230_INGRESS_END_EXCLUSIVE_MISMATCH",
            "market_data_ingress_batch.time_range.end_exclusive",
            "ingress end must equal the latest event plus one microsecond",
        )
    latest_available = max(available)
    progress = batch.get("progress") or {}
    ordinal = progress.get("source_unit_ordinal")
    source_unit_id = progress.get("source_unit_id")
    expected_unit_kind = (
        "file_chunk"
        if batch.get("provider_id") in {"csv", "parquet", "xlsx"}
        else "source_page"
    )
    if (
        progress.get("rows_completed_semantics") != "batch_completed"
        or progress.get("source_unit_kind") != expected_unit_kind
        or not isinstance(source_unit_id, str)
        or not source_unit_id.strip()
        or not isinstance(ordinal, int)
        or isinstance(ordinal, bool)
        or ordinal < 1
        or batch.get("sequence") != ordinal - 1
        or progress.get("pages_completed") != ordinal
    ):
        raise ContractSemanticError(
            "V230_INGRESS_SOURCE_UNIT_PROGRESS_MISMATCH",
            "market_data_ingress_batch.progress.source_unit",
            "one batch must bind one source page/file chunk and its exact ordinal",
        )
    through = _timestamp(
        str(progress.get("through_timestamp") or ""),
        code="V230_INGRESS_PROGRESS_MISMATCH",
        node="market_data_ingress_batch.progress.through_timestamp",
    )
    if (
        through != latest_available
        or progress.get("rows_completed") != len(rows)
        or progress.get("rows_completed") != batch.get("row_count")
    ):
        raise ContractSemanticError(
            "V230_INGRESS_PROGRESS_MISMATCH",
            "market_data_ingress_batch.progress",
            "batch-completed progress must bind latest availability and exact batch row count",
        )


def validate_ingress_batch_binding(
    batch: Mapping[str, Any],
    rows: Sequence[Mapping[str, Any]],
    manifest: Mapping[str, Any],
    *,
    reference_metadata: Mapping[str, Any] | None = None,
) -> None:
    payload = batch.get("payload") or {}
    role = batch.get("stream_role")
    kind = payload.get("kind")
    if (role, kind) not in {
        ("execution", "execution_ohlcv_bars"),
        ("reference", "scalar_reference_rows"),
    }:
        raise ContractSemanticError(
            "V230_INGRESS_ROLE_PAYLOAD_MISMATCH",
            "market_data_ingress_batch.stream_role",
            "stream role and payload kind must form one declared ingress union variant",
        )
    if role == "execution":
        stream = manifest["execution_stream"]
        execution_lineage = manifest["lineage"]["execution"]
        execution_table = manifest["tables"]["execution_rows"]
        if batch.get("source_id") != stream.get("stream_id"):
            raise ContractSemanticError(
                "V230_INGRESS_EXECUTION_SOURCE_MISMATCH",
                "market_data_ingress_batch.source_id",
                "execution ingress source_id must equal the MDB execution stream_id",
            )
        if batch.get("provider_id") != stream.get("provider_id"):
            raise ContractSemanticError(
                "V230_INGRESS_PROVIDER_MISMATCH",
                "market_data_ingress_batch.provider_id",
                "execution ingress provider must equal its MDB stream provider",
            )
        if batch.get("connector_id") != stream.get("connector_id") or (
            batch.get("connector_id") != execution_lineage.get("connector_id")
        ):
            raise ContractSemanticError(
                "V230_INGRESS_CONNECTOR_MISMATCH",
                "market_data_ingress_batch.connector_id",
                "execution ingress connector must equal its MDB stream connector",
            )
        if execution_lineage.get("source_hash") != batch.get(
            "source_hash"
        ) or execution_table.get("logical_rows_hash") != batch.get("source_hash"):
            raise ContractSemanticError(
                "V230_INGRESS_SOURCE_HASH_MISMATCH",
                "market_data_bundle.lineage.execution.source_hash",
                "execution ingress hash must equal MDB table and lineage hashes",
            )
    else:
        if reference_metadata is None:
            raise ContractSemanticError(
                "V230_INGRESS_REFERENCE_METADATA_MISSING",
                "market_data_ingress_batch.reference_metadata",
                "reference ingress requires sealed per-feature metadata",
            )
        row_features = {str(row.get("feature_id") or "") for row in rows}
        if len(row_features) != 1:
            raise ContractSemanticError(
                "V230_INGRESS_REFERENCE_FEATURE_MISMATCH",
                "market_data_ingress_batch.payload.feature_id",
                "one reference batch must contain exactly one feature_id",
            )
        feature_id = next(iter(row_features))
        if (
            batch.get("source_id") != feature_id
            or payload.get("feature_id") != feature_id
        ):
            raise ContractSemanticError(
                "V230_INGRESS_REFERENCE_FEATURE_MISMATCH",
                "market_data_ingress_batch.payload.feature_id",
                "source_id, payload feature_id and fixed row feature_id must match exactly",
            )
        streams = {
            stream["feature_id"]: stream for stream in manifest["reference_streams"]
        }
        stream = streams.get(feature_id)
        if stream is None:
            raise ContractSemanticError(
                "V230_INGRESS_REFERENCE_FEATURE_MISMATCH",
                "market_data_bundle.reference_streams",
                "reference feature must resolve to one MDB reference stream",
            )
        source = reference_metadata.get("source") or {}
        if batch.get("provider_id") != source.get("provider_id") or (
            batch.get("provider_id") != stream.get("source", {}).get("provider_id")
        ):
            raise ContractSemanticError(
                "V230_INGRESS_PROVIDER_MISMATCH",
                "market_data_ingress_batch.provider_id",
                "reference ingress provider must equal its sealed source and MDB stream",
            )
        if batch.get("connector_id") != reference_metadata.get("connector_id") or (
            batch.get("connector_id") != stream.get("connector_id")
        ):
            raise ContractSemanticError(
                "V230_INGRESS_CONNECTOR_MISMATCH",
                "market_data_ingress_batch.connector_id",
                "reference ingress connector must equal sealed metadata and MDB stream",
            )
        batch_metadata = batch.get("reference_metadata") or {}
        if batch_metadata.get("source") != source or source != stream.get("source"):
            raise ContractSemanticError(
                "V230_INGRESS_REFERENCE_SOURCE_MISMATCH",
                "market_data_ingress_batch.reference_metadata.source",
                "reference ingress source must equal sealed metadata and MDB stream exactly",
            )
        availability = reference_metadata.get("availability") or {}
        if batch_metadata.get("availability_identity") != availability:
            raise ContractSemanticError(
                "V230_INGRESS_REFERENCE_AVAILABILITY_MISMATCH",
                "market_data_ingress_batch.reference_metadata.availability_identity",
                "reference ingress availability identity must equal sealed metadata exactly",
            )
        lineage = manifest["lineage"]["references"][feature_id]
        reference_table = manifest["tables"]["reference_rows"][feature_id]
        expected_availability_model = ":".join(
            (
                str(availability.get("model") or ""),
                str(availability.get("lag") or ""),
                str(availability.get("identity_component") or ""),
            )
        )
        if (
            stream.get("availability_identity") != availability
            or lineage.get("availability_model") != expected_availability_model
        ):
            raise ContractSemanticError(
                "V230_INGRESS_REFERENCE_AVAILABILITY_MISMATCH",
                "market_data_bundle.lineage.references",
                "reference ingress availability must bind MDB stream and lineage hashes",
            )
        if lineage.get("connector_id") != batch.get("connector_id"):
            raise ContractSemanticError(
                "V230_INGRESS_CONNECTOR_MISMATCH",
                "market_data_bundle.lineage.references.connector_id",
                "reference ingress connector must equal MDB lineage connector",
            )
        if lineage.get("source_hash") != batch.get(
            "source_hash"
        ) or reference_table.get("logical_rows_hash") != batch.get("source_hash"):
            raise ContractSemanticError(
                "V230_INGRESS_SOURCE_HASH_MISMATCH",
                "market_data_bundle.lineage.references.source_hash",
                "reference ingress hash must equal MDB table and lineage hashes",
            )
        validate_reference_availability_rows(reference_metadata, rows)
    _validate_ingress_rows(
        batch,
        rows,
        execution_table["ordered_fields"]
        if role == "execution"
        else reference_table["ordered_fields"],
    )


def _validate_mdb_v3_replay_phase0_legacy(
    manifest: Mapping[str, Any], fixture: Mapping[str, Any]
) -> None:
    replay = dict(manifest["validator_replay"])
    if replay["fixture_content_hash"] != fixture["fixture_content_hash"]:
        raise ContractSemanticError(
            "V230_REPLAY_FIXTURE_HASH_MISMATCH",
            "market_data_bundle.validator_replay.fixture_content_hash",
            "fixture identity does not match manifest",
        )
    for section_name, expected_hash in fixture["section_hashes"].items():
        if stable_hash(_section(fixture, section_name)) != expected_hash:
            raise ContractSemanticError(
                "V230_REPLAY_SECTION_HASH_MISMATCH",
                f"market_data_bundle.validator_replay.{section_name}",
                "raw section was modified",
            )
    body = {
        key: value
        for key, value in fixture.items()
        if key not in {"section_hashes", "fixture_content_hash"}
    }
    if stable_hash(body) != fixture["fixture_content_hash"]:
        raise ContractSemanticError(
            "V230_REPLAY_FIXTURE_TAMPERED",
            "market_data_bundle.validator_replay",
            "canonical fixture content hash mismatch",
        )
    if manifest["content_hash"] != fixture["fixture_content_hash"]:
        raise ContractSemanticError(
            "V230_BUNDLE_CONTENT_HASH_MISMATCH",
            "market_data_bundle.content_hash",
            "bundle content hash must bind the raw replay fixture",
        )
    reference_ids = [item["feature_id"] for item in manifest["reference_streams"]]
    if len(reference_ids) != len(set(reference_ids)):
        raise ContractSemanticError(
            "V230_REFERENCE_FEATURE_ID_DUPLICATE",
            "market_data_bundle.reference_streams",
            "feature_id must be unique",
        )
    reference_set = set(reference_ids)
    tables = manifest["tables"]
    lineage = manifest["lineage"]
    fixture_reference_metadata = fixture.get("reference_metadata", {})
    if set(tables["reference_rows"]) != reference_set:
        raise ContractSemanticError(
            "V230_REFERENCE_TABLE_KEY_MISMATCH",
            "market_data_bundle.tables.reference_rows",
            "reference tables must match feature_id exactly",
        )
    if set(lineage["references"]) != reference_set:
        raise ContractSemanticError(
            "V230_REFERENCE_LINEAGE_KEY_MISMATCH",
            "market_data_bundle.lineage.references",
            "reference lineage must match feature_id exactly",
        )
    if set(fixture_reference_metadata) != reference_set:
        raise ContractSemanticError(
            "V230_REFERENCE_METADATA_KEY_MISMATCH",
            "market_data_bundle.validator_replay.reference_metadata",
            "per-feature scalar ingress metadata must match feature_id exactly",
        )
    if not reference_set:
        if (
            fixture.get("reference_rows")
            or fixture_reference_metadata
            or fixture.get("expected_mapping")
        ):
            raise ContractSemanticError(
                "V230_ORPHAN_REFERENCE_ROWS",
                "market_data_bundle.tables.reference_rows",
                "runs without external features cannot contain reference rows or mappings",
            )
        if tables["expected_mapping"] is not None:
            raise ContractSemanticError(
                "V230_ORPHAN_MAPPING_TABLE",
                "market_data_bundle.tables.expected_mapping",
                "runs without external features cannot declare a mapping table",
            )
    elif tables["expected_mapping"] is None:
        raise ContractSemanticError(
            "V230_REFERENCE_MAPPING_TABLE_MISSING",
            "market_data_bundle.tables.expected_mapping",
            "reference features require explicit mapping evidence",
        )
    elif (
        tables["expected_mapping"]["content_hash"]
        != fixture["section_hashes"]["expected_mapping"]
    ):
        raise ContractSemanticError(
            "V230_MAPPING_TABLE_HASH_MISMATCH",
            "market_data_bundle.tables.expected_mapping.content_hash",
            "mapping table must bind the hashed expected_mapping section exactly",
        )
    execution_stream = manifest["execution_stream"]
    calendars = manifest["calendars"]
    calendar_keys = set(calendars)
    if (
        set(tables["session_windows"]) != calendar_keys
        or set(fixture["session_windows"]) != calendar_keys
    ):
        raise ContractSemanticError(
            "V230_CALENDAR_TABLE_KEY_MISMATCH",
            "market_data_bundle.tables.session_windows",
            "calendar, session-window table and fixture keys must match exactly",
        )
    for calendar_id, calendar in calendars.items():
        if calendar.get("calendar_id") != calendar_id:
            raise ContractSemanticError(
                "V230_CALENDAR_ID_MISMATCH",
                f"market_data_bundle.calendars.{calendar_id}.calendar_id",
                "calendar map key and internal calendar_id must match exactly",
            )
        if calendar.get("session_window_table") != calendar_id:
            raise ContractSemanticError(
                "V230_CALENDAR_TABLE_BINDING_MISMATCH",
                f"market_data_bundle.calendars.{calendar_id}.session_window_table",
                "calendar map key and session-window table key must match exactly",
            )
        if any(
            row.get("calendar_id") != calendar_id
            for row in fixture["session_windows"][calendar_id]
        ):
            raise ContractSemanticError(
                "V230_CALENDAR_ROW_ID_MISMATCH",
                f"market_data_bundle.validator_replay.session_windows.{calendar_id}.calendar_id",
                "every session row must bind its calendar table key",
            )

    def validate_stream_calendar(
        stream: Mapping[str, Any],
        *,
        role: str,
        binding_code: str,
        timezone_code: str,
    ) -> None:
        calendar_id = str(stream.get("calendar_id") or "")
        calendar = calendars.get(calendar_id)
        if calendar is None:
            raise ContractSemanticError(
                "V230_CALENDAR_REFERENCE_MISSING",
                f"market_data_bundle.{role}.calendar_id",
                "stream calendar_id must resolve to one declared calendar",
            )
        if stream.get("session_window_table") != calendar_id:
            raise ContractSemanticError(
                binding_code,
                f"market_data_bundle.{role}.session_window_table",
                "stream calendar_id and session-window table must match exactly",
            )
        if stream.get("timezone") != calendar.get("timezone"):
            raise ContractSemanticError(
                timezone_code,
                f"market_data_bundle.{role}.timezone",
                "stream timezone must equal its declared calendar timezone",
            )

    validate_stream_calendar(
        execution_stream,
        role="execution_stream",
        binding_code="V230_EXECUTION_CALENDAR_BINDING_MISMATCH",
        timezone_code="V230_EXECUTION_TIMEZONE_MISMATCH",
    )
    for reference_stream in manifest["reference_streams"]:
        validate_stream_calendar(
            reference_stream,
            role=f"reference_streams.{reference_stream['feature_id']}",
            binding_code="V230_REFERENCE_CALENDAR_BINDING_MISMATCH",
            timezone_code="V230_REFERENCE_TIMEZONE_MISMATCH",
        )
    execution_table = tables["execution_rows"]
    if (
        execution_stream["table"] != "execution_rows"
        or execution_table["content_hash"]
        != fixture["section_hashes"]["execution_rows"]
    ):
        raise ContractSemanticError(
            "V230_EXECUTION_TABLE_BINDING_MISMATCH",
            "market_data_bundle.execution_stream.table",
            "execution stream must bind the hashed raw execution table",
        )
    _validate_table_metadata(
        execution_table,
        fixture["execution_rows"],
        node="market_data_bundle.tables.execution_rows",
    )
    execution_lineage = lineage["execution"]
    if (
        execution_lineage["source_hash"] != execution_table["content_hash"]
        or execution_lineage["connector_id"] != execution_stream["connector_id"]
    ):
        raise ContractSemanticError(
            "V230_EXECUTION_LINEAGE_MISMATCH",
            "market_data_bundle.lineage.execution",
            "execution table, source hash and connector must match exactly",
        )
    reference_by_id = {
        item["feature_id"]: item for item in manifest["reference_streams"]
    }
    fixture_reference_rows = fixture["reference_rows"]
    if set(fixture_reference_rows) != reference_set:
        raise ContractSemanticError(
            "V230_REFERENCE_FIXTURE_KEY_MISMATCH",
            "market_data_bundle.validator_replay.reference_rows",
            "fixture reference tables must match feature_id exactly",
        )
    for feature_id, stream in reference_by_id.items():
        table = tables["reference_rows"][feature_id]
        stream_lineage = lineage["references"][feature_id]
        rows = fixture_reference_rows[feature_id]
        section_name = f"reference_rows.{feature_id}"
        metadata_section_name = f"reference_metadata.{feature_id}"
        metadata = fixture_reference_metadata[feature_id]
        if stream["table"] != feature_id:
            raise ContractSemanticError(
                "V230_REFERENCE_TABLE_BINDING_MISMATCH",
                f"market_data_bundle.reference_streams.{feature_id}.table",
                "feature table binding must equal feature_id",
            )
        if metadata_section_name not in fixture["section_hashes"]:
            raise ContractSemanticError(
                "V230_REFERENCE_METADATA_HASH_MISSING",
                f"market_data_bundle.validator_replay.{metadata_section_name}",
                "per-feature scalar ingress metadata must have its own section hash",
            )
        if table["content_hash"] != fixture["section_hashes"][section_name] or (
            stream_lineage["source_hash"] != table["content_hash"]
        ):
            raise ContractSemanticError(
                "V230_REFERENCE_LINEAGE_MISMATCH",
                f"market_data_bundle.lineage.references.{feature_id}",
                "feature table and source hash must match exactly",
            )
        if (
            metadata.get("ingress_contract") != "market_data_ingress_batch.v1"
            or metadata.get("payload_kind") != "scalar_reference_rows"
        ):
            raise ContractSemanticError(
                "V230_REFERENCE_INGRESS_METADATA_MISMATCH",
                f"market_data_bundle.validator_replay.{metadata_section_name}",
                "reference metadata must project to the single scalar-reference Arrow ingress header",
            )
        if metadata.get("source") != stream.get("source"):
            raise ContractSemanticError(
                "V230_REFERENCE_SOURCE_METADATA_MISMATCH",
                f"market_data_bundle.reference_streams.{feature_id}.source",
                "reference stream source must equal its sealed batch-header source metadata",
            )
        if metadata.get("connector_id") != stream.get(
            "connector_id"
        ) or stream_lineage.get("connector_id") != metadata.get("connector_id"):
            raise ContractSemanticError(
                "V230_REFERENCE_CONNECTOR_METADATA_MISMATCH",
                f"market_data_bundle.lineage.references.{feature_id}.connector_id",
                "reference stream, lineage and batch-header connector must match exactly",
            )
        expected_availability = {
            "model": "provider_session_close_plus_assumed_lag",
            "lag": fixture["identity"]["availability_lag"],
            "lag_semantics": fixture["identity"]["lag_semantics"],
            "identity_component": fixture["identity"]["artifact_identity_component"],
            "event_time_field": stream["event_time_field"],
            "available_time_field": stream["available_time_field"],
        }
        availability = metadata.get("availability")
        availability_hash = stable_hash(availability)
        expected_availability_model = ":".join(
            (
                expected_availability["model"],
                expected_availability["lag"],
                expected_availability["identity_component"],
            )
        )
        if (
            availability != expected_availability
            or stream.get("availability_identity_hash") != availability_hash
            or stream_lineage.get("availability_identity_hash") != availability_hash
            or stream_lineage.get("availability_model") != expected_availability_model
        ):
            raise ContractSemanticError(
                "V230_REFERENCE_AVAILABILITY_METADATA_MISMATCH",
                f"market_data_bundle.lineage.references.{feature_id}.availability",
                "reference availability identity must match every sealed metadata field exactly",
            )
        source_symbol = metadata["source"].get("symbol")
        if metadata["source"].get("kind") == "provider_bars" and any(
            row.get("symbol") != source_symbol for row in rows
        ):
            raise ContractSemanticError(
                "V230_REFERENCE_SOURCE_SYMBOL_MISMATCH",
                f"market_data_bundle.validator_replay.reference_rows.{feature_id}.symbol",
                "every provider reference row symbol must match its sealed source symbol",
            )
        _validate_table_metadata(
            table,
            rows,
            node=f"market_data_bundle.tables.reference_rows.{feature_id}",
        )
    for calendar_id, calendar in calendars.items():
        rows = fixture["session_windows"][calendar_id]
        if stable_hash(rows) != calendar["content_hash"]:
            raise ContractSemanticError(
                "V230_CALENDAR_HASH_MISMATCH",
                f"market_data_bundle.calendars.{calendar_id}",
                "calendar session-window hash mismatch",
            )
        table = tables["session_windows"][calendar_id]
        if table["content_hash"] != calendar["content_hash"]:
            raise ContractSemanticError(
                "V230_CALENDAR_TABLE_HASH_MISMATCH",
                f"market_data_bundle.tables.session_windows.{calendar_id}",
                "calendar and concrete session-window table hashes must match",
            )
        _validate_table_metadata(
            table,
            rows,
            node=f"market_data_bundle.tables.session_windows.{calendar_id}",
        )
        session_labels = [str(row.get("session_label") or "") for row in rows]
        if any(count != 1 for count in Counter(session_labels).values()):
            raise ContractSemanticError(
                "V230_CALENDAR_SESSION_DUPLICATE",
                f"market_data_bundle.validator_replay.session_windows.{calendar_id}",
                "calendar session_label must be unique",
            )

    all_reference_rows = [
        row for feature_rows in fixture_reference_rows.values() for row in feature_rows
    ]
    reference_keys = [
        (str(row.get("feature_id") or ""), str(row.get("source_row_id") or ""))
        for row in all_reference_rows
    ]
    if any(count != 1 for count in Counter(reference_keys).values()):
        raise ContractSemanticError(
            "V230_REFERENCE_SOURCE_DUPLICATE",
            "market_data_bundle.validator_replay.reference_rows",
            "each feature_id/source_row_id pair must identify exactly one raw row",
        )
    reference_rows = {
        (str(row["feature_id"]), str(row["source_row_id"])): row
        for row in all_reference_rows
    }
    reference_sessions_by_feature: dict[str, dict[str, Mapping[str, Any]]] = {}
    for feature_id, stream in reference_by_id.items():
        reference_sessions_by_feature[feature_id] = {
            row["session_label"]: row
            for row in fixture["session_windows"][stream["calendar_id"]]
        }
    for feature_id, feature_rows in fixture_reference_rows.items():
        for source in feature_rows:
            if source.get("feature_id") != feature_id:
                raise ContractSemanticError(
                    "V230_MAPPING_FEATURE_ID_MISMATCH",
                    "market_data_bundle.validator_replay.reference_rows.feature_id",
                    "row feature_id must equal its per-feature fixture table key",
                )
    for source in all_reference_rows:
        feature_id = str(source.get("feature_id") or "")
        if feature_id not in reference_set:
            raise ContractSemanticError(
                "V230_MAPPING_FEATURE_ID_MISMATCH",
                "market_data_bundle.validator_replay.reference_rows.feature_id",
                "raw reference feature_id must bind an exact reference stream",
            )
        source_session = reference_sessions_by_feature[feature_id].get(
            source["source_session_label"]
        )
        if source_session is None:
            raise ContractSemanticError(
                "V230_REFERENCE_SESSION_MISSING",
                "market_data_bundle.validator_replay.reference_rows.source_session_label",
                "raw reference row must bind a concrete source-calendar session",
            )
        if source["event_timestamp"] != source_session["close_timestamp"]:
            raise ContractSemanticError(
                "V230_REFERENCE_EVENT_CLOSE_MISMATCH",
                "market_data_bundle.validator_replay.reference_rows.event_timestamp",
                "reference event timestamp must equal the concrete source-session close",
            )
        event = _timestamp(
            source["event_timestamp"],
            code="V230_REFERENCE_EVENT_TIME_INVALID",
            node="reference_rows.event_timestamp",
        )
        available = _timestamp(
            source["available_timestamp"],
            code="V230_AVAILABLE_TIME_INVALID",
            node="reference_rows.available_timestamp",
        )
        if event > available:
            raise ContractSemanticError(
                "V230_REFERENCE_AVAILABILITY_PRECEDES_EVENT",
                "market_data_bundle.validator_replay.reference_rows.available_timestamp",
                "reference event_timestamp must be less than or equal to available_timestamp",
            )

    mappings = fixture["expected_mapping"]
    mapping_table = tables["expected_mapping"]
    if mapping_table is not None:
        _validate_table_metadata(
            mapping_table,
            mappings,
            node="market_data_bundle.tables.expected_mapping",
        )
    mapping_keys = [
        (str(row.get("feature_id") or ""), str(row.get("source_row_id") or ""))
        for row in mappings
    ]
    if any(count != 1 for count in Counter(mapping_keys).values()):
        raise ContractSemanticError(
            "V230_REFERENCE_MAPPING_DUPLICATE",
            "market_data_bundle.validator_replay.expected_mapping",
            "each raw reference key may have exactly one expected mapping",
        )
    for mapping in mappings:
        outcome = mapping.get("outcome")
        if outcome not in {"eligible", "skip_destination_holiday_no_carry"}:
            raise ContractSemanticError(
                "V230_MAPPING_OUTCOME_INVALID",
                "market_data_bundle.validator_replay.expected_mapping.outcome",
                "mapping outcome must be eligible or skip_destination_holiday_no_carry",
            )
        key = (
            str(mapping.get("feature_id") or ""),
            str(mapping.get("source_row_id") or ""),
        )
        source = reference_rows.get(key)
        if source is None:
            matching_source_ids = {
                source_row_id for _feature_id, source_row_id in reference_rows
            }
            code = (
                "V230_MAPPING_FEATURE_ID_MISMATCH"
                if str(mapping.get("source_row_id") or "") in matching_source_ids
                else "V230_MAPPING_SOURCE_ROW_MISSING"
            )
            raise ContractSemanticError(
                code,
                "market_data_bundle.validator_replay.expected_mapping.reference_key",
                "mapping must bind an exact feature_id/source_row_id raw reference key",
            )
        if mapping["source_session_label"] != source["source_session_label"]:
            raise ContractSemanticError(
                "V230_REFERENCE_SESSION_MISMATCH",
                "market_data_bundle.validator_replay.expected_mapping.source_session_label",
                "mapping source session must equal the raw reference source session",
            )
    if set(mapping_keys) != set(reference_keys) or len(mappings) != len(reference_keys):
        raise ContractSemanticError(
            "V230_REFERENCE_MAPPING_COVERAGE_MISMATCH",
            "market_data_bundle.validator_replay.expected_mapping",
            "raw reference rows and expected mappings must have one-to-one full coverage",
        )

    destination_sessions = {
        row["session_label"]: row
        for row in fixture["session_windows"][execution_stream["calendar_id"]]
    }
    no_carry_labels = {
        row["source_session_label"]
        for row in mappings
        if row["outcome"] == "skip_destination_holiday_no_carry"
    }
    for mapping in mappings:
        if mapping["outcome"] == "skip_destination_holiday_no_carry":
            action_fields = (
                "execution_source_row_id",
                "execution_stream_id",
                "execution_symbol",
                "entry_price_field",
                "entry_action",
                "exit_price_field",
                "exit_action",
            )
            if any(mapping.get(field) is not None for field in action_fields):
                raise ContractSemanticError(
                    "V230_NO_CARRY_EXECUTION_ACTION_FORBIDDEN",
                    "market_data_bundle.validator_replay.expected_mapping.execution_action",
                    "holiday no-carry mapping cannot declare execution action evidence",
                )
            if mapping.get("target_weight") != 0:
                raise ContractSemanticError(
                    "V230_NO_CARRY_TARGET_NONZERO",
                    "market_data_bundle.validator_replay.expected_mapping.target_weight",
                    "holiday no-carry mapping must have zero target weight",
                )
            if (
                mapping["destination_session_label"] is not None
                or mapping["order_cutoff_timestamp"] is not None
                or mapping["destination_open_timestamp"] is not None
                or mapping["scheduled_close_timestamp"] is not None
            ):
                raise ContractSemanticError(
                    "V230_NO_CARRY_EVIDENCE_NOT_NULL",
                    "market_data_bundle.validator_replay.expected_mapping",
                    "holiday no-carry destination, cutoff, open and close evidence must be null",
                )
            if mapping["source_session_label"] in destination_sessions:
                raise ContractSemanticError(
                    "V230_NO_CARRY_MAPPING_INVALID",
                    "market_data_bundle.validator_replay.expected_mapping",
                    "holiday skip conflicts with destination calendar",
                )
            continue
        if mapping["source_session_label"] != mapping["destination_session_label"]:
            raise ContractSemanticError(
                "V230_CROSS_SESSION_CARRY_FORBIDDEN",
                "market_data_bundle.validator_replay.expected_mapping.destination_session_label",
                "eligible mapping must use the same official source and destination session label",
            )
        destination = destination_sessions.get(mapping["destination_session_label"])
        if destination is None:
            raise ContractSemanticError(
                "V230_DESTINATION_SESSION_MISSING",
                "market_data_bundle.validator_replay.expected_mapping",
                "eligible mapping has no destination session",
            )
        if mapping["destination_open_timestamp"] != destination["open_timestamp"]:
            raise ContractSemanticError(
                "V230_DESTINATION_OPEN_MISMATCH",
                "market_data_bundle.validator_replay.destination_open",
                "mapping destination open must equal the concrete calendar open",
            )
        if mapping["scheduled_close_timestamp"] != destination["close_timestamp"]:
            raise ContractSemanticError(
                "V230_DESTINATION_CLOSE_MISMATCH",
                "market_data_bundle.validator_replay.scheduled_close",
                "scheduled close must equal concrete calendar close",
            )
    execution_source_ids = [
        str(row.get("source_row_id") or "") for row in fixture["execution_rows"]
    ]
    if any(count != 1 for count in Counter(execution_source_ids).values()):
        raise ContractSemanticError(
            "V230_EXECUTION_SOURCE_DUPLICATE",
            "market_data_bundle.validator_replay.execution_rows.source_row_id",
            "execution source_row_id must be unique within the execution table",
        )
    execution_rows_by_id: dict[str, Mapping[str, Any]] = {}
    allowed_symbols = set(execution_stream.get("symbols") or [])
    for execution in fixture["execution_rows"]:
        session_label = execution["session_label"]
        if session_label in no_carry_labels:
            raise ContractSemanticError(
                "V230_NO_CARRY_EXECUTION_ACTION_FORBIDDEN",
                "market_data_bundle.validator_replay.execution_rows",
                "a holiday no-carry mapping cannot have an execution action row",
            )
        if execution.get("execution_stream_id") != execution_stream["stream_id"]:
            raise ContractSemanticError(
                "V230_EXECUTION_STREAM_MISMATCH",
                "market_data_bundle.validator_replay.execution_rows.execution_stream_id",
                "execution row must bind the declared execution stream",
            )
        if execution.get("symbol") not in allowed_symbols:
            raise ContractSemanticError(
                "V230_EXECUTION_SYMBOL_MISMATCH",
                "market_data_bundle.validator_replay.execution_rows.symbol",
                "execution row symbol must belong to the declared execution stream symbols",
            )
        destination = destination_sessions.get(session_label)
        if destination is None:
            raise ContractSemanticError(
                "V230_EXECUTION_SESSION_MISSING",
                "market_data_bundle.validator_replay.execution_rows.session_label",
                "execution row must bind a concrete destination-calendar session",
            )
        if execution["event_timestamp"] != destination["close_timestamp"]:
            raise ContractSemanticError(
                "V230_EXECUTION_EVENT_CLOSE_MISMATCH",
                "market_data_bundle.validator_replay.execution_rows.event_timestamp",
                "execution event timestamp must equal the concrete session close",
            )
        if _timestamp(
            execution["event_timestamp"],
            code="V230_EXECUTION_EVENT_TIME_INVALID",
            node="execution_rows.event_timestamp",
        ) > _timestamp(
            execution["available_timestamp"],
            code="V230_EXECUTION_AVAILABLE_TIME_INVALID",
            node="execution_rows.available_timestamp",
        ):
            raise ContractSemanticError(
                "V230_EXECUTION_AVAILABILITY_PRECEDES_EVENT",
                "market_data_bundle.validator_replay.execution_rows.available_timestamp",
                "execution event_timestamp must not follow available_timestamp",
            )
        prices = (execution.get("open"), execution.get("close"))
        if any(
            not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not isfinite(value)
            or value <= 0
            for value in prices
        ):
            raise ContractSemanticError(
                "V230_EXECUTION_PRICE_EVIDENCE_INVALID",
                "market_data_bundle.validator_replay.execution_rows.open_close",
                "execution action evidence requires finite positive open and close prices",
            )
        execution_rows_by_id[str(execution["source_row_id"])] = execution

    for mapping in mappings:
        source = reference_rows[(mapping["feature_id"], mapping["source_row_id"])]
        if mapping["outcome"] == "skip_destination_holiday_no_carry":
            continue
        destination = destination_sessions[mapping["destination_session_label"]]
        available = _timestamp(
            source["available_timestamp"],
            code="V230_AVAILABLE_TIME_INVALID",
            node="reference_rows.available_timestamp",
        )
        cutoff = _timestamp(
            mapping["order_cutoff_timestamp"],
            code="V230_CUTOFF_INVALID",
            node="expected_mapping.order_cutoff_timestamp",
        )
        destination_open = _timestamp(
            destination["open_timestamp"],
            code="V230_DESTINATION_OPEN_INVALID",
            node="session_windows.open_timestamp",
        )
        if not available < cutoff <= destination_open:
            raise ContractSemanticError(
                "V230_ORDER_CUTOFF_VIOLATION",
                "market_data_bundle.validator_replay.order_cutoff",
                "available_time < order_cutoff <= destination_open is required",
            )
        execution = execution_rows_by_id.get(
            str(mapping.get("execution_source_row_id") or "")
        )
        if execution is None:
            raise ContractSemanticError(
                "V230_EXECUTION_SOURCE_ROW_MISMATCH",
                "market_data_bundle.validator_replay.expected_mapping.execution_source_row_id",
                "mapping must bind the exact execution source row",
            )
        if execution["session_label"] != mapping["destination_session_label"]:
            raise ContractSemanticError(
                "V230_EXECUTION_SESSION_MISMATCH",
                "market_data_bundle.validator_replay.expected_mapping.execution_source_row_id",
                "selected execution row must belong to the mapped destination session",
            )
        if mapping.get("execution_stream_id") != execution_stream[
            "stream_id"
        ] or execution.get("execution_stream_id") != mapping.get("execution_stream_id"):
            raise ContractSemanticError(
                "V230_EXECUTION_STREAM_MISMATCH",
                "market_data_bundle.validator_replay.expected_mapping.execution_stream_id",
                "mapping, row and declared execution stream must match exactly",
            )
        if (
            mapping.get("execution_symbol") != execution.get("symbol")
            or mapping.get("execution_symbol") not in allowed_symbols
        ):
            raise ContractSemanticError(
                "V230_EXECUTION_SYMBOL_MISMATCH",
                "market_data_bundle.validator_replay.expected_mapping.execution_symbol",
                "mapping execution symbol must match the selected row and stream symbols",
            )
        if (
            mapping.get("entry_price_field") != "open"
            or mapping.get("entry_action") != "apply_position_decision"
            or mapping.get("exit_price_field") != "close"
            or mapping.get("exit_action") != "flatten"
        ):
            raise ContractSemanticError(
                "V230_EXECUTION_ACTION_EVIDENCE_INVALID",
                "market_data_bundle.validator_replay.expected_mapping.execution_action",
                "eligible mapping must enter from open and flatten from close evidence",
            )
        expected_target = (
            1.0 if source["value"] > 0 else -1.0 if source["value"] < 0 else 0.0
        )
        if mapping["target_weight"] != expected_target:
            raise ContractSemanticError(
                "V230_REFERENCE_VALUE_REPLAY_MISMATCH",
                "market_data_bundle.validator_replay.target_weight",
                "target must be recomputed from the raw reference value",
            )
    for feature_id, rows in fixture_reference_rows.items():
        validate_reference_availability_rows(
            fixture_reference_metadata[feature_id],
            rows,
        )
    for case in fixture["cutoff_cases"]:
        eligible = (
            _timestamp(
                case["available_timestamp"],
                code="V230_AVAILABLE_TIME_INVALID",
                node=case["case_id"],
            )
            < _timestamp(
                case["order_cutoff_timestamp"],
                code="V230_CUTOFF_INVALID",
                node=case["case_id"],
            )
            <= _timestamp(
                case["destination_open_timestamp"],
                code="V230_DESTINATION_OPEN_INVALID",
                node=case["case_id"],
            )
        )
        expected = case["expected"] == "eligible"
        if eligible != expected:
            raise ContractSemanticError(
                "V230_CUTOFF_CASE_MISMATCH",
                f"market_data_bundle.validator_replay.cutoff_cases.{case['case_id']}",
                "cutoff boundary result mismatch",
            )


_LOGICAL_ROW_DOMAIN = b"lo2cin4bt.arrow-logical-row-sha256.v1\x00"


def _utf16_sort_key(value: str) -> tuple[int, ...]:
    encoded = value.encode("utf-16-be")
    return tuple(
        int.from_bytes(encoded[index : index + 2], "big")
        for index in range(0, len(encoded), 2)
    )


def _validate_nfc_no_float(value: Any, *, node: str = "seal_descriptor") -> None:
    if isinstance(value, float):
        raise ContractSemanticError(
            "V230_SEAL_FLOAT_FORBIDDEN",
            node,
            "sealed descriptor must not contain JSON floats",
        )
    if isinstance(value, str) and unicodedata.normalize("NFC", value) != value:
        raise ContractSemanticError(
            "V230_SEAL_NON_NFC",
            node,
            "sealed descriptor strings must already be NFC",
        )
    if isinstance(value, Mapping):
        for key, child in value.items():
            _validate_nfc_no_float(key, node=f"{node}.key")
            _validate_nfc_no_float(child, node=f"{node}.{key}")
    elif isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        for index, child in enumerate(value):
            _validate_nfc_no_float(child, node=f"{node}[{index}]")


def _jcs_bytes(value: Any) -> bytes:
    _validate_nfc_no_float(value)

    def encode(item: Any) -> str:
        if item is None:
            return "null"
        if item is True:
            return "true"
        if item is False:
            return "false"
        if isinstance(item, int):
            return str(item)
        if isinstance(item, str):
            return json.dumps(item, ensure_ascii=False, separators=(",", ":"))
        if isinstance(item, Mapping):
            entries = []
            for key in sorted(item, key=_utf16_sort_key):
                entries.append(f"{encode(key)}:{encode(item[key])}")
            return "{" + ",".join(entries) + "}"
        if isinstance(item, Sequence):
            return "[" + ",".join(encode(child) for child in item) + "]"
        raise TypeError(f"unsupported JCS value: {type(item).__name__}")

    return encode(value).encode("utf-8")


def _length_prefixed(value: bytes) -> bytes:
    return len(value).to_bytes(8, "big") + value


def _utc_epoch_ns(value: Any, *, node: str) -> int:
    parsed = _timestamp(str(value), code="V230_TIMESTAMP_INVALID", node=node)
    if parsed.tzinfo is None:
        raise ContractSemanticError(
            "V230_TIMESTAMP_TIMEZONE_MISSING", node, "timestamp must include an offset"
        )
    delta = parsed.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return (
        delta.days * 86_400_000_000_000
        + delta.seconds * 1_000_000_000
        + delta.microseconds * 1_000
    )


def logical_rows_hash(
    rows: Sequence[Mapping[str, Any]],
    ordered_fields: Sequence[Mapping[str, Any]],
) -> str:
    hasher = hashlib.sha256()
    hasher.update(_LOGICAL_ROW_DOMAIN)
    hasher.update(len(ordered_fields).to_bytes(4, "big"))
    for field in ordered_fields:
        for name in ("name", "arrow_type", "semantic_role"):
            text = str(field[name])
            if unicodedata.normalize("NFC", text) != text:
                raise ContractSemanticError(
                    "V230_LOGICAL_ROW_NON_NFC",
                    f"ordered_fields.{field.get('name')}.{name}",
                    "logical field metadata must already be NFC",
                )
            hasher.update(_length_prefixed(text.encode("utf-8")))
        hasher.update(b"\x01" if field["nullable"] else b"\x00")
    hasher.update(len(rows).to_bytes(8, "big"))
    expected_names = [str(field["name"]) for field in ordered_fields]
    for row_index, row in enumerate(rows):
        if set(row) != set(expected_names):
            raise ContractSemanticError(
                "V230_TABLE_COLUMNS_MISMATCH",
                f"logical_rows[{row_index}]",
                "row keys must equal ordered field names exactly",
            )
        for field in ordered_fields:
            name = str(field["name"])
            value = row[name]
            if value is None:
                if not field["nullable"]:
                    raise ContractSemanticError(
                        "V230_TABLE_NULL_FORBIDDEN",
                        f"logical_rows[{row_index}].{name}",
                        "non-nullable logical cell is null",
                    )
                hasher.update(b"\x00")
                continue
            hasher.update(b"\x01")
            arrow_type = field["arrow_type"]
            if arrow_type == "utf8":
                if (
                    not isinstance(value, str)
                    or unicodedata.normalize("NFC", value) != value
                ):
                    raise ContractSemanticError(
                        "V230_LOGICAL_ROW_NON_NFC",
                        f"logical_rows[{row_index}].{name}",
                        "utf8 logical cell must be an NFC string",
                    )
                hasher.update(_length_prefixed(value.encode("utf-8")))
            elif arrow_type == "timestamp_ns_utc":
                hasher.update(struct.pack(">q", _utc_epoch_ns(value, node=name)))
            elif arrow_type == "int64":
                if isinstance(value, bool) or not isinstance(value, int):
                    raise ContractSemanticError(
                        "V230_LOGICAL_ROW_TYPE_MISMATCH", name, "expected int64"
                    )
                hasher.update(struct.pack(">q", value))
            elif arrow_type == "float64":
                if isinstance(value, bool) or not isinstance(value, (int, float)):
                    raise ContractSemanticError(
                        "V230_LOGICAL_ROW_TYPE_MISMATCH", name, "expected float64"
                    )
                number = float(value)
                if not isfinite(number):
                    raise ContractSemanticError(
                        "V230_LOGICAL_ROW_NON_FINITE", name, "float64 must be finite"
                    )
                if number == 0.0:
                    number = 0.0
                hasher.update(struct.pack(">d", number))
            elif arrow_type == "bool":
                if not isinstance(value, bool):
                    raise ContractSemanticError(
                        "V230_LOGICAL_ROW_TYPE_MISMATCH", name, "expected bool"
                    )
                hasher.update(b"\x01" if value else b"\x00")
            else:
                raise ContractSemanticError(
                    "V230_LOGICAL_ROW_TYPE_UNSUPPORTED", name, str(arrow_type)
                )
    return hasher.hexdigest()


def _flatten_tables(manifest: Mapping[str, Any]) -> list[dict[str, Any]]:
    tables = manifest["tables"]
    values = [dict(tables["execution_rows"])]
    values.extend(dict(table) for table in tables["reference_rows"].values())
    values.extend(dict(table) for table in tables["session_windows"].values())
    if tables["eligibility_mapping"] is not None:
        values.append(dict(tables["eligibility_mapping"]))
    return sorted(values, key=lambda table: table["table_id"])


def _table_identity(table: Mapping[str, Any]) -> dict[str, Any]:
    return {
        key: deepcopy(table[key])
        for key in (
            "table_id",
            "role",
            "transport",
            "row_count",
            "ordered_fields",
            "logical_rows_hash_algorithm",
            "logical_rows_hash",
        )
    }


def market_data_bundle_seal_descriptor(manifest: Mapping[str, Any]) -> dict[str, Any]:
    seal = manifest["seal"]
    reference_streams = sorted(
        (deepcopy(item) for item in manifest["reference_streams"]),
        key=lambda item: item["feature_id"],
    )
    calendars = [
        {"calendar_key": key, **deepcopy(value)}
        for key, value in sorted(manifest["calendars"].items())
    ]
    lineage = deepcopy(manifest["lineage"])
    lineage["references"] = [
        {"feature_id": key, **deepcopy(value)}
        for key, value in sorted(manifest["lineage"]["references"].items())
    ]
    lineage["source_units"] = [
        {"table_id": key, "units": deepcopy(value)}
        for key, value in sorted(manifest["lineage"]["source_units"].items())
    ]
    descriptor = {
        "descriptor_version": seal["descriptor_version"],
        "schema_identity": {
            "schema_version": manifest["schema_version"],
            "contract_id": manifest["contract_id"],
            "ingress_contract": manifest["ingress_contract"],
        },
        "quality_policy": deepcopy(manifest["quality"]),
        "aggregation_policy": deepcopy(manifest["aggregation_policy"]),
        "execution_stream": deepcopy(manifest["execution_stream"]),
        "reference_streams": reference_streams,
        "calendars": calendars,
        "finalized_lineage": lineage,
        "mapping_derivation_policy": deepcopy(manifest["mapping_derivation_policy"]),
        "table_identities": [
            _table_identity(table) for table in _flatten_tables(manifest)
        ],
        "compatibility_policy": manifest["compatibility_policy"],
    }
    _validate_nfc_no_float(descriptor)
    return descriptor


def market_data_bundle_seal_hash(manifest: Mapping[str, Any]) -> str:
    return hashlib.sha256(
        _jcs_bytes(market_data_bundle_seal_descriptor(manifest))
    ).hexdigest()


def _fixture_rows_for_table(
    fixture: Mapping[str, Any], table_id: str
) -> list[Mapping[str, Any]]:
    if table_id == "execution_rows":
        return list(fixture["execution_rows"])
    if table_id == "eligibility_mapping":
        return list(fixture["eligibility_mapping"])
    prefix, key = table_id.split(".", 1)
    return list(fixture[prefix][key])


def _expected_eligibility_rows(
    manifest: Mapping[str, Any], fixture: Mapping[str, Any]
) -> list[dict[str, Any]]:
    policy = manifest["mapping_derivation_policy"]
    destination_calendar = policy["destination_calendar_id"]
    destination_sessions = {
        row["session_label"]: row
        for row in fixture["session_windows"][destination_calendar]
    }
    streams = {item["feature_id"]: item for item in manifest["reference_streams"]}
    selected_rows: list[dict[str, Any]] = []
    for feature_id, rows in fixture["reference_rows"].items():
        stream = streams[feature_id]
        validate_reference_availability_rows(
            {
                "source": stream["source"],
                "availability": stream["availability_identity"],
            },
            rows,
        )
        source_sessions = {
            row["session_label"]: row
            for row in fixture["session_windows"][stream["calendar_id"]]
        }
        by_session: dict[str, list[Mapping[str, Any]]] = {}
        for row in rows:
            source_session = source_sessions.get(row["source_session_label"])
            source_kind = stream["source"]["kind"]
            event = _utc_epoch_ns(row["event_timestamp"], node="event_timestamp")
            event_valid = source_session is not None and (
                row["event_timestamp"] == source_session["close_timestamp"]
                if source_kind == "provider_bars"
                else _utc_epoch_ns(
                    source_session["open_timestamp"], node="open_timestamp"
                )
                <= event
                <= _utc_epoch_ns(
                    source_session["close_timestamp"], node="close_timestamp"
                )
            )
            if not event_valid:
                raise ContractSemanticError(
                    "V230_REFERENCE_SESSION_EVIDENCE_INVALID",
                    f"reference_rows.{feature_id}",
                    "reference row must bind its source-calendar close",
                )
            if _utc_epoch_ns(
                row["available_timestamp"], node="available_timestamp"
            ) < _utc_epoch_ns(row["event_timestamp"], node="event_timestamp"):
                raise ContractSemanticError(
                    "V230_REFERENCE_AVAILABILITY_PRECEDES_EVENT",
                    f"reference_rows.{feature_id}.available_timestamp",
                    "available time cannot precede event time",
                )
            by_session.setdefault(row["source_session_label"], []).append(row)
        for session_label, candidates in by_session.items():
            ordered = sorted(
                candidates,
                key=lambda row: (
                    -_utc_epoch_ns(
                        row["available_timestamp"], node="available_timestamp"
                    ),
                    -_utc_epoch_ns(row["event_timestamp"], node="event_timestamp"),
                    row["source_row_id"],
                ),
            )
            newest = ordered[0]
            destination = destination_sessions.get(session_label)
            if destination is None:
                selected = newest
                destination_label = None
                destination_open = None
                cutoff = None
                eligible = False
                reason = "destination_session_missing"
            else:
                destination_label = session_label
                destination_open = destination["open_timestamp"]
                cutoff_dt = _timestamp(
                    destination_open,
                    code="V230_DESTINATION_OPEN_INVALID",
                    node="destination_open_timestamp",
                ) - timedelta(seconds=1)
                cutoff = cutoff_dt.isoformat().replace("+00:00", "Z")
                eligible_candidates = [
                    row
                    for row in ordered
                    if _utc_epoch_ns(
                        row["available_timestamp"], node="available_timestamp"
                    )
                    <= _utc_epoch_ns(cutoff, node="order_cutoff_timestamp")
                ]
                selected = eligible_candidates[0] if eligible_candidates else newest
                eligible = bool(eligible_candidates)
                reason = (
                    "eligible_available_by_cutoff"
                    if eligible
                    else "available_after_cutoff"
                )
            selected_rows.append(
                {
                    "feature_id": feature_id,
                    "source_row_id": selected["source_row_id"],
                    "source_session_label": session_label,
                    "destination_session_label": destination_label,
                    "order_cutoff_timestamp": cutoff,
                    "destination_open_timestamp": destination_open,
                    "selected_event_timestamp": selected["event_timestamp"],
                    "selected_available_timestamp": selected["available_timestamp"],
                    "eligible": eligible,
                    "reason": reason,
                }
            )
    return sorted(
        selected_rows, key=lambda row: (row["feature_id"], row["source_session_label"])
    )


def validate_mdb_v3_replay(
    manifest: Mapping[str, Any], fixture: Mapping[str, Any]
) -> None:
    seal = manifest["seal"]
    if set(seal) != {
        "state",
        "descriptor_version",
        "canonicalization",
        "unicode_policy",
        "hash_algorithm",
        "content_hash",
    }:
        raise ContractSemanticError(
            "V230_SEAL_SHAPE_INVALID",
            "market_data_bundle.seal",
            "seal fields must be exact",
        )
    if (
        seal["state"] != "sealed"
        or seal["canonicalization"] != "rfc8785-jcs"
        or seal["unicode_policy"] != "reject_non_nfc"
        or seal["hash_algorithm"] != "sha256"
    ):
        raise ContractSemanticError(
            "V230_SEAL_POLICY_INVALID",
            "market_data_bundle.seal",
            "seal policy is invalid",
        )
    if "content_hash" in manifest or "seal_state" in manifest["lineage"]:
        raise ContractSemanticError(
            "V230_SEAL_DUPLICATE_IDENTITY",
            "market_data_bundle",
            "seal identity must have one authority",
        )
    table_ids: set[str] = set()
    table_hashes: dict[str, str] = {}
    for table in _flatten_tables(manifest):
        table_id = table["table_id"]
        if table_id in table_ids:
            raise ContractSemanticError(
                "V230_TABLE_ID_DUPLICATE", "market_data_bundle.tables", table_id
            )
        table_ids.add(table_id)
        if table["logical_rows_hash_algorithm"] != "arrow-logical-row-sha256.v1":
            raise ContractSemanticError(
                "V230_TABLE_HASH_ALGORITHM_INVALID",
                table_id,
                "unsupported logical row hash",
            )
        rows = _fixture_rows_for_table(fixture, table_id)
        if len(rows) != table["row_count"]:
            raise ContractSemanticError(
                "V230_TABLE_ROW_COUNT_MISMATCH", table_id, "row count mismatch"
            )
        actual_hash = logical_rows_hash(rows, table["ordered_fields"])
        if actual_hash != table["logical_rows_hash"]:
            raise ContractSemanticError(
                "V230_TABLE_LOGICAL_HASH_MISMATCH", table_id, "logical rows changed"
            )
        table_hashes[table_id] = actual_hash
    if set(manifest["lineage"]["source_units"]) != table_ids:
        raise ContractSemanticError(
            "V230_SOURCE_UNIT_SET_MISMATCH",
            "market_data_bundle.lineage.source_units",
            "source units must cover tables exactly",
        )
    for table_id, units in manifest["lineage"]["source_units"].items():
        if len(units) != 1 or units[0]["logical_rows_hash"] != table_hashes[table_id]:
            raise ContractSemanticError(
                "V230_SOURCE_UNIT_HASH_MISMATCH",
                table_id,
                "source unit must bind recomputed logical rows",
            )
    execution_hash = table_hashes["execution_rows"]
    if manifest["lineage"]["execution"]["source_hash"] != execution_hash:
        raise ContractSemanticError(
            "V230_EXECUTION_LINEAGE_MISMATCH",
            "market_data_bundle.lineage.execution",
            "execution source hash mismatch",
        )
    for feature_id, stream in (
        (item["feature_id"], item) for item in manifest["reference_streams"]
    ):
        table_id = f"reference_rows.{feature_id}"
        lineage = manifest["lineage"]["references"].get(feature_id)
        if (
            lineage is None
            or lineage["source_hash"] != table_hashes[table_id]
            or lineage["connector_id"] != stream["connector_id"]
        ):
            raise ContractSemanticError(
                "V230_REFERENCE_LINEAGE_MISMATCH",
                table_id,
                "reference lineage mismatch",
            )
    for calendar_id, calendar in manifest["calendars"].items():
        if (
            calendar["calendar_id"] != calendar_id
            or calendar["session_window_table"] != calendar_id
            or calendar["logical_rows_hash"]
            != table_hashes[f"session_windows.{calendar_id}"]
        ):
            raise ContractSemanticError(
                "V230_CALENDAR_LINEAGE_MISMATCH",
                calendar_id,
                "calendar lineage mismatch",
            )
    expected = _expected_eligibility_rows(manifest, fixture)
    actual = sorted(
        fixture["eligibility_mapping"],
        key=lambda row: (row["feature_id"], row["source_session_label"]),
    )
    if actual != expected:
        raise ContractSemanticError(
            "V230_ELIGIBILITY_RECOMPUTE_MISMATCH",
            "market_data_bundle.tables.eligibility_mapping",
            "eligibility mapping is not independently reproducible",
        )
    recomputed = market_data_bundle_seal_hash(manifest)
    if seal["content_hash"] != recomputed:
        raise ContractSemanticError(
            "V230_BUNDLE_SEAL_HASH_MISMATCH",
            "market_data_bundle.seal.content_hash",
            "canonical descriptor hash mismatch",
        )
    if manifest["bundle_id"] != f"mdbv3-sha256-{recomputed}":
        raise ContractSemanticError(
            "V230_BUNDLE_ID_MISMATCH",
            "market_data_bundle.bundle_id",
            "bundle ID must use the full seal hash",
        )


def tampered(value: Mapping[str, Any]) -> dict[str, Any]:
    return deepcopy(dict(value))
