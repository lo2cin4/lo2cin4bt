"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional

from runtime_contracts.calendar_windows import calendar_registration, source_session_column_for_calendar

from runtime_contracts.provider_authority import (
    MarketDataContractError,
    provider_connector_authority,
)
from utils.path_resolver import resolve_input_path

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403
from .market_data_loader_support import (
    _CSV_BATCH_ROWS,
    _CSV_MAX_DECODED_BATCH_BYTES,
)

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"


class _ReferenceIngressMixin:
    def _provider_reference_request(self, feature: Mapping[str, Any]) -> Dict[str, Any]:
        source = dict(feature.get("source") or {})
        window = dict(source.get("window") or {})
        bar_spec = dict(feature.get("bar_spec") or {})
        availability = dict(feature.get("availability") or {})
        feature_id = str(feature.get("feature_id") or "")
        provider = str(source.get("provider_id") or "")
        connector_id = str(provider_connector_authority(provider)["connector_id"])
        request_id = uuid.uuid4().hex
        request = {
            "request_id": request_id,
            "provider_id": provider,
            "connector_id": connector_id,
            "stream_role": "reference",
            "canonical_source_id": feature_id,
            "window": {
                "start": str(window.get("start") or ""),
                "end_exclusive": str(window.get("end_exclusive") or ""),
                "boundary": "left_closed_right_open",
            },
            "symbols": [str(source.get("symbol") or "")],
            "bar_spec": bar_spec,
            "price_basis": str(feature.get("price_basis") or "raw"),
            "source_calendar_id": str(feature.get("calendar_id") or ""),
            "native_timezone": str(feature.get("timezone") or ""),
            "feature_id": feature_id,
            "availability_assumption": self._provider_reference_transport_availability(
                availability,
                feature_id=feature_id,
                provider=provider,
            ),
            "cancellation_token_id": f"{provider}-reference-{request_id}",
        }
        request_coverage = self._validated_xm2c_stream_coverage(
            feature.get("request_coverage")
        )
        if request_coverage is not None:
            request["request_coverage"] = request_coverage
        return request

    @staticmethod
    def _provider_reference_transport_availability(
        availability: Mapping[str, Any],
        *,
        feature_id: str,
        provider: str,
    ) -> Dict[str, Any]:
        """Translate public evidence identity into the sealed transport contract."""

        public_model = str(availability.get("model") or "")
        transport_model = {
            "provider_session_close_plus_assumed_lag": (
                "source_session_close_plus_lag",
                "elapsed_after_source_session_close",
            ),
            "provider_bar_close_plus_assumed_lag": (
                "source_bar_close_plus_lag",
                "elapsed_after_source_bar_close",
            ),
        }.get(public_model)
        if transport_model is None:
            raise MarketDataContractError(
                "external_feature_availability_invalid",
                "provider reference availability model is unsupported",
                provider=provider,
                details={"feature_id": feature_id},
            )
        lag = str(availability.get("lag") or "")
        unit = "second" if lag.startswith("PT") and lag.endswith("S") else None
        if lag.startswith("PT") and lag.endswith("M"):
            unit = "minute"
        raw_value = lag[2:-1] if unit is not None else ""
        if not raw_value.isdigit():
            raise MarketDataContractError(
                "external_feature_availability_invalid",
                "provider reference lag must use a whole-number PTnS or PTnM value",
                provider=provider,
                details={"feature_id": feature_id},
            )
        return {
            "model": transport_model[0],
            "lag": {"value": int(raw_value), "unit": unit},
            "lag_semantics": transport_model[1],
            "identity_component": str(availability.get("identity_component") or ""),
        }

    def _collect_v3_file_reference_descriptor(
        self,
        *,
        feature: Mapping[str, Any],
        config_file_path: Optional[str],
        window: Mapping[str, Any],
        execution_calendar_id: str,
        execution_session_windows: list[Mapping[str, Any]],
        cancellation_check: Callable[[], bool],
        observer: IngressHandoffMetadataBudget,
        owned_roots: list[Path],
        progress_callback: Callable[[Dict[str, Any]], None] | None = None,
    ) -> Dict[str, Any]:
        source = dict(feature.get("source") or {})
        feature_id = str(feature.get("feature_id") or "")
        source_window = source.get("window")
        ingress_window = dict(source_window) if isinstance(source_window, Mapping) else dict(window)
        request_coverage = self._validated_xm2c_stream_coverage(
            feature.get("request_coverage")
        )
        resolved = resolve_input_path(
            str(source.get("path") or ""),
            repo_root=self.repo_root,
            config_file_path=config_file_path,
        )
        suffix = resolved.path.suffix.lower()
        if suffix in {".xls", ".xlsx"}:
            sheet = str(source.get("sheet") or "").strip()
            if not sheet:
                raise MarketDataContractError(
                    "spreadsheet_reference_sheet_required",
                    "Spreadsheet external features require source.sheet",
                    provider="xlsx",
                    details={"feature_id": feature_id},
                )
            request_id = uuid.uuid4().hex
            return self._collect_v3_provider_descriptor(
                request={
                    "schema_version": "python_connector_request.v1",
                    "request_id": request_id,
                    "provider_id": "xlsx",
                    "connector_id": "xlsx_python_v1",
                    "stream_role": "reference",
                    "canonical_source_id": feature_id,
                    "source_kind": "local_file",
                    "source_path": str(resolved.path),
                    "window": dict(ingress_window),
                    "symbols": [feature_id.upper()],
                    "bar_spec": dict(feature.get("bar_spec") or {}),
                    "price_basis": "raw",
                    "source_calendar_id": str(feature.get("calendar_id") or ""),
                    "native_timezone": str(feature.get("timezone") or ""),
                    "availability_assumption": {
                        "model": "explicit_column",
                        "lag": "PT0S",
                        "lag_semantics": "not_applicable_explicit_column",
                        "identity_component": "explicit_available_time",
                        "event_time_field": "native_event_key",
                        "available_time_field": "native_available_key",
                    },
                    "feature_id": feature_id,
                    "provider_options": {
                        "path": str(resolved.path),
                        "sheet": sheet,
                        "event_time_column": str(source.get("event_time_column") or ""),
                        "available_time_column": str(
                            source.get("available_time_column") or ""
                        ),
                        "value_column": str(feature.get("field") or ""),
                    },
                    "cancellation_token_id": f"xlsx-reference-{request_id}",
                },
                provider="xlsx",
                feature_spec=feature,
                observer=observer,
                owned_roots=owned_roots,
                cancellation_check=cancellation_check,
                progress_callback=progress_callback,
            )
        connector_id = "csv_rust_v1" if suffix == ".csv" else "parquet_rust_v1"
        provider_id = "csv" if suffix == ".csv" else "parquet"
        issued, root = self._issue_v3_ingress_capability(
            stream_role="reference",
            canonical_source_id=feature_id,
            owned_roots=owned_roots,
        )
        ingress_path = root / "raw.parquet"
        payload = {
            "schema_version": f"{provider_id}_market_data_ingress_request.v1",
            "connector_id": connector_id,
            "stream_role": "reference",
            "mode": "reference_table",
            "source_identity": {
                "source_id": feature_id,
                "provider_id": provider_id,
                "connector_id": connector_id,
            },
            "source_path": str(resolved.path),
            "window": dict(ingress_window),
            "reference": {
                "feature_id": feature_id,
                "source_calendar_id": str(feature.get("calendar_id") or ""),
                "timezone": str(feature.get("timezone") or ""),
                "columns": {
                    "event_timestamp": str(source.get("event_time_column") or ""),
                    "available_timestamp": str(
                        source.get("available_time_column") or ""
                    ),
                    "symbol": (
                        str(source.get("symbol_column") or "__feature_id__")
                        if provider_id == "csv"
                        else "ticker"
                    ),
                    "value": str(feature.get("field") or ""),
                    "source_session_label": (
                        str(source.get("session_column") or source_session_column_for_calendar(str(feature.get("calendar_id") or "")))
                        if provider_id == "csv"
                        else "source_day"
                    ),
                    "source_row_id": (
                        str(source.get("row_id_column") or "__row_ordinal__")
                        if provider_id == "csv"
                        else "row_id"
                    ),
                },
                "availability_identity": {
                    key: dict(feature.get("availability") or {}).get(key)
                    for key in (
                        "model",
                        "lag",
                        "lag_semantics",
                        "identity_component",
                        "event_time_field",
                        "available_time_field",
                        "max_age",
                    )
                },
            },
            "ingress_path": str(ingress_path),
            "batch_rows": _CSV_BATCH_ROWS,
            "max_decoded_batch_bytes": _CSV_MAX_DECODED_BATCH_BYTES,
            "ownership_capability": issued,
            "cancellation": {
                "token_id": f"{provider_id}-reference-{uuid.uuid4().hex}",
                "checkpoint": "between_batches",
            },
        }
        if request_coverage is not None:
            payload["request_coverage"] = request_coverage
        from runtime_transport import rust_core_bridge as rust_bridge

        run_ingress = (
            rust_bridge.run_csv_market_data_ingress_via_cli
            if connector_id == "csv_rust_v1"
            else rust_bridge.run_parquet_market_data_ingress_via_cli
        )
        if progress_callback is not None:
            progress_callback({"kind": "request_started", "subject": feature_id, "stream_role": "reference"})
        ingress_kwargs: Dict[str, Any] = {"metadata_observer": observer}
        if progress_callback is not None:
            ingress_kwargs["progress_callback"] = lambda raw: progress_callback(
                {
                    "kind": "page",
                    "subject": feature_id,
                    "stream_role": "reference",
                    "pages": raw.get("pages_completed"),
                    "total_pages": raw.get("total_pages"),
                    "rows": raw.get("rows_completed"),
                }
            )
        result = run_ingress(payload, **ingress_kwargs)
        if progress_callback is not None:
            progress_callback(
                {
                    "kind": "request_completed",
                    "subject": feature_id,
                    "stream_role": "reference",
                    "rows": result.get("rows_completed") or result.get("row_count"),
                    "pages": result.get("pages_completed"),
                }
            )
        descriptor = self._result_descriptor(
            result,
            issued=issued,
            issued_root=root,
            feature_spec=feature,
        )
        if request_coverage is not None:
            descriptor["request_coverage"] = request_coverage
        if not descriptor["session_windows"]:
            # The sealed execution and reference artifacts must share the
            # exact same calendar window authority.  A local reference file
            # may begin later (or contain an older history tail) than the
            # requested backtest window; deriving session metadata from the
            # observed rows would therefore create a different session table
            # and make the atomic seal reject an otherwise valid handoff.
            # Rust still enforces row coverage while consuming the sealed
            # artifact, so the descriptor must use the declared window here.
            registered_mode = (feature.get("alignment") or {}).get("session_relation") == "previous_source_session"
            schedule_window = ingress_window if registered_mode else window
            declared_start = str(schedule_window.get("start") or "")
            declared_end = str(schedule_window.get("end_exclusive") or "")
            if not declared_start or not declared_end:
                raise MarketDataContractError(
                    "ingress_session_window_missing",
                    "file reference ingress requires a declared execution window",
                    provider=provider_id,
                )
            descriptor["session_windows"] = self._materialize_v3_session_metadata(
                calendar_id=str(feature.get("calendar_id") or ""),
                start=declared_start,
                end_exclusive=declared_end,
                observer=observer,
                canonical_source_id=feature_id,
            )
            entry = calendar_registration(feature.get("calendar_id"))
            if entry.resolver == "observed_dates":
                descriptor["calendar_rules_version"] = entry.version
        self._bind_v3_reference_calendar(descriptor, feature, ingress_window)
        self._reserve_v3_descriptor_metadata(
            descriptor,
            observer=observer,
            item_kind="artifact_descriptor",
            canonical_source_id=feature_id,
        )
        if progress_callback is not None:
            progress_callback(
                {
                    "kind": "stream_validated",
                    "subject": feature_id,
                    "stream_role": "reference",
                    "rows": descriptor.get("row_count"),
                }
            )
        return descriptor
