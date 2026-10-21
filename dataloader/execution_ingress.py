"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional

import pandas as pd

from runtime_contracts.provider_authority import (
    MarketDataContractError,
    canonical_file_source_id,
    file_connector_authority,
)
from utils.path_resolver import resolve_input_path

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403
from .market_data_loader_support import (
    _CSV_BATCH_ROWS,
    _CSV_MAX_DECODED_BATCH_BYTES,
    _CSV_OHLCV_FIELDS,
    _canonical_file_execution_stream,
)

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"


class _ExecutionIngressMixin:
    @staticmethod
    def _file_execution_window(spec: Mapping[str, Any]) -> Dict[str, str]:
        start_raw = spec.get("start") or spec.get("start_date")
        end_raw = spec.get("end") or spec.get("end_date")
        if not start_raw or not end_raw:
            raise MarketDataContractError(
                "request_range_missing",
                "file execution requires explicit start_date and end_date",
                provider="file_source",
            )

        def utc_text(value: Any) -> str:
            timestamp = pd.Timestamp(str(value))
            timestamp = (
                timestamp.tz_localize("UTC")
                if timestamp.tzinfo is None
                else timestamp.tz_convert("UTC")
            )
            return timestamp.isoformat().replace("+00:00", "Z")

        start = utc_text(start_raw)
        end_exclusive = utc_text(end_raw)
        if start >= end_exclusive:
            raise MarketDataContractError(
                "request_range_invalid",
                "file execution requires end_date after start_date",
                provider="file_source",
            )
        return {
            "start": start,
            "end_exclusive": end_exclusive,
            "boundary": "left_closed_right_open",
        }

    def _collect_v3_file_execution_descriptor(
        self,
        *,
        spec: Dict[str, Any],
        config_file_path: Optional[str],
        cancellation_check: Callable[[], bool],
        observer: IngressHandoffMetadataBudget,
        owned_roots: list[Path],
        progress_callback: Callable[[Dict[str, Any]], None] | None = None,
    ) -> Dict[str, Any]:
        symbols = spec.get("symbols")
        execution_stream = spec.get("execution_stream")
        session_model = spec.get("session_model")
        session_window_authority = spec.get("session_window_authority")
        if not isinstance(symbols, list) or not symbols:
            raise MarketDataContractError(
                "file_execution_symbols_required",
                "file execution requires at least one symbol",
                provider="file_source",
            )
        if not isinstance(execution_stream, dict) or not isinstance(
            session_model, dict
        ):
            raise MarketDataContractError(
                "file_execution_contract_invalid",
                "file execution requires execution_stream and session_model",
                provider="file_source",
            )

        paths: set[Path] = set()
        suffixes: set[str] = set()
        sheets: set[str] = set()
        field_paths: Dict[str, Dict[str, str]] = {}
        for field in _CSV_OHLCV_FIELDS:
            raw = spec.get(field)
            field_spec = {"path": raw} if isinstance(raw, str) else raw
            if not isinstance(field_spec, dict):
                raise MarketDataContractError(
                    "file_execution_ohlcv_columns_required",
                    "file execution requires open, high, low, close and volume sources",
                    provider="file_source",
                    details={"field": field},
                )
            resolved = resolve_input_path(
                str(field_spec.get("path") or ""),
                repo_root=self.repo_root,
                config_file_path=config_file_path,
            )
            suffix = resolved.path.suffix.lower()
            if suffix == ".pq":
                suffix = ".parquet"
            paths.add(resolved.path)
            suffixes.add(suffix)
            sheets.add(str(field_spec.get("sheet") or ""))
            field_paths[field] = {
                "path": str(resolved.path),
                "format": suffix.removeprefix("."),
                "time_column": str(field_spec.get("time_column") or "Time"),
            }
        if len(suffixes) != 1 or next(iter(suffixes)) not in {
            ".csv",
            ".parquet",
            ".xlsx",
            ".xls",
        }:
            raise MarketDataContractError(
                "mixed_file_connector_manifest",
                "one execution manifest must use exactly one certified file connector",
                provider="file_source",
            )
        suffix = next(iter(suffixes))
        provider_id = canonical_file_source_id(suffix)
        authority = file_connector_authority(provider_id)
        connector_id = str(authority["connector_id"])
        stream_source = execution_stream.get("source")
        try:
            declared_source_id = canonical_file_source_id(
                str(
                    stream_source.get("provider_id")
                    if isinstance(stream_source, Mapping)
                    else ""
                )
            )
        except ValueError:
            declared_source_id = None
        if (
            not isinstance(stream_source, Mapping)
            or stream_source.get("kind") != "local_file"
            or declared_source_id != provider_id
        ):
            raise MarketDataContractError(
                "file_execution_source_identity_mismatch",
                "execution_stream local-file identity must match the selected connector",
                provider=provider_id,
                details={"connector_id": connector_id},
            )
        canonical_stream = _canonical_file_execution_stream(
            execution_stream,
            expected_connector_id=connector_id,
            expected_provider_id=provider_id,
        )
        stream_id = str(canonical_stream.get("stream_id") or "execution")
        window = self._file_execution_window(spec)
        request_coverage = self._validated_xm2c_stream_coverage(
            spec.get("request_coverage")
        )
        if cancellation_check():
            raise MarketDataContractError(
                "canceled_before_execution_ingress",
                "file execution ingress was canceled before connector work",
                provider=provider_id,
            )

        if provider_id == "xlsx":
            if len(paths) != 1 or len(sheets) != 1 or not next(iter(sheets)):
                raise MarketDataContractError(
                    "xlsx_execution_source_invalid",
                    "spreadsheet execution requires one source path and one sheet",
                    provider=provider_id,
                    details={"connector_id": connector_id},
                )
            request_id = uuid.uuid4().hex
            request = {
                "schema_version": "python_connector_request.v1",
                "request_id": request_id,
                "provider_id": provider_id,
                "connector_id": connector_id,
                "stream_role": "execution",
                "canonical_source_id": stream_id,
                "source_kind": "local_file",
                "window": window,
                "symbols": [str(symbol) for symbol in symbols],
                "bar_spec": dict(canonical_stream["bar_spec"]),
                "price_basis": str(spec.get("adjustment_policy") or "raw"),
                "source_calendar_id": str(session_model.get("calendar_id") or ""),
                "native_timezone": str(session_model.get("timezone") or ""),
                "provider_options": {
                    "path": str(next(iter(paths))),
                    "sheet": next(iter(sheets)),
                },
                "execution_contract": "canonical_ohlcv_v1",
                "cancellation_token_id": f"xlsx-execution-{request_id}",
            }
            if request_coverage is not None:
                request["request_coverage"] = request_coverage
            return self._collect_v3_provider_descriptor(
                request=request,
                provider=provider_id,
                feature_spec=None,
                observer=observer,
                owned_roots=owned_roots,
                cancellation_check=cancellation_check,
                progress_callback=progress_callback,
            )

        if not isinstance(session_window_authority, dict):
            raise MarketDataContractError(
                f"{provider_id}_execution_contract_invalid",
                "CSV and Parquet execution require session_window_authority",
                provider=provider_id,
                details={"connector_id": connector_id},
            )
        issued, root = self._issue_v3_ingress_capability(
            stream_role="execution",
            canonical_source_id=stream_id,
            owned_roots=owned_roots,
        )
        ingress_path = root / "raw.parquet"
        payload = {
            "schema_version": f"{provider_id}_market_data_ingress_request.v1",
            "connector_id": connector_id,
            "stream_role": "execution",
            "mode": "wide_ohlcv",
            "source_identity": {
                "source_id": stream_id,
                "provider_id": provider_id,
                "connector_id": connector_id,
            },
            "symbols": [str(symbol) for symbol in symbols],
            "field_paths": field_paths,
            "execution_stream": canonical_stream,
            "session_model": dict(session_model),
            "session_window_authority": dict(session_window_authority),
            "ingress_path": str(ingress_path),
            "batch_rows": _CSV_BATCH_ROWS,
            "max_decoded_batch_bytes": _CSV_MAX_DECODED_BATCH_BYTES,
            "cancellation": {
                "token_id": f"{provider_id}-execution-{uuid.uuid4().hex}",
                "checkpoint": "between_batches",
            },
        }
        from runtime_transport import rust_core_bridge as rust_bridge

        run_ingress = (
            rust_bridge.run_csv_market_data_ingress_via_cli
            if provider_id == "csv"
            else rust_bridge.run_parquet_market_data_ingress_via_cli
        )
        if progress_callback is not None:
            progress_callback({"kind": "request_started", "subject": stream_id, "stream_role": "execution"})
        ingress_kwargs: Dict[str, Any] = {"metadata_observer": observer}
        if progress_callback is not None:
            ingress_kwargs["progress_callback"] = lambda raw: progress_callback(
                {
                    "kind": "page",
                    "subject": stream_id,
                    "stream_role": "execution",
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
                    "subject": stream_id,
                    "stream_role": "execution",
                    "rows": result.get("rows_completed") or result.get("row_count"),
                    "pages": result.get("pages_completed"),
                }
            )
        descriptor = self._result_descriptor(
            result,
            issued=issued,
            issued_root=root,
            feature_spec=None,
            request_coverage=request_coverage,
        )
        descriptor["provider_id"] = provider_id
        descriptor["source_identity"] = {
            "schema_version": "connector_source_identity.v1",
            "stream_role": "execution",
            "source_kind": "local_file",
            "canonical_source_id": stream_id,
            "provider_id": provider_id,
            "connector_id": connector_id,
        }
        if not descriptor["session_windows"]:
            descriptor["session_windows"] = self._materialize_v3_session_metadata(
                calendar_id=str(session_model.get("calendar_id") or ""),
                start=window["start"],
                end_exclusive=window["end_exclusive"],
                observer=observer,
                canonical_source_id=stream_id,
            )
        self._reserve_v3_descriptor_metadata(
            descriptor,
            observer=observer,
            item_kind="artifact_descriptor",
            canonical_source_id=stream_id,
        )
        if progress_callback is not None:
            progress_callback(
                {
                    "kind": "stream_validated",
                    "subject": stream_id,
                    "stream_role": "execution",
                    "rows": descriptor.get("row_count"),
                }
            )
        return descriptor
