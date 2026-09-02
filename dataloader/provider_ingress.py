"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

import hashlib
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Mapping

import pandas as pd

from runtime_contracts.provider_authority import (
    MarketDataContractError,
    provider_connector_authority,
    require_explicit_provider_window,
)

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class _ProviderIngressMixin:
    def _collect_v3_provider_descriptor(
        self,
        *,
        request: Dict[str, Any],
        provider: str,
        feature_spec: Mapping[str, Any] | None,
        observer: IngressHandoffMetadataBudget,
        owned_roots: list[Path],
        cancellation_check: Callable[[], bool],
        progress_callback: Callable[[Dict[str, Any]], None] | None = None,
    ) -> Dict[str, Any]:
        stream_role = "reference" if feature_spec is not None else "execution"
        source_id = str(request["canonical_source_id"])
        issued, root = self._issue_v3_ingress_capability(
            stream_role=stream_role,
            canonical_source_id=source_id,
            owned_roots=owned_roots,
        )
        request = {**request, "ownership_capability": issued}
        if provider in {"binance", "coinbase"}:
            # These providers are Rust-owned at the network boundary.  Do not
            # dynamically import a retired Python connector (or create a
            # second transport path) just because the generic descriptor flow
            # is shared with Python providers.
            from runtime_transport import rust_core_bridge as rust_bridge

            root.mkdir(parents=True, exist_ok=True)
            payload = self._native_provider_ingress_payload(
                request, provider=provider, output_root=root
            )
            native_ingress = getattr(
                rust_bridge, f"run_{provider}_market_data_ingress_via_cli"
            )
            native_kwargs: Dict[str, Any] = {
                "timeout": self._native_provider_timeout(request, provider=provider),
            }
            if progress_callback is not None:
                def native_progress(raw: Dict[str, Any]) -> None:
                    progress_callback(
                        {
                            "kind": "page",
                            "provider": provider,
                            "subject": source_id,
                            "stream_role": stream_role,
                            "pages": raw.get("pages_completed"),
                            "total_pages": raw.get("total_pages"),
                            "rows": raw.get("rows_completed"),
                        }
                    )

                native_kwargs["progress_callback"] = native_progress
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "request_started",
                        "provider": provider,
                        "subject": source_id,
                        "stream_role": stream_role,
                    }
                )
            result = native_ingress(payload, **native_kwargs)
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "request_completed",
                        "provider": provider,
                        "subject": source_id,
                        "stream_role": stream_role,
                        "rows": result.get("rows_completed"),
                        "pages": result.get("pages_completed"),
                    }
                )
            published_path = Path(str(result.get("ingress_path") or ""))
            try:
                published_resolved = published_path.resolve(strict=True)
            except (OSError, RuntimeError) as exc:
                raise MarketDataContractError(
                    "native_provider_artifact_invalid",
                    "native provider ingress did not publish a readable artifact",
                    provider=provider,
                ) from exc
            if published_resolved.parent != root.resolve():
                raise MarketDataContractError(
                    "native_provider_artifact_outside_capability",
                    "native provider artifact escaped its allocator-issued root",
                    provider=provider,
                    details={"artifact_path": str(published_resolved)},
                )
            result = {
                **result,
                "ingress_artifact_hash": str(_sha256_file(published_resolved)),
            }
        else:
            import importlib

            module = importlib.import_module(
                f"dataloader.connectors.{provider}_connector"
            )
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "request_started",
                        "provider": provider,
                        "subject": source_id,
                        "stream_role": stream_role,
                    }
                )
            result = module.run_ingress(
                request,
                scratch_root=root / "scratch",
                output_root=root,
                cancellation_check=cancellation_check,
                metadata_observer=observer,
            )
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "request_completed",
                        "provider": provider,
                        "subject": source_id,
                        "stream_role": stream_role,
                        "rows": result.get("rows_completed") or result.get("row_count"),
                        "pages": result.get("pages_completed"),
                    }
                )
        descriptor = self._result_descriptor(
            result,
            issued=issued,
            issued_root=root,
            feature_spec=feature_spec,
        )
        if not descriptor["session_windows"]:
            window = dict(request.get("window") or {})
            descriptor["session_windows"] = self._materialize_v3_session_metadata(
                calendar_id=str(request.get("source_calendar_id") or ""),
                start=str(window.get("start") or ""),
                end_exclusive=str(window.get("end_exclusive") or ""),
                observer=observer,
                canonical_source_id=source_id,
            )
        self._reserve_v3_descriptor_metadata(
            descriptor,
            observer=observer,
            item_kind="artifact_descriptor",
            canonical_source_id=source_id,
        )
        if progress_callback is not None:
            progress_callback(
                {
                    "kind": "stream_validated",
                    "provider": provider,
                    "subject": source_id,
                    "stream_role": stream_role,
                    "rows": descriptor.get("row_count"),
                }
            )
        return descriptor

    @staticmethod
    def _native_provider_ingress_payload(
        request: Mapping[str, Any], *, provider: str, output_root: Path
    ) -> Dict[str, Any]:
        bar_spec = dict(request.get("bar_spec") or {})
        step = bar_spec.get("step")
        unit = str(bar_spec.get("unit") or "")
        if not isinstance(step, int) or isinstance(step, bool) or step <= 0:
            raise MarketDataContractError(
                "unsupported_timeframe",
                "native provider ingress requires a positive bar step",
                provider=provider,
            )
        unit_suffix = {"second": "s", "minute": "m", "hour": "h", "day": "d"}.get(unit)
        if unit_suffix is None:
            raise MarketDataContractError(
                "unsupported_timeframe",
                "native provider ingress requires a supported time unit",
                provider=provider,
                details={"unit": unit},
            )
        interval = f"{step}{unit_suffix}"
        symbols = [str(symbol) for symbol in request.get("symbols") or []]
        if not symbols:
            raise MarketDataContractError(
                "missing_symbols",
                "native provider ingress requires symbols",
                provider=provider,
            )
        start = str((request.get("window") or {}).get("start") or "")
        end = str((request.get("window") or {}).get("end_exclusive") or "")
        token = str(
            request.get("cancellation_token_id") or request.get("request_id") or ""
        )
        payload: Dict[str, Any] = {
            "schema_version": f"{provider}_market_data_ingress_request.v1",
            "provider_id": provider,
            "connector_id": str(request.get("connector_id") or ""),
            "stream_role": str(request.get("stream_role") or "execution"),
            "symbols": symbols,
            "source_identity": str(request.get("canonical_source_id") or ""),
            "start": start,
            "end": end,
            "batch_rows": 8192,
            "max_live_bytes": 64 * 1024 * 1024,
            "max_attempts": 3,
            "cancellation": {"token_id": token, "checkpoint": "between_batches"},
            "output_path": str((output_root / f"{provider}-native.parquet").resolve()),
        }
        if payload["stream_role"] == "reference":
            feature_id = str(request.get("feature_id") or request.get("canonical_source_id") or "")
            if not feature_id:
                raise MarketDataContractError(
                    "reference_feature_identity_missing",
                    "native provider reference ingress requires feature_id",
                    provider=provider,
                )
            payload["feature_id"] = feature_id
            payload["reference"] = {
                "feature_id": feature_id,
                "symbol": symbols[0],
                "source_calendar_id": str(request.get("source_calendar_id") or ""),
                "timezone": str(request.get("native_timezone") or ""),
                "field": "close",
                "availability": dict(request.get("availability_assumption") or {}),
            }
        if provider == "binance":
            payload["interval"] = interval
        else:
            seconds = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}[
                unit
            ] * step
            payload["product_ids"] = symbols
            payload["granularity_seconds"] = seconds
        return payload

    @staticmethod
    def _native_provider_timeout(request: Mapping[str, Any], *, provider: str) -> int:
        """Give Rust-owned historical downloads a bounded, size-aware deadline.

        A fixed two-minute subprocess deadline is sufficient for a short live
        request but incorrectly aborts multi-year minute data while the
        connector is still making valid progress.  The deadline scales with
        the certified request page count and remains capped so a stalled
        provider cannot hold a worker indefinitely.
        """
        if provider not in {"binance", "coinbase"}:
            return 120
        window = request.get("window")
        bar_spec = request.get("bar_spec")
        if not isinstance(window, Mapping) or not isinstance(bar_spec, Mapping):
            return 120
        try:
            start = pd.Timestamp(str(window["start"])).tz_convert("UTC")
            end = pd.Timestamp(str(window["end_exclusive"])).tz_convert("UTC")
            step = int(bar_spec["step"])
            unit = str(bar_spec["unit"])
            seconds_per_unit = {
                "second": 1,
                "minute": 60,
                "hour": 3_600,
                "day": 86_400,
            }[unit]
            interval_seconds = step * seconds_per_unit
            total_seconds = max(0, int((end - start).total_seconds()))
            pages = max(
                1, (total_seconds + interval_seconds * 999) // (interval_seconds * 1000)
            )
        except (KeyError, TypeError, ValueError, OverflowError):
            return 120
        # One second per 1,000-row page is deliberately conservative for the
        # public historical endpoint; the cap is still finite and bounded.
        return min(1_800, max(120, 120 + pages))

    @staticmethod
    def _connector_window(spec: Dict[str, Any], *, provider: str) -> Dict[str, str]:
        if provider == "xlsx":
            start_raw = spec.get("start_date")
            end_raw = spec.get("end_date")
            if not start_raw or not end_raw:
                raise MarketDataContractError(
                    "request_range_missing",
                    "xlsx target connector requires explicit start_date and end_date",
                    provider=provider,
                    details={"connector_id": "xlsx_python_v1"},
                )
        else:
            start_raw, end_raw = require_explicit_provider_window(
                spec, provider=provider
            )

        def as_utc_text(value: Any) -> str:
            timestamp = pd.Timestamp(str(value))
            if timestamp.tzinfo is None:
                timestamp = timestamp.tz_localize("UTC")
            else:
                timestamp = timestamp.tz_convert("UTC")
            return timestamp.isoformat().replace("+00:00", "Z")

        start = as_utc_text(start_raw)
        end = as_utc_text(end_raw)
        if start >= end:
            raise MarketDataContractError(
                "request_range_invalid",
                "provider history request requires end after start",
                provider=provider,
                details={
                    "connector_id": provider_connector_authority(provider)[
                        "connector_id"
                    ]
                },
            )
        return {
            "start": start,
            "end_exclusive": end,
            "boundary": "left_closed_right_open",
        }

    @staticmethod
    def _python_provider_ingress_request(
        spec: Dict[str, Any],
        *,
        provider: str,
        connector_id: str,
    ) -> Dict[str, Any]:
        stream = spec.get("execution_stream")
        session_model = spec.get("session_model")
        if not isinstance(stream, dict) or not isinstance(session_model, dict):
            raise MarketDataContractError(
                "execution_contract_invalid",
                "Rust-sealed provider route requires execution_stream and session_model",
                provider=provider,
                details={"connector_id": connector_id},
            )
        bar_spec = stream.get("bar_spec")
        if not isinstance(bar_spec, dict):
            raise MarketDataContractError(
                "execution_contract_invalid",
                "Rust-sealed provider route requires bar_spec",
                provider=provider,
                details={"connector_id": connector_id},
            )
        symbols = spec.get("symbols")
        if not isinstance(symbols, list) or not symbols:
            raise MarketDataContractError(
                "missing_symbols",
                f"{provider} requires symbols",
                provider=provider,
                details={"connector_id": connector_id},
            )
        request_id = uuid.uuid4().hex
        request = {
            "request_id": request_id,
            "provider_id": provider,
            "connector_id": connector_id,
            "stream_role": "execution",
            "canonical_source_id": str(stream.get("stream_id") or "execution"),
            "window": _ProviderIngressMixin._connector_window(spec, provider=provider),
            "symbols": [str(symbol) for symbol in symbols],
            "bar_spec": dict(bar_spec),
            "price_basis": str(spec.get("adjustment_policy") or ""),
            "source_calendar_id": str(session_model.get("calendar_id") or ""),
            "native_timezone": str(session_model.get("timezone") or ""),
            "provider_options": dict(spec.get("provider_options") or {}),
            "cancellation_token_id": f"{provider}-{request_id}",
            "start_policy": str(spec.get("start_policy") or ""),
        }
        if provider == "xlsx":
            request["execution_contract"] = "canonical_ohlcv_v1"
        return request
