"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

import hashlib
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, Mapping

import pandas as pd
from runtime_contracts.calendar_windows import (
    CalendarWindowError,
    resolve_calendar_window,
    session_window_records,
)

from runtime_contracts.request_coverage import validate_request_coverage_contract

from runtime_contracts.provider_authority import (
    MarketDataContractError,
    provider_connector_authority,
    require_explicit_provider_window,
)

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403
from .market_data_loader_support import _atomic_json_bytes

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"



def _validate_provider_stream_coverage(value: Any) -> Dict[str, Any] | None:
    """Validate one opt-in stream object before any connector work starts."""
    if value is None:
        return None
    if not isinstance(value, Mapping):
        raise MarketDataContractError(
            "xm2c_request_coverage_invalid",
            "request_coverage must be an object",
            provider="market_data",
        )
    try:
        validate_request_coverage_contract(
            {"contract_version": "xm2c-1", "execution": dict(value), "references": {}}
        )
    except ValueError as exc:
        raise MarketDataContractError(
            "xm2c_request_coverage_invalid", str(exc), provider="market_data"
        ) from exc
    return dict(value)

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
        if provider == "yfinance":
            import os
            request["provider_source_cache_root"] = str(Path(os.environ.get("LO2CIN4BT_SOURCE_CACHE_ROOT") or (self.repo_root.parent / ".cache" / "provider_sources")) / "yfinance")
        issued, root = self._issue_v3_ingress_capability(
            stream_role=stream_role,
            canonical_source_id=source_id,
            owned_roots=owned_roots,
        )
        request = {**request, "ownership_capability": issued}
        cash_issued: Dict[str, Any] | None = None
        cash_root: Path | None = None
        cash_capability = request.get("cash_quantity_capability")
        if (
            stream_role == "execution"
            and isinstance(cash_capability, Mapping)
            and cash_capability.get("schema_version") in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}
        ):
            if provider not in {"yfinance", "binance", "coinbase"}:
                raise MarketDataContractError(
                    "cash_execution_evidence_provider_unsupported",
                    "cash v3 evidence is supported only by yfinance and Binance ingress",
                    provider=provider,
                )
            cash_issued, cash_root = self._issue_v3_ingress_capability(
                stream_role="execution",
                canonical_source_id=source_id,
                owned_roots=owned_roots,
            )
            request = {
                **request,
                "cash_evidence_ownership_capability": cash_issued,
                "cash_evidence_output_root": str(cash_root),
            }
        stock_issued = None
        stock_root = None
        if cash_issued is not None and isinstance(cash_capability.get("stock_price_basis_policy"), Mapping):
            stock_issued, stock_root = self._issue_v3_ingress_capability(stream_role="execution", canonical_source_id=source_id, owned_roots=owned_roots)
            request = {**request, "stock_basis_ownership_capability": stock_issued, "stock_basis_output_root": str(stock_root)}
        if request.get("request_coverage") is None and feature_spec is not None:
            request_coverage = _validate_provider_stream_coverage(
                feature_spec.get("request_coverage")
            )
            if request_coverage is not None:
                request["request_coverage"] = request_coverage
        if provider in {"binance", "coinbase"}:
            # These providers are Rust-owned at the network boundary.  Do not
            # dynamically import a retired Python connector (or create a
            # second transport path) just because the generic descriptor flow
            # is shared with Python providers.
            from runtime_transport import rust_core_bridge as rust_bridge

            root.mkdir(parents=True, exist_ok=True)
            if cash_issued is not None:
                Path(request["cash_evidence_output_root"]).mkdir(parents=True, exist_ok=True)
                window = dict(request.get("window") or {})
                try:
                    resolution = resolve_calendar_window(
                        str(request.get("source_calendar_id") or ""),
                        window["start"],
                        window["end_exclusive"],
                    )
                except (CalendarWindowError, KeyError, TypeError) as exc:
                    raise MarketDataContractError(
                        "cash_execution_evidence_session_metadata_invalid",
                        f"cash v3 native ingress requires official session metadata: {exc}",
                        provider=provider,
                    ) from exc
                request = {
                    **request,
                    "session_windows": session_window_records(resolution),
                    "calendar_rules_version": resolution.calendar_rules_version,
                }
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
            if cash_issued is not None and provider in {"binance", "coinbase"}:
                # The native tee derives one evidence row per accepted raw row.
                # Coinbase's transport result omits the already declared calendar metadata.
                result = {**result,
                    "session_windows": payload["session_windows"],
                    "calendar_rules_version": payload["calendar_rules_version"]}
                cash_artifact = result.get("cash_execution_evidence_artifact")
                if isinstance(cash_artifact, Mapping) and "row_count" not in cash_artifact:
                    result["cash_execution_evidence_artifact"] = {
                        **cash_artifact, "row_count": result.get("row_count", result.get("rows_completed"))}

            if ("account_inputs" in payload) != ("account_inputs" in result):
                raise MarketDataContractError(
                    "account_inputs_result_mismatch", "native account_inputs result does not match request", provider=provider,
                )
            if "account_inputs" in payload:
                account = result["account_inputs"]
                requested = payload["account_inputs"]
                if (
                    not isinstance(account, Mapping)
                    or account.get("schema_version") != requested["schema_version"]
                    or account.get("mark_interval") != requested["mark_interval"]
                    or account.get("start_ms") != pd.Timestamp(payload["start"]).value // 1_000_000
                    or account.get("end_exclusive_ms") != pd.Timestamp(payload["end"]).value // 1_000_000
                ):
                    raise MarketDataContractError(
                        "account_inputs_result_mismatch", "native account_inputs schema, interval or window differs from request", provider=provider,
                    )
            if provider == "binance" and result.get("market_type", "spot") != payload["market_type"]:
                raise MarketDataContractError(
                    "native_provider_market_mismatch", "Binance returned a different market_type", provider=provider,
                )
            if result.get("archived_contract_spec_sha256") != payload.get("archived_contract_spec_sha256"):
                raise MarketDataContractError(
                    "binance_archived_contract_spec_mismatch",
                    "native ingress returned a different archived contract specification",
                    provider=provider,
                )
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
            if request.get("request_coverage") is not None:
                result = {**result, "request_coverage": request["request_coverage"]}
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
            request_coverage=request.get("request_coverage"),
        )
        if feature_spec is not None:
            self._bind_v3_reference_calendar(descriptor, feature_spec, request["window"])
        cash_parent_row_count: int | None = None
        if cash_issued is not None and cash_root is not None:
            raw_parent_count = result.get("row_count", result.get("rows_completed"))
            if type(raw_parent_count) is not int or raw_parent_count <= 0:
                raise MarketDataContractError(
                    "cash_execution_evidence_parent_count_missing",
                    "cash v3 provider result must declare its canonical execution row count",
                    provider=provider,
                )
            cash_parent_row_count = raw_parent_count
            descriptor["metadata_accounting"] = {}
            raw_cash = result.get("cash_execution_evidence_artifact")
            if not isinstance(raw_cash, Mapping):
                raise MarketDataContractError(
                    "cash_execution_evidence_artifact_missing",
                    "v3 provider connector did not return its owned cash evidence artifact",
                    provider=provider,
                )
            cash_descriptor = dict(raw_cash)
            if provider in {"binance", "coinbase"}:
                native_cash_root = Path(str(cash_descriptor.get("artifact_root") or ""))
                if native_cash_root.is_symlink() or not native_cash_root.samefile(cash_root):
                    raise MarketDataContractError("ingress_artifact_ownership_capability_invalid",
                        "native cash evidence root differs from its allocator-issued directory", provider=provider)
                cash_descriptor["artifact_root"] = str(cash_root)
            if (
                cash_descriptor.get("evidence_schema_version")
                not in {"cash_execution_evidence.v2", "cash_execution_evidence.v3"}
                or cash_descriptor.get("connector_id")
                != str(request.get("connector_id") or "")
                or not isinstance(cash_descriptor.get("session_windows"), list)
                or cash_descriptor.get("session_windows")
                != descriptor.get("session_windows")
            ):
                raise MarketDataContractError(
                    "cash_execution_evidence_descriptor_invalid",
                    "provider cash evidence descriptor does not match the execution stream",
                    provider=provider,
                )
            if raw_cash.get("row_count") != cash_parent_row_count:
                raise MarketDataContractError(
                    "cash_execution_evidence_parent_count_mismatch",
                    "cash v3 sidecar row count must equal canonical execution rows",
                    provider=provider,
                    details={
                        "cash_rows": raw_cash.get("row_count"),
                        "execution_rows": cash_parent_row_count,
                    },
                )
            cash_descriptor.pop("row_count", None)
            self._validate_issued_artifact_capability(
                cash_descriptor, issued=cash_issued, issued_root=cash_root
            )
            if provider in {"binance", "coinbase"}:
                relative_cash = Path(str(cash_descriptor.get("artifact_relative_path") or ""))
                if relative_cash.is_absolute() or ".." in relative_cash.parts:
                    raise MarketDataContractError("ingress_artifact_path_invalid", "native cash artifact path escapes its issued root", provider=provider)
                cash_file = cash_root / relative_cash
                if cash_file.is_symlink() or cash_file.resolve().parent != cash_root.resolve() or _sha256_file(cash_file) != cash_descriptor.get("content_hash"):
                    raise MarketDataContractError("ingress_artifact_capability_mismatch", "native cash artifact path/hash differs", provider=provider)
                cash_descriptor["capability"] = {**cash_descriptor["capability"],
                    "schema_version": "loader_artifact_capability.v1",
                    "artifact_relative_path": relative_cash.as_posix(),
                    "expected_hash": cash_descriptor["content_hash"]}
            prior_accounting = cash_descriptor.pop("metadata_accounting", None)
            if prior_accounting is not None and (
                not isinstance(prior_accounting, Mapping)
                or prior_accounting.get("reserved_rows") != cash_parent_row_count
            ):
                raise MarketDataContractError(
                    "cash_execution_evidence_parent_reservation_mismatch",
                    "cash v3 row reservation must match its canonical execution batch",
                    provider=provider,
                )
            # Cash evidence rows are accounted against the execution parent in
            # the seal budget. Preserve the matching row count in this
            # descriptor, but charge only the additional JSON handoff bytes.
            encoded = _atomic_json_bytes(cash_descriptor)
            observer.reserve_before_materialize(
                rows=0,
                encoded_bytes=encoded,
                item_kind="cash_evidence_artifact_descriptor",
                canonical_source_id=source_id,
            )
            cash_descriptor["metadata_accounting"] = {
                "reserved_rows": cash_parent_row_count,
                "reserved_encoded_bytes": encoded,
                "reservation_phase": "before_python_materialization",
            }
            descriptor["cash_execution_evidence_artifact"] = cash_descriptor
        if stock_issued is not None:
            raw_stock = result.get("stock_basis_action_evidence_artifact")
            if not isinstance(raw_stock, Mapping) or raw_stock.get("evidence_schema_version") not in {"stock_basis_action_evidence.v1","stock_basis_action_evidence.v2"}:
                raise MarketDataContractError("stock_basis_action_evidence_missing", "stock capability requires accepted source evidence", provider=provider)
            stock_descriptor = dict(raw_stock)
            self.stock_price_basis_policy_binding = stock_descriptor.pop("stock_price_basis_policy_binding", None)
            self._validate_issued_artifact_capability(stock_descriptor, issued=stock_issued, issued_root=stock_root)
            count = stock_descriptor.pop("row_count")
            encoded = _atomic_json_bytes(stock_descriptor)
            observer.reserve_before_materialize(rows=count, encoded_bytes=encoded, item_kind="stock_basis_action_evidence", canonical_source_id=source_id)
            stock_descriptor["metadata_accounting"] = {"reserved_rows":count, "reserved_encoded_bytes":encoded, "reservation_phase":"before_python_materialization"}
            descriptor["stock_basis_action_evidence_artifact"] = stock_descriptor
        if result.get("session_windows") is None:
            window = dict(request.get("window") or {})
            descriptor["session_windows"] = self._materialize_v3_session_metadata(
                calendar_id=str(request.get("source_calendar_id") or ""),
                start=str(window.get("start") or ""),
                end_exclusive=str(window.get("end_exclusive") or ""),
                observer=observer,
                canonical_source_id=source_id,
            )
        window = dict(request.get("window") or {})
        self._validate_v3_session_metadata(
            descriptor,
            calendar_id=str(request.get("source_calendar_id") or ""),
            start=str(window.get("start") or ""),
            end_exclusive=str(window.get("end_exclusive") or ""),
        )
        self._reserve_v3_descriptor_metadata(
            descriptor,
            observer=observer,
            item_kind="artifact_descriptor",
            canonical_source_id=source_id,
            reserved_rows=(
                cash_parent_row_count
                if cash_parent_row_count is not None
                else None
            ),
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
        options = dict(request.get("provider_options") or {})
        if "account_inputs" in options:
            selection = options["account_inputs"]
            if (
                provider != "binance" or options.get("market_type") != "usdt_perpetual"
                or request.get("stream_role", "execution") != "execution"
                or not isinstance(selection, Mapping)
                or set(selection) != {"schema_version", "mark_interval"}
                or selection.get("schema_version") != "perpetual_account_inputs.v1"
                or selection.get("mark_interval") not in ("1m", "3m", "5m", "15m", "30m", "1h")
            ):
                raise MarketDataContractError(
                    "invalid_account_inputs", "account_inputs requires Binance perpetual execution and a supported schema/mark interval", provider=provider,
                )
        market_type = dict(request.get("provider_options") or {}).get("market_type", "spot")
        if provider != "binance" and "market_type" in dict(request.get("provider_options") or {}):
            raise MarketDataContractError(
                "unsupported_market_type", "market_type selection is currently supported only for Binance", provider=provider,
            )
        if provider == "binance":
            if market_type not in ("spot", "usdt_perpetual"):
                raise MarketDataContractError(
                    "unsupported_market_type", "Binance market_type must be spot or usdt_perpetual", provider=provider,
                )
            if market_type == "usdt_perpetual" and request.get("cash_quantity_capability") is not None:
                raise MarketDataContractError(
                    "perpetual_cash_incompatible", "perpetual data cannot supply cash execution evidence", provider=provider,
                )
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
        cash_capability = request.get("cash_quantity_capability")
        if (
            request.get("stream_role") == "execution"
            and isinstance(cash_capability, Mapping)
            and cash_capability.get("schema_version") in {"cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5"}
        ):
            payload["cash_execution_evidence"] = {
                "schema_version": "cash_execution_evidence.v2",
                "capability": dict(request["cash_evidence_ownership_capability"]),
                "output_root": str(request["cash_evidence_output_root"]),
                "instrument_terms": list(request["instrument_terms"]),
                "cash_quantity_capability": dict(cash_capability),
            }
            session_windows = request.get("session_windows")
            calendar_rules_version = request.get("calendar_rules_version")
            if not isinstance(session_windows, list) or not session_windows:
                raise MarketDataContractError(
                    "cash_execution_evidence_session_metadata_missing",
                    "native cash v3 ingress requires official session windows",
                    provider=provider,
                )
            if not isinstance(calendar_rules_version, str) or not calendar_rules_version:
                raise MarketDataContractError(
                    "cash_execution_evidence_session_metadata_missing",
                    "native cash v3 ingress requires calendar rules identity",
                    provider=provider,
                )
            payload["session_windows"] = list(session_windows)
            payload["calendar_rules_version"] = calendar_rules_version
        request_coverage = _validate_provider_stream_coverage(
            request.get("request_coverage")
        )
        if request_coverage is not None:
            payload["request_coverage"] = request_coverage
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
            payload["market_type"] = market_type
            if market_type == "usdt_perpetual":
                from dataloader.binance_contract_spec import verified_contract_spec_pin

                payload["archived_contract_spec_sha256"] = verified_contract_spec_pin(
                    options.get("archived_contract_spec_sha256")
                )
            if "account_inputs" in options:
                payload["account_inputs"] = dict(options["account_inputs"])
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
            account = dict(request.get("provider_options") or {}).get("account_inputs")
            if isinstance(account, Mapping):
                mark_seconds = {"1m": 60, "3m": 180, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600}[account["mark_interval"]]
                symbols = max(1, len(request.get("symbols") or []))
                pages += symbols * (2 + (total_seconds + mark_seconds * 999) // (mark_seconds * 1000)) * 30
        except (KeyError, TypeError, ValueError, OverflowError):
            return 120
        # One second per 1,000-row page is deliberately conservative for the
        # public historical endpoint; the cap is still finite and bounded.
        return min(3_600, max(120, 120 + pages))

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
        if provider != "binance" and "account_inputs" in dict(spec.get("provider_options") or {}):
            raise MarketDataContractError(
                "invalid_account_inputs", "account_inputs is currently supported only for Binance perpetual", provider=provider,
            )
        if provider != "binance" and "market_type" in dict(spec.get("provider_options") or {}):
            raise MarketDataContractError(
                "unsupported_market_type", "market_type selection is currently supported only for Binance", provider=provider,
            )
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
            "timestamp_semantics": dict(stream.get("timestamp_semantics") or {}),
            "price_basis": str(spec.get("adjustment_policy") or ""),
            "source_calendar_id": str(session_model.get("calendar_id") or ""),
            "native_timezone": str(session_model.get("timezone") or ""),
            "provider_options": dict(spec.get("provider_options") or {}),
            "cancellation_token_id": f"{provider}-{request_id}",
            "start_policy": str(spec.get("start_policy") or ""),
        }
        request_coverage = _validate_provider_stream_coverage(
            spec.get("request_coverage")
        )
        if request_coverage is not None:
            request["request_coverage"] = request_coverage
        if provider == "xlsx":
            request["execution_contract"] = "canonical_ohlcv_v1"
        return request
