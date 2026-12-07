"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional

from jsonschema import ValidationError  # type: ignore[import-untyped]

from dataloader.market_data_bundle import (
    ExecutionStreamSpec,
    MarketDataBundleV3,
    build_v3_atomic_draft_manifest,
)
from dataloader.cash_execution_evidence import CashInstrumentTerms
from runtime_contracts.provider_authority import (
    MarketDataContractError,
    canonical_provider_id,
    provider_connector_authority,
)

from .atomic_ingress_handoff import IngressHandoffMetadataBudget
from .market_data_loader_support import *  # noqa: F403
from .market_data_loader_support import (
    _V3_HANDOFF_METADATA_MAX_BYTES,
    _V3_HANDOFF_METADATA_MAX_ROWS,
    _validate_v3_atomic_ingress_payload,
    build_v3_atomic_ingress_seal_request,
    materialize_v3_atomic_ingress_seal_request,
)

# ruff: noqa: F405
# Mixin attributes are supplied by MultiAssetMarketDataLoader.
# mypy: disable-error-code="attr-defined"


def classify_atomic_seal_failure_progress_kind(exc: Exception) -> str:
    """Keep reference-evidence failures distinct from other atomic-seal errors."""

    message = str(exc).lower()
    if (
        "reference " in message
        and "session/availability evidence is invalid" in message
    ):
        return "bundle_reference_evidence_validation_failed"
    return "bundle_seal_failed"


def _cash_execution_terms_from_spec(
    spec: Mapping[str, Any],
) -> tuple[Mapping[str, Any] | None, list[CashInstrumentTerms]]:
    """Validate explicit capability/instrument inputs for the v3 producer."""

    capability = spec.get("cash_quantity_capability")
    raw_terms = spec.get("instrument_terms")
    if capability is None and raw_terms is None:
        return None, []
    if not isinstance(capability, Mapping):
        raise MarketDataContractError(
            "cash_execution_evidence_terms_missing",
            "cash v3 loading requires an explicit cash_quantity_capability",
            provider="market_data",
        )
    if capability.get("schema_version") not in {
        "cash_quantity_execution.v3",
        "cash_quantity_execution.v4",
        "cash_quantity_execution.v5",
    }:
        if raw_terms is not None:
            raise MarketDataContractError(
                "cash_execution_evidence_version_mismatch",
                "instrument_terms are only supported with cash capability v3",
                provider="market_data",
            )
        return capability, []
    timing = capability.get("execution_timing")
    expected_timing = (
        "scheduled_bar_proxy"
        if capability.get("schema_version")
        in {"cash_quantity_execution.v4", "cash_quantity_execution.v5"}
        else "next_bar_open_proxy"
    )
    if not isinstance(timing, Mapping) or timing.get("mode") != expected_timing:
        raise MarketDataContractError(
            "cash_execution_evidence_timing_invalid",
            "cash v3 evidence requires next_bar_open_proxy timing",
            provider="market_data",
        )
    if not isinstance(raw_terms, list) or not raw_terms:
        raise MarketDataContractError(
            "cash_execution_evidence_terms_missing",
            "cash v3 evidence requires explicit instrument_terms",
            provider="market_data",
        )
    symbols = [str(item) for item in spec.get("symbols") or []]
    if not symbols or len(symbols) != len(set(symbols)):
        raise MarketDataContractError(
            "cash_execution_evidence_instrument_identity_invalid",
            "cash v3 evidence requires unique execution symbols",
            provider="market_data",
        )
    base_currency = str(capability.get("base_currency") or "").strip()
    raw_price = capability.get("raw_price_source")
    currency_source = capability.get("settlement_currency_source")
    capacity_policy = capability.get("capacity_policy")
    if not isinstance(raw_price, Mapping) or not isinstance(currency_source, Mapping):
        raise MarketDataContractError(
            "cash_execution_evidence_source_identity_missing",
            "cash v3 evidence requires explicit raw-price and currency source identities",
            provider="market_data",
        )
    raw_identity = str(raw_price.get("source_identity") or "").strip()
    currency_identity = str(currency_source.get("source_identity") or "").strip()
    if not base_currency or not raw_identity or not currency_identity:
        raise MarketDataContractError(
            "cash_execution_evidence_source_identity_missing",
            "cash v3 evidence requires explicit currency and source identities",
            provider="market_data",
        )
    declared_basis = str(capability.get("price_basis") or "")
    source_basis = str(raw_price.get("basis") or "")
    if (
        declared_basis != "raw_tradable"
        or source_basis != declared_basis
        or (
            str(spec.get("adjustment_policy") or "") != "raw"
            and not isinstance(capability.get("stock_price_basis_policy"), Mapping)
        )
        or raw_price.get("corporate_action_policy") != "reject_if_unresolved"
    ):
        raise MarketDataContractError(
            "cash_execution_evidence_price_basis_mismatch",
            "cash v3 producer requires matching raw_tradable basis and unresolved-action rejection",
            provider="market_data",
        )
    if (
        not isinstance(capacity_policy, Mapping)
        or capacity_policy.get("kind") != "prior_completed_bar"
        or capacity_policy.get("quantity_field") != "volume"
    ):
        raise MarketDataContractError(
            "cash_execution_evidence_capacity_policy_invalid",
            "cash v3 producer requires prior_completed_bar volume capacity",
            provider="market_data",
        )
    parsed: list[CashInstrumentTerms] = []
    for item in raw_terms:
        if not isinstance(item, Mapping):
            raise MarketDataContractError(
                "cash_execution_evidence_instrument_identity_invalid",
                "cash v3 instrument_terms entries must be objects",
                provider="market_data",
            )
        try:
            instrument = CashInstrumentTerms(
                symbol=str(item.get("symbol") or ""),
                instrument_id=str(item.get("instrument_id") or ""),
                settlement_currency=str(item.get("settlement_currency") or ""),
                price_scale=capability["price_scale"],
                price_increment=capability["price_increment"],
                quantity_scale=capability["quantity_scale"],
                quantity_increment=capability["quantity_increment"],
                money_scale=capability["money_scale"],
                money_increment=capability["money_increment"],
                price_basis=declared_basis,
                corporate_action_status=str(item.get("corporate_action_status") or ""),
                raw_price_source_identity=raw_identity,
                capacity_source_identity=raw_identity,
                currency_source_identity=currency_identity,
            )
        except (KeyError, TypeError, ValueError) as exc:
            raise MarketDataContractError(
                "cash_execution_evidence_instrument_terms_invalid",
                f"cash v3 instrument terms are incomplete or invalid: {exc}",
                provider="market_data",
            ) from exc
        if instrument.settlement_currency != base_currency:
            raise MarketDataContractError(
                "cash_execution_evidence_currency_mismatch",
                "cash v3 instrument settlement currency must match the declared single base currency",
                provider="market_data",
            )
        parsed.append(instrument)
    if len({item.symbol for item in parsed}) != len(parsed) or {
        item.symbol for item in parsed
    } != set(symbols):
        raise MarketDataContractError(
            "cash_execution_evidence_instrument_identity_invalid",
            "cash v3 instrument_terms must cover each execution symbol exactly once",
            provider="market_data",
        )
    return capability, parsed


class _BundleLoaderMixin:
    def _collect_v3_atomic_ingress_handoff(
        self,
        *,
        spec: Dict[str, Any],
        output_root: Path,
        config_file_path: Optional[str],
        cancellation_check: Callable[[], bool],
        progress_callback: Optional[Callable[[Dict[str, Any]], None]],
    ) -> Any:
        observer = IngressHandoffMetadataBudget(
            max_rows=_V3_HANDOFF_METADATA_MAX_ROWS,
            max_encoded_bytes=_V3_HANDOFF_METADATA_MAX_BYTES,
        )
        _ = observer.reserve_before_materialize
        owned_roots: list[Path] = []
        try:
            cash_capability, cash_terms = _cash_execution_terms_from_spec(spec)
            provider_raw = str(spec.get("provider") or spec.get("source") or "")
            try:
                provider = canonical_provider_id(provider_raw)
            except ValueError:
                provider = None
            if provider is not None:
                authority = provider_connector_authority(provider)
                execution_request = self._python_provider_ingress_request(
                    spec,
                    provider=provider,
                    connector_id=str(authority["connector_id"]),
                )
                if cash_capability is not None and cash_terms:
                    if cash_capability.get("execution_timing", {}).get(
                        "reference_policy"
                    ) in {"previous_completed_close", "decision_completed_close"}:
                        original_start = execution_request["window"]["start"]
                        start_date, separator, clock = original_start.partition("T")
                        source_date = date.fromisoformat(start_date)
                        history_months = spec.get("completed_month_history", 0)
                        if history_months:
                            month_index = source_date.year * 12 + source_date.month - 1
                            year, month_index = divmod(month_index - history_months, 12)
                            source_date = source_date.replace(
                                year=year, month=month_index + 1, day=1
                            )
                            execution_request["financial_start"] = original_start
                        else:
                            source_date -= timedelta(days=8)
                        execution_request["window"] = {
                            **execution_request["window"],
                            "start": source_date.isoformat() + separator + clock,
                        }
                    execution_request["cash_quantity_capability"] = dict(
                        cash_capability
                    )
                    execution_request["instrument_terms"] = [
                        {
                            "symbol": item.symbol,
                            "instrument_id": item.instrument_id,
                            "settlement_currency": item.settlement_currency,
                            "corporate_action_status": item.corporate_action_status,
                        }
                        for item in cash_terms
                    ]
                execution = self._collect_v3_provider_descriptor(
                    request=execution_request,
                    provider=provider,
                    feature_spec=None,
                    observer=observer,
                    owned_roots=owned_roots,
                    cancellation_check=cancellation_check,
                    progress_callback=progress_callback,
                )
                execution_window = execution_request["window"]
            else:
                # Public bar-time sources are external to the engine. The raw
                # file connector has a separate local_file descriptor contract.
                # Adapt only this boundary; preserve the explicit provider ID so
                # ingress still rejects a mismatch with the actual file suffix.
                file_spec = dict(spec)
                stream = dict(spec.get("execution_stream") or {})
                source = dict(stream.get("source") or {})
                if source.get("kind") == "external":
                    source["kind"] = "local_file"
                    stream["source"] = source
                    file_spec["execution_stream"] = stream
                execution = self._collect_v3_file_execution_descriptor(
                    spec=file_spec,
                    config_file_path=config_file_path,
                    cancellation_check=cancellation_check,
                    observer=observer,
                    owned_roots=owned_roots,
                    progress_callback=progress_callback,
                )
                execution_window = self._file_execution_window(spec)
            references: list[Dict[str, Any]] = []
            features = spec.get("external_features") or []
            for feature in features:
                if not isinstance(feature, Mapping):
                    raise MarketDataContractError(
                        "external_feature_time_contract_invalid",
                        "v3 external feature entries must be objects",
                        provider="external_feature",
                    )
                source = dict(feature.get("source") or {})
                if source.get("kind") == "provider_bars":
                    request = self._provider_reference_request(feature)
                    if (
                        cash_capability is not None
                        and cash_capability.get("execution_timing", {}).get(
                            "reference_policy"
                        )
                        in {"previous_completed_close", "decision_completed_close"}
                        and request.get("source_calendar_id")
                        == execution_request.get("source_calendar_id")
                    ):
                        request["window"] = {
                            **request["window"],
                            "start": execution_request["window"]["start"],
                        }
                    references.append(
                        self._collect_v3_provider_descriptor(
                            request=request,
                            provider=str(source.get("provider_id") or ""),
                            feature_spec=feature,
                            observer=observer,
                            owned_roots=owned_roots,
                            cancellation_check=cancellation_check,
                            progress_callback=progress_callback,
                        )
                    )
                elif source.get("kind") == "local_file":
                    references.append(
                        self._collect_v3_file_reference_descriptor(
                            feature=feature,
                            config_file_path=config_file_path,
                            window=execution_window,
                            execution_calendar_id=str(
                                (spec.get("session_model") or {}).get("calendar_id")
                                or ""
                            ),
                            execution_session_windows=list(
                                execution.get("session_windows") or []
                            ),
                            cancellation_check=cancellation_check,
                            observer=observer,
                            owned_roots=owned_roots,
                            progress_callback=progress_callback,
                        )
                    )
                else:
                    raise MarketDataContractError(
                        "external_feature_source_unsupported",
                        "v3 raw handoff supports provider_bars and local_file only",
                        provider="external_feature",
                    )
            if progress_callback is not None:
                progress_callback(
                    {"kind": "bundle_prepare", "subject": "market_data_bundle"}
                )
            if cancellation_check():
                raise MarketDataContractError(
                    "canceled_before_bundle_seal",
                    "v3 raw ingress handoff was canceled before atomic seal",
                    provider="market_data",
                )
            cash_artifact = execution.pop("cash_execution_evidence_artifact", None)
            stock_artifact = execution.pop("stock_basis_action_evidence_artifact", None)
            if (
                isinstance(cash_capability, Mapping)
                and (
                    isinstance(cash_capability.get("stock_price_basis_policy"), Mapping)
                    or cash_capability.get("corporate_actions", {}).get("mode")
                    == "source_required"
                )
                and not isinstance(stock_artifact, Mapping)
            ):
                raise MarketDataContractError(
                    "stock_basis_action_evidence_missing",
                    "stock policy requires source-neutral evidence",
                    provider="market_data",
                )
            if cash_capability is not None and cash_terms and cash_artifact is None:
                raise MarketDataContractError(
                    "cash_execution_evidence_artifact_missing",
                    "cash capability v3 requires a connector-produced dual-price evidence artifact",
                    provider="market_data",
                )
            raw_request = {
                "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
                "execution_artifact": execution,
                "reference_artifacts": references,
                "aggregate_metadata": {
                    "reserved_rows": sum(
                        int(item["metadata_accounting"]["reserved_rows"])
                        for item in [
                            execution,
                            *references,
                            *(
                                [stock_artifact]
                                if isinstance(stock_artifact, Mapping)
                                else []
                            ),
                        ]
                    ),
                    "reserved_encoded_bytes": sum(
                        int(item["metadata_accounting"]["reserved_encoded_bytes"])
                        for item in [
                            execution,
                            *references,
                            *(
                                [stock_artifact]
                                if isinstance(stock_artifact, Mapping)
                                else []
                            ),
                        ]
                    )
                    + (
                        int(
                            cash_artifact["metadata_accounting"][
                                "reserved_encoded_bytes"
                            ]
                        )
                        if isinstance(cash_artifact, Mapping)
                        else 0
                    ),
                    "max_rows": _V3_HANDOFF_METADATA_MAX_ROWS,
                    "max_encoded_bytes": _V3_HANDOFF_METADATA_MAX_BYTES,
                    "reservation_mode": "streaming_before_materialize",
                },
            }
            if isinstance(cash_artifact, Mapping):
                raw_request["cash_evidence_artifact"] = dict(cash_artifact)
            if isinstance(stock_artifact, Mapping):
                raw_request["stock_basis_action_evidence_artifact"] = dict(
                    stock_artifact
                )
            request = build_v3_atomic_ingress_seal_request(raw_request)
            materialized = materialize_v3_atomic_ingress_seal_request(request)
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "bundle_prepare_completed",
                        "subject": "market_data_bundle",
                    }
                )
                progress_callback(
                    {"kind": "bundle_validate", "subject": "market_data_bundle"}
                )
            payload_valid = True
            try:
                _validate_v3_atomic_ingress_payload(materialized)
            except ValidationError as exc:
                raise MarketDataContractError(
                    "v3_atomic_handoff_schema_invalid",
                    exc.message,
                    provider="market_data",
                    details={
                        "path": list(exc.absolute_path),
                        "schema_path": list(exc.absolute_schema_path),
                    },
                ) from exc
            else:
                draft_manifest = build_v3_atomic_draft_manifest(spec, materialized)
            if progress_callback is not None and payload_valid:
                progress_callback(
                    {
                        "kind": "bundle_validate_completed",
                        "subject": "market_data_bundle",
                    }
                )
            from runtime_transport import rust_core_bridge as rust_bridge

            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "bundle_reference_evidence_validation_started",
                        "subject": "market_data_bundle",
                    }
                )
            try:
                sealed = (
                    rust_bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
                        materialized,
                        draft_manifest=draft_manifest,
                        output_root=output_root,
                    )
                )
            except Exception as exc:
                if progress_callback is not None:
                    progress_callback(
                        {
                            "kind": classify_atomic_seal_failure_progress_kind(exc),
                            "subject": "market_data_bundle",
                            "message": str(exc),
                        }
                    )
                raise
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "bundle_reference_evidence_validation_completed",
                        "subject": "market_data_bundle",
                    }
                )
            bundle_root = Path(str(sealed.get("bundle_root") or "")).resolve()
            manifest_path = bundle_root / "manifest.json"
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "bundle_seal_finalize_started",
                        "subject": "market_data_bundle",
                    }
                )
            bundle = MarketDataBundleV3.open(manifest_path)
            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "bundle_sealed",
                        "subject": str(sealed.get("bundle_id") or "market_data_bundle"),
                    }
                )
            return bundle
        finally:
            self._cleanup_v3_ingress_roots(owned_roots)

    def load_bundle(
        self,
        spec: Any,
        *,
        output_root: Path,
        config_file_path: Optional[str] = None,
        cancellation_check: Callable[[], bool] | None = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
    ) -> MarketDataBundleV3:
        """Fetch provider data and seal it behind the canonical bundle boundary."""

        if not isinstance(spec, dict) or not spec:
            raise ValueError("MarketDataBundle requires a non-empty data specification")
        if any(
            field in spec
            for field in ("frequency", "interval", "index_kind", "time_semantics")
        ):
            raise ValueError(
                "MarketDataBundle v3 rejects legacy frequency, interval, "
                "index_kind, and time_semantics"
            )
        execution_stream_raw = spec.get("execution_stream")
        if not isinstance(execution_stream_raw, dict):
            raise ValueError("MarketDataBundle v3 requires execution_stream")
        execution_stream = ExecutionStreamSpec.from_mapping(execution_stream_raw)
        if str(spec.get("bundle_schema_version") or "") != "market_data_bundle.v3":
            raise ValueError(
                "MultiAssetMarketDataLoader.load_bundle requires market_data_bundle.v3"
            )
        _ = execution_stream
        return self._collect_v3_atomic_ingress_handoff(
            spec=spec,
            output_root=Path(output_root),
            config_file_path=config_file_path,
            cancellation_check=cancellation_check or (lambda: False),
            progress_callback=progress_callback,
        )
