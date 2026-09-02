"""Cohesive internal component of the MarketDataBundle v3 loader."""

from __future__ import annotations

from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Optional

from jsonschema import ValidationError  # type: ignore[import-untyped]

from dataloader.market_data_bundle import (
    ExecutionStreamSpec,
    MarketDataBundleV3,
    build_v3_atomic_draft_manifest,
)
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
                execution = self._collect_v3_file_execution_descriptor(
                    spec=spec,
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
                                (spec.get("session_model") or {}).get("calendar_id") or ""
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
                progress_callback({"kind": "bundle_prepare", "subject": "market_data_bundle"})
            if cancellation_check():
                raise MarketDataContractError(
                    "canceled_before_bundle_seal",
                    "v3 raw ingress handoff was canceled before atomic seal",
                    provider="market_data",
                )
            raw_request = {
                "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
                "execution_artifact": execution,
                "reference_artifacts": references,
                "aggregate_metadata": {
                    "reserved_rows": sum(
                        int(item["metadata_accounting"]["reserved_rows"])
                        for item in [execution, *references]
                    ),
                    "reserved_encoded_bytes": sum(
                        int(item["metadata_accounting"]["reserved_encoded_bytes"])
                        for item in [execution, *references]
                    ),
                    "max_rows": _V3_HANDOFF_METADATA_MAX_ROWS,
                    "max_encoded_bytes": _V3_HANDOFF_METADATA_MAX_BYTES,
                    "reservation_mode": "streaming_before_materialize",
                },
            }
            request = build_v3_atomic_ingress_seal_request(raw_request)
            materialized = materialize_v3_atomic_ingress_seal_request(request)
            if progress_callback is not None:
                progress_callback({"kind": "bundle_prepare_completed", "subject": "market_data_bundle"})
                progress_callback({"kind": "bundle_validate", "subject": "market_data_bundle"})
            payload_valid = True
            try:
                _validate_v3_atomic_ingress_payload(materialized)
            except ValidationError:
                # Keep the Rust endpoint as the authoritative rejection boundary.
                # An empty draft cannot be published and avoids interpreting an
                # invalid descriptor in Python before Rust validates the request.
                draft_manifest: Dict[str, Any] = {}
                payload_valid = False
            else:
                draft_manifest = build_v3_atomic_draft_manifest(spec, materialized)
            if progress_callback is not None and payload_valid:
                progress_callback({"kind": "bundle_validate_completed", "subject": "market_data_bundle"})
            from runtime_transport import rust_core_bridge as rust_bridge

            if progress_callback is not None:
                progress_callback(
                    {
                        "kind": "bundle_reference_evidence_validation_started",
                        "subject": "market_data_bundle",
                    }
                )
            try:
                sealed = rust_bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
                    materialized,
                    draft_manifest=draft_manifest,
                    output_root=output_root,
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
                progress_callback({"kind": "bundle_sealed", "subject": str(sealed.get("bundle_id") or "market_data_bundle")})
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
