"""Contract-first RED for the active MDBv3 raw-ingress loader cutover.

The tests call the real ``load_bundle``/``load`` route and the real future
collector boundary.  They only replace provider/file acquisition boundaries,
the Rust atomic-seal endpoint, and helpers which are forbidden on the active
v3 callgraph.  Normal runs keep missing production behavior as strict xfail;
``--runxfail`` exposes every intended blocker before GREEN begins.
"""

from __future__ import annotations

import ast
import copy
import hashlib
import inspect
import json
import os
import subprocess
import textwrap
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any, Callable

import pandas as pd
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]
import pytest
from jsonschema import (  # type: ignore[import-untyped]
    Draft202012Validator,
    ValidationError,
)
from referencing import Registry, Resource  # type: ignore[import-untyped]

import dataloader.connectors.yfinance_connector as yfinance_connector
import dataloader.market_data_bundle as bundle_module
import dataloader.bundle_loader as loader_module
from runtime_transport import rust_core_bridge as rust_bridge
from dataloader.market_data_bundle import ReferenceIngressArtifact, SessionWindow
from dataloader.market_data_loader import MultiAssetMarketDataLoader
from runtime_contracts.provider_authority import MarketDataContractError


REPO_ROOT = Path(__file__).resolve().parents[1]
RUNTIME_CONTRACTS = REPO_ROOT / "backtester" / "contracts" / "runtime"
HANDOFF_SCHEMA = (
    RUNTIME_CONTRACTS / "market-data-loader-v3-reference-handoff-v1.schema.json"
)
HANDOFF_EXAMPLE = (
    RUNTIME_CONTRACTS
    / "examples"
    / "market-data-loader-v3-reference-handoff-v1.example.json"
)
PROVIDER_FEATURE = (
    RUNTIME_CONTRACTS / "examples" / "external-feature-time-v1.example.json"
)
LOCAL_FEATURE = (
    RUNTIME_CONTRACTS / "examples" / "external-feature-time-local-file-v1.example.json"
)
EXTERNAL_FEATURE_SCHEMA = RUNTIME_CONTRACTS / "external-feature-time-v1.schema.json"


def _json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _contract_validator(schema: dict[str, Any]) -> Draft202012Validator:
    external_feature_schema = _json(EXTERNAL_FEATURE_SCHEMA)
    registry = Registry().with_resource(
        str(external_feature_schema["$id"]),
        Resource.from_contents(external_feature_schema),
    )
    return Draft202012Validator(schema, registry=registry)


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _encoded_metadata_bytes(value: Any) -> int:
    return len(
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False
        ).encode("utf-8")
    )


def _capability(
    *, root: Path, relative: Path, content_hash: str, role: str, source_id: str
) -> dict[str, Any]:
    return {
        "schema_version": "loader_artifact_capability.v1",
        "ownership_token": f"loader-cap-{source_id.replace('_', '-')}",
        "allocator_root": str(root.resolve()),
        "artifact_relative_path": relative.as_posix(),
        "expected_hash": content_hash,
        "stream_role": role,
        "canonical_source_id": source_id,
        "cleanup_authority": "exact_allocator_issued_root_only",
    }


def _metadata_accounting_for_descriptor(
    descriptor_without_accounting: dict[str, Any],
) -> dict[str, Any]:
    descriptor = copy.deepcopy(descriptor_without_accounting)
    windows = [
        item.to_manifest() if isinstance(item, SessionWindow) else dict(item)
        for item in descriptor.get("session_windows") or []
    ]
    descriptor["session_windows"] = windows
    return {
        "reserved_rows": 1 + len(windows),
        "reserved_encoded_bytes": _encoded_metadata_bytes(descriptor)
        + sum(_encoded_metadata_bytes(item) for item in windows),
        "reservation_phase": "before_python_materialization",
    }


def _session(label: str, *, calendar: str, label_padding: int = 0) -> SessionWindow:
    if calendar == "XNYS":
        opened = f"{label}T13:30:00Z"
        closed = f"{label}T20:00:00Z"
    else:
        opened = f"{label}T00:00:00Z"
        closed = f"{label}T06:30:00Z"
    return SessionWindow(
        session_label=f"{label}{'x' * label_padding}",
        open_timestamp=opened,
        close_timestamp=closed,
    )


def _features(tmp_path: Path) -> list[dict[str, Any]]:
    provider = _json(PROVIDER_FEATURE)
    provider["feature_id"] = "provider_direction"
    provider["source"]["window"] = {
        "start": "2024-03-11T00:00:00Z", "end_exclusive": "2024-03-12T00:00:00Z"
    }
    local = _json(LOCAL_FEATURE)
    local["feature_id"] = "local_direction"
    local["source"]["path"] = str(tmp_path / "source-reference.csv")
    return [provider, local]


def _spec(features: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "bundle_schema_version": "market_data_bundle.v3",
        "provider": "yfinance",
        "symbols": ["SNDK"],
        "start_date": "2024-03-11T00:00:00Z",
        "end_date": "2024-03-12T00:00:00Z",
        "adjustment_policy": "split_dividend_adjusted",
        "execution_stream": {
            "stream_id": "execution_1d",
            "role": "execution",
            "source": {"kind": "external", "provider_id": "yfinance"},
            "session_scope": "regular",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "alignment": "session_open",
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "external_execution_sequence_column": "external_execution_sequence",
                "bar_open_time_column": "bar_open_timestamp",
                "bar_close_time_column": "bar_close_timestamp",
                "available_time_column": "available_timestamp",
                "session_label_column": "session_label",
                "availability_policy": "bar_close",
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
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular",
            "rules_version": "fixture-2024-v1",
        },
        "external_features": features,
    }


def _write_artifact(path: Path, payload: bytes) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(payload)
    return path


def _source_identity(
    *, role: str, source_kind: str, source_id: str, provider: str, connector: str
) -> dict[str, str]:
    return {
        "schema_version": "connector_source_identity.v1",
        "stream_role": role,
        "source_kind": source_kind,
        "canonical_source_id": source_id,
        "provider_id": provider,
        "connector_id": connector,
    }


def _reference_artifacts(
    tmp_path: Path, features: list[dict[str, Any]]
) -> tuple[ReferenceIngressArtifact, ...]:
    artifacts: list[ReferenceIngressArtifact] = []
    for index, feature in enumerate(features):
        root = tmp_path / "connector-owned" / f"reference-{index}"
        relative = Path("raw-reference.parquet")
        path = _write_artifact(root / relative, f"reference-{index}".encode())
        provider = "yfinance" if feature["source"]["kind"] == "provider_bars" else "csv"
        connector = (
            "yfinance_python_v1"
            if feature["source"]["kind"] == "provider_bars"
            else "csv_rust_v1"
        )
        capability = _capability(
            root=root,
            relative=relative,
            content_hash=_sha256(path),
            role="reference",
            source_id=str(feature["feature_id"]),
        )
        source_identity = _source_identity(
            role="reference",
            source_kind=str(feature["source"]["kind"]),
            source_id=str(feature["feature_id"]),
            provider=provider,
            connector=connector,
        )
        windows = (_session("2024-03-11", calendar="XKRX"),)
        descriptor = {
            "feature_spec": feature,
            "artifact_root": str(root.resolve()),
            "artifact_relative_path": relative.as_posix(),
            "content_hash": _sha256(path),
            "capability": capability,
            "connector_id": connector,
            "source_identity": source_identity,
            "session_windows": [item.to_manifest() for item in windows],
            "calendar_rules_version": "fixture-2024-v1",
        }
        artifacts.append(
            ReferenceIngressArtifact(
                feature_spec=feature,
                artifact_root=root,  # type: ignore[call-arg]
                artifact_relative_path=relative,  # type: ignore[call-arg]
                content_hash=_sha256(path),  # type: ignore[call-arg]
                capability=capability,  # type: ignore[call-arg]
                metadata_accounting=_metadata_accounting_for_descriptor(  # type: ignore[call-arg]
                    descriptor
                ),
                connector_id=connector,
                source_identity=source_identity,  # type: ignore[call-arg]
                session_windows=windows,
                calendar_rules_version="fixture-2024-v1",
            )
        )
    return tuple(artifacts)


def _execution_artifact(tmp_path: Path) -> Any:
    artifact_type = getattr(bundle_module, "ExecutionIngressArtifact")
    root = tmp_path / "connector-owned" / "execution"
    relative = Path("raw-execution.parquet")
    path = _write_artifact(root / relative, b"execution")
    capability = _capability(
        root=root,
        relative=relative,
        content_hash=_sha256(path),
        role="execution",
        source_id="execution_1d",
    )
    source_identity = _source_identity(
        role="execution",
        source_kind="provider_bars",
        source_id="execution_1d",
        provider="yfinance",
        connector="yfinance_python_v1",
    )
    windows = (_session("2024-03-11", calendar="XNYS"),)
    descriptor = {
        "artifact_root": str(root.resolve()),
        "artifact_relative_path": relative.as_posix(),
        "content_hash": _sha256(path),
        "capability": capability,
        "provider_id": "yfinance",
        "connector_id": "yfinance_python_v1",
        "source_identity": source_identity,
        "session_windows": [item.to_manifest() for item in windows],
        "calendar_rules_version": "fixture-2024-v1",
    }
    return artifact_type(
        artifact_root=root,
        artifact_relative_path=relative,
        content_hash=_sha256(path),
        capability=capability,
        metadata_accounting=_metadata_accounting_for_descriptor(descriptor),
        provider_id="yfinance",
        connector_id="yfinance_python_v1",
        source_identity=source_identity,
        session_windows=windows,
        calendar_rules_version="fixture-2024-v1",
    )


def _artifact_path(artifact: Any) -> Path:
    return Path(artifact.artifact_root) / Path(artifact.artifact_relative_path)


def _method_callgraph(root: str) -> dict[str, str]:
    pending = [root]
    collected: dict[str, str] = {}
    while pending:
        name = pending.pop()
        if name in collected:
            continue
        method = getattr(MultiAssetMarketDataLoader, name, None)
        assert callable(method), f"active v3 collector is missing: {name}"
        source = textwrap.dedent(inspect.getsource(method))
        collected[name] = source
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "self"
                and node.func.attr.startswith("_")
            ):
                pending.append(node.func.attr)
    return collected


@dataclass
class _SourceBoundaryState:
    borrowed_local_source: Path
    source_calls: list[str]
    closed_sources: list[str]
    owned_roots: list[Path]
    owned_paths: list[Path]
    unallocated_paths: list[Path]
    issued_capabilities: dict[str, dict[str, Any]]
    expected_descriptors: dict[str, dict[str, Any]]
    reservation_events: list[dict[str, Any]]
    aggregate_builder_calls: list[dict[str, Any]]
    aggregate_materializer_calls: list[dict[str, Any]]
    rust_seal_calls: list[dict[str, Any]]
    rust_result: object
    external_sentinel: Path


def _install_real_boundary_spies(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    spec: dict[str, Any],
    *,
    seal_error: MarketDataContractError | None = None,
    windows_per_artifact: int = 1,
    label_padding: int = 0,
    malicious_capability: str | None = None,
    payload_mutator: Callable[[dict[str, Any]], None] | None = None,
) -> _SourceBoundaryState:
    borrowed = Path(spec["external_features"][1]["source"]["path"])
    _write_artifact(borrowed, b"event_timestamp,available_timestamp,value\n")
    sentinel = object()
    sealed_bundle_root = tmp_path / "sealed-bundle"
    sealed_bundle_root.mkdir()
    external_root = tmp_path / "must-never-delete"
    external_sentinel = _write_artifact(external_root / "sentinel.keep", b"keep")
    state = _SourceBoundaryState(
        borrowed_local_source=borrowed,
        source_calls=[],
        closed_sources=[],
        owned_roots=[],
        owned_paths=[],
        unallocated_paths=[],
        issued_capabilities={},
        expected_descriptors={},
        reservation_events=[],
        aggregate_builder_calls=[],
        aggregate_materializer_calls=[],
        rust_seal_calls=[],
        rust_result=sentinel,
        external_sentinel=external_sentinel,
    )

    def issued_capability(
        raw: Any, *, call_id: str, role: str, output_root: Path | str
    ) -> tuple[dict[str, Any], Path]:
        assert isinstance(raw, dict), "collector must mint capability before I/O"
        expected_keys = {
            "schema_version",
            "ownership_token",
            "allocator_root",
            "stream_role",
            "canonical_source_id",
            "cleanup_authority",
        }
        assert set(raw) == expected_keys
        assert raw["schema_version"] == "loader_connector_ownership_capability.v1"
        assert raw["stream_role"] == role
        assert raw["canonical_source_id"] == (
            "execution_1d" if call_id == "execution" else call_id
        )
        assert raw["cleanup_authority"] == "exact_allocator_issued_root_only"
        root = Path(str(raw["allocator_root"]))
        assert root.resolve() == Path(output_root).resolve()
        assert str(raw["ownership_token"]).startswith("loader-cap-")
        state.issued_capabilities[call_id] = copy.deepcopy(raw)
        state.owned_roots.append(root)
        return raw, root

    def reserve_metadata(
        observer: Any,
        *,
        call_id: str,
        item_kind: str,
        value: dict[str, Any],
    ) -> None:
        encoded_bytes = _encoded_metadata_bytes(value)
        observer.reserve_before_materialize(
            rows=1,
            encoded_bytes=encoded_bytes,
            item_kind=item_kind,
            canonical_source_id=("execution_1d" if call_id == "execution" else call_id),
        )
        state.reservation_events.append(
            {
                "call_id": call_id,
                "item_kind": item_kind,
                "rows": 1,
                "encoded_bytes": encoded_bytes,
            }
        )

    def reserved_windows(
        calendar: str, *, call_id: str, observer: Any
    ) -> tuple[list[dict[str, str]], int]:
        start = len(state.reservation_events)
        materialized: list[dict[str, str]] = []
        for index in range(windows_per_artifact):
            item = _session(
                f"2024-03-{11 + index:02d}",
                calendar=calendar,
                label_padding=label_padding,
            ).to_manifest()
            reserve_metadata(
                observer,
                call_id=call_id,
                item_kind="session_window",
                value=item,
            )
            materialized.append(item)
        return materialized, start

    def reserve_complete_descriptor(
        observer: Any,
        *,
        call_id: str,
        start: int,
        descriptor_without_accounting: dict[str, Any],
    ) -> dict[str, Any]:
        reserve_metadata(
            observer,
            call_id=call_id,
            item_kind="artifact_descriptor",
            value=descriptor_without_accounting,
        )
        accounting = _metadata_accounting_for_descriptor(descriptor_without_accounting)
        events = state.reservation_events[start:]
        assert accounting["reserved_rows"] == sum(int(item["rows"]) for item in events)
        assert accounting["reserved_encoded_bytes"] == sum(
            int(item["encoded_bytes"]) for item in events
        )
        return accounting

    def final_capability(
        *,
        issued: dict[str, Any],
        root: Path,
        relative: Path,
        content_hash: str,
        call_id: str,
        role: str,
    ) -> dict[str, Any]:
        return {
            "schema_version": "loader_artifact_capability.v1",
            "ownership_token": str(issued["ownership_token"]),
            "allocator_root": str(root.resolve()),
            "artifact_relative_path": relative.as_posix(),
            "expected_hash": content_hash,
            "stream_role": role,
            "canonical_source_id": (
                "execution_1d" if call_id == "execution" else call_id
            ),
            "cleanup_authority": "exact_allocator_issued_root_only",
        }

    def provider_ingress(
        request: dict[str, Any], *, output_root: Path | str, **kwargs: Any
    ) -> dict[str, Any]:
        role = str(request["stream_role"])
        source_id = str(request["canonical_source_id"])
        call_id = "execution" if role == "execution" else source_id
        state.source_calls.append(call_id)
        issued, root = issued_capability(
            request.get("ownership_capability"),
            call_id=call_id,
            role=role,
            output_root=output_root,
        )
        claimed_root = root
        if malicious_capability == "outside_root" and call_id == "provider_direction":
            claimed_root = external_root
        elif malicious_capability == "symlink_root" and call_id == "provider_direction":
            root.parent.mkdir(parents=True, exist_ok=True)
            try:
                root.symlink_to(external_root, target_is_directory=True)
            except OSError as exc:
                if os.name != "nt" or getattr(exc, "winerror", None) != 1314:
                    raise
                # Standard Windows users cannot create symlinks without the
                # privilege, but an NTFS junction still aliases the same target.
                subprocess.run(
                    [
                        "powershell.exe", "-NoProfile", "-NonInteractive", "-Command",
                        "New-Item -ItemType Junction -Path $env:TEST_INGRESS_ALIAS "
                        "-Target $env:TEST_INGRESS_ALIAS_TARGET -ErrorAction Stop | Out-Null",
                    ],
                    env={**os.environ, "TEST_INGRESS_ALIAS": str(root),
                         "TEST_INGRESS_ALIAS_TARGET": str(external_root)},
                    check=True, capture_output=True, text=True,
                )
                assert root.is_junction()
            claimed_root = root
        relative = Path("raw.parquet")
        path = _write_artifact(claimed_root / relative, call_id.encode())
        if (
            malicious_capability in {"outside_root", "symlink_root"}
            and call_id == "provider_direction"
        ):
            state.unallocated_paths.append(path.resolve())
        else:
            state.owned_paths.append(path)
        try:
            source_identity = _source_identity(
                role=role,
                source_kind="provider_bars",
                source_id=source_id,
                provider="yfinance",
                connector="yfinance_python_v1",
            )
            window_items, reservation_start = reserved_windows(
                "XNYS" if role == "execution" else "XKRX",
                call_id=call_id,
                observer=kwargs["metadata_observer"],
            )
            capability = final_capability(
                issued=issued,
                root=claimed_root,
                relative=relative,
                content_hash=_sha256(path),
                call_id=call_id,
                role=role,
            )
            if (
                malicious_capability == "token_mismatch"
                and call_id == "provider_direction"
            ):
                capability["ownership_token"] = "loader-cap-forged-token"
            descriptor = {
                "artifact_root": str(claimed_root.resolve()),
                "artifact_relative_path": relative.as_posix(),
                "content_hash": _sha256(path),
                "capability": capability,
                "connector_id": "yfinance_python_v1",
                "source_identity": source_identity,
                "session_windows": window_items,
                "calendar_rules_version": "fixture-2024-v1",
            }
            if role == "execution":
                descriptor["provider_id"] = "yfinance"
            else:
                descriptor["feature_spec"] = copy.deepcopy(
                    next(
                        feature
                        for feature in spec["external_features"]
                        if feature["feature_id"] == source_id
                    )
                )
            accounting = reserve_complete_descriptor(
                kwargs["metadata_observer"],
                call_id=call_id,
                start=reservation_start,
                descriptor_without_accounting=descriptor,
            )
            descriptor["metadata_accounting"] = accounting
            state.expected_descriptors[call_id] = descriptor
            result = {
                "schema_version": "python_connector_ingress_result.v1",
                "connector_id": "yfinance_python_v1",
                "provider_id": "yfinance",
                "artifact": {
                    "artifact_root": str(claimed_root.resolve()),
                    "relative_path": path.name,
                    "published_path": str(path),
                    "content_hash": _sha256(path),
                    "atomic_publish": True,
                    "capability": capability,
                    "metadata_accounting": accounting,
                },
                "source_identity": source_identity,
                "session_windows": window_items,
                "calendar_rules_version": "fixture-2024-v1",
                "row_count": 1,
                "batch_count": 1,
                "peak_batch_rows": 1,
                "peak_decoded_batch_bytes": len(call_id),
            }
            return result
        finally:
            state.closed_sources.append(call_id)

    def file_ingress(payload: dict[str, Any], **kwargs: Any) -> dict[str, Any]:
        source_id = str(payload["source_identity"]["source_id"])
        state.source_calls.append(source_id)
        issued, root = issued_capability(
            payload.get("ownership_capability"),
            call_id=source_id,
            role="reference",
            output_root=Path(str(payload["ingress_path"])).parent,
        )
        path = Path(str(payload["ingress_path"]))
        assert path.parent.resolve() == root.resolve()
        _write_artifact(path, source_id.encode())
        state.owned_paths.append(path)
        try:
            source_identity = _source_identity(
                role="reference",
                source_kind="local_file",
                source_id=source_id,
                provider="csv",
                connector="csv_rust_v1",
            )
            window_items, reservation_start = reserved_windows(
                "XKRX", call_id=source_id, observer=kwargs["metadata_observer"]
            )
            capability = final_capability(
                issued=issued,
                root=root,
                relative=Path(path.name),
                content_hash=_sha256(path),
                call_id=source_id,
                role="reference",
            )
            descriptor = {
                "feature_spec": copy.deepcopy(spec["external_features"][1]),
                "artifact_root": str(root.resolve()),
                "artifact_relative_path": path.name,
                "content_hash": _sha256(path),
                "capability": capability,
                "connector_id": "csv_rust_v1",
                "source_identity": source_identity,
                "session_windows": window_items,
                "calendar_rules_version": "fixture-2024-v1",
            }
            accounting = reserve_complete_descriptor(
                kwargs["metadata_observer"],
                call_id=source_id,
                start=reservation_start,
                descriptor_without_accounting=descriptor,
            )
            descriptor["metadata_accounting"] = accounting
            state.expected_descriptors[source_id] = descriptor
            result = {
                "schema_version": "csv_market_data_ingress_result.v1",
                "connector_id": "csv_rust_v1",
                "provider_id": "csv",
                "artifact": {
                    "artifact_root": str(root),
                    "relative_path": path.name,
                    "published_path": str(path),
                    "content_hash": _sha256(path),
                    "atomic_publish": True,
                    "capability": capability,
                    "metadata_accounting": accounting,
                },
                "ingress_path": str(path),
                "ingress_artifact_hash": _sha256(path),
                "source_hash": "a" * 64,
                "source_identity": source_identity,
                "session_windows": window_items,
                "calendar_rules_version": "fixture-2024-v1",
                "row_count": 1,
                "batch_count": 1,
                "peak_batch_rows": 1,
                "peak_decoded_batch_bytes": len(source_id),
                "batches": [],
            }
            return result
        finally:
            state.closed_sources.append(source_id)

    def reference_validate(payload: dict[str, Any], **_kwargs: Any) -> dict[str, Any]:
        return {
            "schema_version": "reference_ingress_validation_result.v1",
            "status": "valid",
            "stream_role": "reference",
            "row_count": payload["result"]["row_count"],
            "batch_count": payload["result"]["batch_count"],
        }

    def atomic_seal(payload: dict[str, Any], **_kwargs: Any) -> object:
        state.rust_seal_calls.append(payload)
        schema = _json(HANDOFF_SCHEMA)
        atomic_schema = {
            "$schema": schema["$schema"],
            "$defs": schema["$defs"],
            "$ref": "#/$defs/atomicSealPayload",
        }
        _contract_validator(atomic_schema).validate(payload)
        assert payload["execution_artifact"] == state.expected_descriptors["execution"]
        reference_ids = [
            item["feature_spec"]["feature_id"]
            for item in payload["reference_artifacts"]
        ]
        assert reference_ids == ["provider_direction", "local_direction"]
        assert payload["reference_artifacts"] == [
            state.expected_descriptors[source_id] for source_id in reference_ids
        ]
        descriptors = [payload["execution_artifact"], *payload["reference_artifacts"]]
        assert len({item["capability"]["ownership_token"] for item in descriptors}) == 3
        for descriptor in descriptors:
            root = Path(descriptor["artifact_root"]).resolve(strict=True)
            relative = Path(descriptor["artifact_relative_path"])
            artifact = (root / relative).resolve(strict=True)
            assert root == Path(descriptor["capability"]["allocator_root"]).resolve()
            assert artifact.parent == root or root in artifact.parents
            assert descriptor["content_hash"] == _sha256(artifact)
            assert (
                descriptor["capability"]["artifact_relative_path"]
                == relative.as_posix()
            )
            assert (
                descriptor["capability"]["expected_hash"] == descriptor["content_hash"]
            )
            call_id = (
                "execution"
                if descriptor["source_identity"]["stream_role"] == "execution"
                else descriptor["source_identity"]["canonical_source_id"]
            )
            issued = state.issued_capabilities[call_id]
            assert (
                descriptor["capability"]["ownership_token"] == issued["ownership_token"]
            )
            assert root == Path(issued["allocator_root"]).resolve()
        aggregate = payload["aggregate_metadata"]
        assert aggregate["reserved_rows"] == sum(
            item["metadata_accounting"]["reserved_rows"] for item in descriptors
        )
        assert aggregate["reserved_encoded_bytes"] == sum(
            item["metadata_accounting"]["reserved_encoded_bytes"]
            for item in descriptors
        )
        assert all(path.is_file() for path in state.owned_paths)
        if seal_error is not None:
            raise seal_error
        return {"bundle_root": str(sealed_bundle_root)}

    def aggregate_builder(payload: dict[str, Any]) -> dict[str, Any]:
        state.aggregate_builder_calls.append(payload)
        return payload

    def aggregate_materializer(payload: dict[str, Any]) -> dict[str, Any]:
        materialized = copy.deepcopy(payload)
        if payload_mutator is not None:
            payload_mutator(materialized)
        state.aggregate_materializer_calls.append(materialized)
        return materialized

    monkeypatch.setattr(yfinance_connector, "run_ingress", provider_ingress)
    monkeypatch.setattr(
        rust_bridge, "run_csv_market_data_ingress_via_cli", file_ingress
    )
    monkeypatch.setattr(
        rust_bridge,
        "run_reference_ingress_validate_via_cli",
        reference_validate,
    )
    monkeypatch.setattr(
        rust_bridge,
        "run_market_data_bundle_v3_atomic_ingress_seal_via_cli",
        atomic_seal,
        raising=False,
    )
    monkeypatch.setattr(
        loader_module,
        "build_v3_atomic_ingress_seal_request",
        aggregate_builder,
        raising=False,
    )
    monkeypatch.setattr(
        loader_module,
        "materialize_v3_atomic_ingress_seal_request",
        aggregate_materializer,
        raising=False,
    )
    monkeypatch.setattr(
        loader_module.MarketDataBundleV3,
        "open",
        staticmethod(lambda _path: sentinel),
    )

    def forbidden(name: str) -> Any:
        def fail(*_args: Any, **_kwargs: Any) -> Any:
            pytest.fail(f"active v3 route reached forbidden Python work: {name}")

        return fail

    for name in (
        "_with_external_features",
        "_load_external_feature_frame",
        "_project_reference_feature_artifact",
        "_project_sealed_provider_artifact",
        "_ingress_to_active_bundle_projection",
    ):
        monkeypatch.setattr(
            MultiAssetMarketDataLoader,
            name,
            forbidden(name),
            raising=False,
        )
    monkeypatch.setattr(pd, "read_parquet", forbidden("pandas.read_parquet"))
    monkeypatch.setattr(pq, "ParquetFile", forbidden("pyarrow.parquet.ParquetFile"))
    monkeypatch.setattr(pq, "write_table", forbidden("pyarrow.parquet.write_table"))
    monkeypatch.setattr(pa, "table", forbidden("pyarrow.table"))
    return state


def test_handoff_contract_example_is_closed_and_schema_valid() -> None:
    schema = _json(HANDOFF_SCHEMA)
    example = _json(HANDOFF_EXAMPLE)
    Draft202012Validator.check_schema(schema)
    _contract_validator(schema).validate(example)
    atomic_schema = {
        "$schema": schema["$schema"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/atomicSealPayload",
    }
    _contract_validator(atomic_schema).validate(
        {
            "schema_version": ("market_data_loader_v3_atomic_ingress_seal_request.v1"),
            "execution_artifact": example["happy_path"]["execution_artifact"],
            "reference_artifacts": example["happy_path"]["reference_artifacts"],
            "aggregate_metadata": example["happy_path"]["aggregate_metadata"],
        }
    )
    assert schema["additionalProperties"] is False
    assert schema["$defs"]["executionArtifact"]["additionalProperties"] is False
    assert schema["$defs"]["referenceArtifact"]["additionalProperties"] is False
    assert schema["$defs"]["atomicSealPayload"]["additionalProperties"] is False


@pytest.mark.parametrize(
    ("container", "field"),
    [
        *(
            ("capability", field)
            for field in (
                "schema_version",
                "ownership_token",
                "allocator_root",
                "artifact_relative_path",
                "expected_hash",
                "stream_role",
                "canonical_source_id",
                "cleanup_authority",
            )
        ),
        *(
            ("metadata_accounting", field)
            for field in (
                "reserved_rows",
                "reserved_encoded_bytes",
                "reservation_phase",
            )
        ),
    ],
)
def test_atomic_payload_schema_rejects_each_missing_capability_accounting_field(
    container: str, field: str
) -> None:
    schema = _json(HANDOFF_SCHEMA)
    happy = _json(HANDOFF_EXAMPLE)["happy_path"]
    payload = {
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": copy.deepcopy(happy["execution_artifact"]),
        "reference_artifacts": copy.deepcopy(happy["reference_artifacts"]),
        "aggregate_metadata": copy.deepcopy(happy["aggregate_metadata"]),
    }
    payload["execution_artifact"][container].pop(field)
    atomic_schema = {
        "$schema": schema["$schema"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/atomicSealPayload",
    }
    with pytest.raises(ValidationError):
        _contract_validator(atomic_schema).validate(payload)


def test_handoff_contract_records_green_prerequisites_but_blocks_activation() -> None:
    contract = _json(HANDOFF_EXAMPLE)
    assert contract["prerequisites"] == {
        "reference_identity_r1": "pass",
        "reference_max_age_r2": "green",
    }
    assert contract["activation_gate"] == {
        "reference_max_age_r2_independent_final_review": ("required_before_activation"),
        "loader_contract_independent_final_review": "required_before_green",
        "status": "blocked_pending_r2_and_loader_independent_final_reviews",
    }


def test_handoff_contract_freezes_real_route_and_rust_owned_staging() -> None:
    contract = _json(HANDOFF_EXAMPLE)
    route = contract["active_route"]
    assert route["entrypoints"] == [
        "MultiAssetMarketDataLoader.load_bundle",
        "MultiAssetMarketDataLoader.load",
    ]
    assert route["rust_bundle_seal_calls"] == 1
    assert route["rust_atomic_endpoint"] == (
        "run_market_data_bundle_v3_atomic_ingress_seal_via_cli"
    )
    assert route["connector_loader_second_tabular_copy_count"] == 0
    assert route["legacy_frame_loader"] == "forbidden"
    assert route["python_reference_projection"] == "forbidden"
    assert route["python_raw_artifact_parquet_read"] == "forbidden"
    assert route["fallback"] == "forbidden"
    assert contract["atomic_seal"]["staging_authority"] == "rust_atomic_seal_only"
    assert contract["atomic_seal"]["python_adapter_role"] == (
        "descriptor_only_no_raw_artifact_open"
    )
    assert contract["atomic_seal"]["rust_permission_manifest"] == (
        "one_capability_per_artifact_owned_root_relative_path_and_expected_hash"
    )
    assert contract["atomic_seal"]["runtime_request_schema"] == (
        "#/$defs/atomicSealPayload"
    )
    assert contract["atomic_seal"]["runtime_request_validation"] == (
        "draft_2020_12_before_rust_endpoint_spy"
    )


def test_happy_fixture_binds_execution_and_references_completely_in_exact_order() -> (
    None
):
    contract = _json(HANDOFF_EXAMPLE)
    happy = contract["happy_path"]
    execution_fields = contract["execution_binding"]["artifact_fields"]
    reference_fields = contract["reference_binding"]["artifact_fields"]
    assert list(happy["execution_artifact"]) == execution_fields
    assert all(list(item) == reference_fields for item in happy["reference_artifacts"])
    declarations = happy["external_features"]
    artifacts = happy["reference_artifacts"]
    assert len(declarations) == len(artifacts) == 2
    assert (
        [item["feature_id"] for item in declarations]
        == [item["feature_spec"]["feature_id"] for item in artifacts]
        == ["provider_direction", "local_direction"]
    )
    assert declarations == [item["feature_spec"] for item in artifacts]
    descriptors = [happy["execution_artifact"], *artifacts]
    assert happy["aggregate_metadata"]["reserved_rows"] == sum(
        item["metadata_accounting"]["reserved_rows"] for item in descriptors
    )
    assert happy["aggregate_metadata"]["reserved_encoded_bytes"] == sum(
        item["metadata_accounting"]["reserved_encoded_bytes"] for item in descriptors
    )
    assert len({item["capability"]["ownership_token"] for item in descriptors}) == 3


def test_happy_fixture_recomputes_exact_canonical_utf8_metadata_accounting() -> None:
    happy = _json(HANDOFF_EXAMPLE)["happy_path"]
    descriptors = [
        happy["execution_artifact"],
        *happy["reference_artifacts"],
    ]
    expected_total_rows = 0
    expected_total_bytes = 0
    for descriptor in descriptors:
        without_accounting = {
            key: copy.deepcopy(value)
            for key, value in descriptor.items()
            if key != "metadata_accounting"
        }
        expected = _metadata_accounting_for_descriptor(without_accounting)
        assert descriptor["metadata_accounting"] == expected
        expected_total_rows += expected["reserved_rows"]
        expected_total_bytes += expected["reserved_encoded_bytes"]
    assert happy["aggregate_metadata"] == {
        "reserved_rows": expected_total_rows,
        "reserved_encoded_bytes": expected_total_bytes,
        "max_rows": 65536,
        "max_encoded_bytes": 64 * 1024 * 1024,
        "reservation_mode": "streaming_before_materialize",
    }


@pytest.mark.parametrize("large_value_kind", ["feature_field", "source_path"])
def test_descriptor_accounting_includes_large_feature_fields_and_source_paths(
    large_value_kind: str,
) -> None:
    happy = _json(HANDOFF_EXAMPLE)["happy_path"]
    index = 0 if large_value_kind == "feature_field" else 1
    descriptor = copy.deepcopy(happy["reference_artifacts"][index])
    descriptor.pop("metadata_accounting")
    original = _metadata_accounting_for_descriptor(descriptor)
    if large_value_kind == "feature_field":
        descriptor["feature_spec"]["field"] = "field_" + "x" * 4096
    else:
        descriptor["feature_spec"]["source"]["path"] = (
            "D:/" + "資料/" * 80 + "reference.csv"
        )
    changed = _metadata_accounting_for_descriptor(descriptor)
    assert changed["reserved_rows"] == original["reserved_rows"]
    assert changed["reserved_encoded_bytes"] > original["reserved_encoded_bytes"]


def test_contract_closes_cumulative_limits_codes_and_safe_ownership() -> None:
    contract = _json(HANDOFF_EXAMPLE)
    limits = contract["resource_limits"]
    assert limits == {
        "connector_batch_rows": 8192,
        "connector_batch_decoded_bytes": 64 * 1024 * 1024,
        "connector_batch_scope": "each_connector_batch_before_decode",
        "max_python_handoff_metadata_rows": 65536,
        "max_python_handoff_metadata_bytes": 64 * 1024 * 1024,
        "python_handoff_metadata_scope": (
            "execution_and_all_reference_artifact_descriptors_and_session_windows_combined"
        ),
        "python_handoff_metadata_enforcement": (
            "before_python_list_arrow_or_json_materialization"
        ),
        "metadata_budget_observer": (
            "IngressHandoffMetadataBudget.reserve_before_materialize"
        ),
        "metadata_reservation_unit": ("one_artifact_descriptor_or_one_session_window"),
        "canonical_metadata_encoding": (
            "canonical_json_utf8_sort_keys_compact_separators"
        ),
        "descriptor_byte_scope": (
            "complete_descriptor_without_metadata_accounting_plus_each_session_window_canonical_bytes"
        ),
        "metadata_accounting_authority": (
            "producer_computed_caller_reported_values_forbidden"
        ),
        "aggregate_builder_boundary": (
            "build_v3_atomic_ingress_seal_request_after_all_reservations"
        ),
        "aggregate_materializer_boundary": (
            "materialize_v3_atomic_ingress_seal_request_after_budget_snapshot"
        ),
        "overflow_side_effects": (
            "zero_aggregate_builder_json_arrow_materializer_and_rust_seal_calls_close_open_resources"
        ),
        "raw_artifact_materialization": "file_backed_descriptors_only",
    }
    assert contract["artifact_ownership"] == {
        "owner_before_seal": "loader_handoff",
        "capability_allocator": (
            "loader_mints_one_root_and_unforgeable_token_before_each_connector_call"
        ),
        "root_authority": "exact_allocator_issued_root_only",
        "token_binding": (
            "connector_returned_token_and_root_must_match_the_same_allocator_issue"
        ),
        "symlink_reparse_policy": (
            "reject_any_root_or_relative_component_with_symlink_or_reparse_identity"
        ),
        "cleanup_scope": "validated_connector_owned_artifact_roots_only",
        "local_input_files": "borrowed_never_deleted",
        "cleanup_order": "close_handles_then_remove_validated_owned_roots",
        "success": "remove_owned_connector_artifact_roots_after_seal_returns",
        "error": "remove_owned_connector_artifact_roots_before_reraising",
        "pre_seal_cancel": (
            "close_and_remove_already_created_owned_connector_artifact_roots"
        ),
    }
    assert set(contract["failure_semantics"].values()) >= {
        "execution_ingress_artifact_missing",
        "execution_ingress_artifact_outside_owned_root",
        "execution_ingress_artifact_hash_mismatch",
        "reference_ingress_artifact_missing",
        "reference_ingress_artifact_outside_owned_root",
        "reference_ingress_artifact_hash_mismatch",
        "reference_ingress_cardinality_mismatch",
        "reference_ingress_duplicate_feature",
        "reference_ingress_order_mismatch",
        "reference_ingress_identity_mismatch",
        "ingress_artifact_ownership_capability_invalid",
        "ingress_handoff_metadata_limit_exceeded",
        "canceled_before_bundle_seal",
    }


def test_real_active_v3_callgraph_contains_no_legacy_projection_or_tabular_work() -> (
    None
):
    assert not hasattr(MultiAssetMarketDataLoader, "load")
    bundle_source = inspect.getsource(MultiAssetMarketDataLoader.load_bundle)
    assert "_collect_v3_atomic_ingress_handoff" in bundle_source
    assert "frames = self.load(" not in bundle_source
    sources = _method_callgraph("_collect_v3_atomic_ingress_handoff")
    callgraph = "\n".join(sources.values())
    forbidden = {
        "_with_external_features",
        "_load_external_feature_frame",
        "_project_reference_feature_artifact",
        "_ingress_to_active_bundle_projection",
        "_project_sealed_provider_artifact",
        "_read_tabular_frame",
        "pd.read_parquet",
        "pq.ParquetFile",
        ".pivot(",
        ".pivot_table(",
        ".sort_index(",
        ".sort_values(",
        ".reindex(",
        ".fillna(",
        ".ffill(",
        ".bfill(",
        "shutil.copy2",
    }
    found = sorted(token for token in forbidden if token in callgraph)
    assert not found, f"forbidden active-v3 Python callgraph tokens: {found}"
    assert "reserve_before_materialize" in callgraph
    assert "build_v3_atomic_ingress_seal_request" in callgraph
    assert "materialize_v3_atomic_ingress_seal_request" in callgraph
    assert callgraph.find("reserve_before_materialize") < callgraph.find(
        "build_v3_atomic_ingress_seal_request"
    )
    assert callgraph.find("build_v3_atomic_ingress_seal_request") < callgraph.find(
        "materialize_v3_atomic_ingress_seal_request"
    )


def test_real_seal_adapter_is_descriptor_only_and_calls_one_rust_endpoint() -> None:
    source = inspect.getsource(bundle_module.seal_execution_ingress_as_v3)
    forbidden = {
        "shutil.copy2",
        "pq.ParquetFile",
        "pq.write_table",
        "pa.table",
        "pd.Timestamp",
        "pd.read_parquet",
    }
    found = sorted(token for token in forbidden if token in source)
    assert not found, f"Python work remains before Rust atomic seal: {found}"
    assert source.count("run_market_data_bundle_v3_atomic_ingress_seal_via_cli") == 1
    assert "ExecutionIngressArtifact" in source
    assert "ReferenceIngressArtifact" in source


def test_real_v3_provider_and_local_sources_reach_one_seal_in_declaration_order(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    spec = _spec(_features(tmp_path))
    state = _install_real_boundary_spies(monkeypatch, tmp_path, spec)
    loader = MultiAssetMarketDataLoader(repo_root=tmp_path)
    result = loader.load_bundle(spec, output_root=tmp_path / "bundles")

    assert result is state.rust_result
    assert state.source_calls == ["execution", "provider_direction", "local_direction"]
    assert state.closed_sources == state.source_calls
    assert len(state.rust_seal_calls) == 1
    assert len(state.aggregate_builder_calls) == 1
    assert len(state.aggregate_materializer_calls) == 1
    assert [item["item_kind"] for item in state.reservation_events] == [
        "session_window",
        "artifact_descriptor",
        "session_window",
        "artifact_descriptor",
        "session_window",
        "artifact_descriptor",
    ]
    seal = state.rust_seal_calls[0]
    assert seal["execution_artifact"]["source_identity"]["canonical_source_id"] == (
        "execution_1d"
    )
    assert [
        item["feature_spec"]["feature_id"] for item in seal["reference_artifacts"]
    ] == ["provider_direction", "local_direction"]
    assert all(not root.exists() for root in state.owned_roots)
    assert state.borrowed_local_source.is_file()
    assert state.external_sentinel.is_file()
    assert not list((tmp_path / "bundles").glob("mdbv3-sha256-*"))


_DESCRIPTOR_REQUIRED_FIELDS = [
    ("execution", field)
    for field in (
        "artifact_root",
        "artifact_relative_path",
        "content_hash",
        "capability",
        "metadata_accounting",
        "provider_id",
        "connector_id",
        "source_identity",
        "session_windows",
        "calendar_rules_version",
    )
] + [
    ("reference", field)
    for field in (
        "feature_spec",
        "artifact_root",
        "artifact_relative_path",
        "content_hash",
        "capability",
        "metadata_accounting",
        "connector_id",
        "source_identity",
        "session_windows",
        "calendar_rules_version",
    )
]


@pytest.mark.parametrize(("role", "field"), _DESCRIPTOR_REQUIRED_FIELDS)
def test_real_atomic_endpoint_schema_rejects_each_missing_descriptor_field(
    role: str, field: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def mutate(payload: dict[str, Any]) -> None:
        descriptor = (
            payload["execution_artifact"]
            if role == "execution"
            else payload["reference_artifacts"][0]
        )
        descriptor.pop(field)

    spec = _spec(_features(tmp_path))
    state = _install_real_boundary_spies(
        monkeypatch, tmp_path, spec, payload_mutator=mutate
    )
    with pytest.raises(MarketDataContractError, match=f"'{field}' is a required property") as error:
        MultiAssetMarketDataLoader(repo_root=tmp_path).load_bundle(
            spec, output_root=tmp_path / "bundles"
        )
    assert error.value.code == "v3_atomic_handoff_schema_invalid"
    assert error.value.details["path"] == (
        ["execution_artifact"] if role == "execution" else ["reference_artifacts", 0]
    )
    assert len(state.aggregate_builder_calls) == 1
    assert len(state.aggregate_materializer_calls) == 1
    assert not state.rust_seal_calls
    assert all(not root.exists() for root in state.owned_roots)
    assert state.external_sentinel.is_file()


@pytest.mark.parametrize(
    "mutation",
    [
        "execution_hash",
        "execution_root",
        "execution_source_identity",
        "reference_feature_identity",
        "capability_token_reuse",
        "reference_order",
    ],
)
def test_real_atomic_endpoint_rejects_changed_or_reordered_descriptor_binding(
    mutation: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    def mutate(payload: dict[str, Any]) -> None:
        if mutation == "execution_hash":
            payload["execution_artifact"]["content_hash"] = "f" * 64
        elif mutation == "execution_root":
            payload["execution_artifact"]["artifact_root"] = str(
                tmp_path / "must-never-delete"
            )
        elif mutation == "execution_source_identity":
            payload["execution_artifact"]["source_identity"]["canonical_source_id"] = (
                "changed_execution"
            )
        elif mutation == "reference_feature_identity":
            payload["reference_artifacts"][0]["feature_spec"]["field"] = "open"
        elif mutation == "capability_token_reuse":
            payload["reference_artifacts"][0]["capability"]["ownership_token"] = (
                payload["execution_artifact"]["capability"]["ownership_token"]
            )
        else:
            payload["reference_artifacts"].reverse()

    spec = _spec(_features(tmp_path))
    state = _install_real_boundary_spies(
        monkeypatch, tmp_path, spec, payload_mutator=mutate
    )
    with pytest.raises(AssertionError):
        MultiAssetMarketDataLoader(repo_root=tmp_path).load_bundle(
            spec, output_root=tmp_path / "bundles"
        )
    assert len(state.aggregate_builder_calls) == 1
    assert len(state.aggregate_materializer_calls) == 1
    assert len(state.rust_seal_calls) == 1
    assert all(not root.exists() for root in state.owned_roots)
    assert state.external_sentinel.is_file()


@pytest.mark.parametrize("role", ["execution", "reference"])
def test_ingress_artifacts_are_deep_frozen_root_relative_hash_bindings(
    role: str, tmp_path: Path
) -> None:
    source_identity_input = _source_identity(
        role=role,
        source_kind="provider_bars",
        source_id="execution_1d" if role == "execution" else "provider_direction",
        provider="yfinance",
        connector="yfinance_python_v1",
    )
    windows_input = [
        _session("2024-03-11", calendar="XNYS" if role == "execution" else "XKRX")
    ]
    if role == "execution":
        artifact_type = getattr(bundle_module, "ExecutionIngressArtifact")
        root = tmp_path / "connector-owned" / "execution-deep-freeze"
        relative = Path("raw-execution.parquet")
        path = _write_artifact(root / relative, b"execution")
        capability_input = _capability(
            root=root,
            relative=relative,
            content_hash=_sha256(path),
            role="execution",
            source_id="execution_1d",
        )
        accounting_input = _metadata_accounting_for_descriptor(
            {
                "artifact_root": str(root.resolve()),
                "artifact_relative_path": relative.as_posix(),
                "content_hash": _sha256(path),
                "capability": capability_input,
                "provider_id": "yfinance",
                "connector_id": "yfinance_python_v1",
                "source_identity": source_identity_input,
                "session_windows": [item.to_manifest() for item in windows_input],
                "calendar_rules_version": "fixture-2024-v1",
            }
        )
        artifact = artifact_type(
            artifact_root=root,
            artifact_relative_path=relative,
            content_hash=_sha256(path),
            capability=capability_input,
            metadata_accounting=accounting_input,
            provider_id="yfinance",
            connector_id="yfinance_python_v1",
            source_identity=source_identity_input,
            session_windows=windows_input,
            calendar_rules_version="fixture-2024-v1",
        )
    else:
        feature = _features(tmp_path)[0]
        root = tmp_path / "connector-owned" / "reference-deep-freeze"
        relative = Path("raw-reference.parquet")
        path = _write_artifact(root / relative, b"reference")
        capability_input = _capability(
            root=root,
            relative=relative,
            content_hash=_sha256(path),
            role="reference",
            source_id="provider_direction",
        )
        accounting_input = _metadata_accounting_for_descriptor(
            {
                "feature_spec": feature,
                "artifact_root": str(root.resolve()),
                "artifact_relative_path": relative.as_posix(),
                "content_hash": _sha256(path),
                "capability": capability_input,
                "connector_id": "yfinance_python_v1",
                "source_identity": source_identity_input,
                "session_windows": [item.to_manifest() for item in windows_input],
                "calendar_rules_version": "fixture-2024-v1",
            }
        )
        artifact = ReferenceIngressArtifact(
            feature_spec=feature,
            artifact_root=root,  # type: ignore[call-arg]
            artifact_relative_path=relative,  # type: ignore[call-arg]
            content_hash=_sha256(path),  # type: ignore[call-arg]
            capability=capability_input,  # type: ignore[call-arg]
            metadata_accounting=accounting_input,  # type: ignore[call-arg]
            connector_id="yfinance_python_v1",
            source_identity=source_identity_input,  # type: ignore[call-arg]
            session_windows=windows_input,
            calendar_rules_version="fixture-2024-v1",
        )
        feature["source"]["symbol"] = "^MUTATED"
        assert artifact.feature_spec["source"]["symbol"] == "^KS11"
    source_identity_input["canonical_source_id"] = "mutated"
    capability_input["ownership_token"] = "loader-cap-mutated"
    accounting_input["reserved_rows"] = 8192
    windows_input.append(_session("2024-03-12", calendar="XKRX"))
    assert artifact.source_identity["canonical_source_id"] != "mutated"
    assert artifact.capability["ownership_token"] != "loader-cap-mutated"
    assert artifact.metadata_accounting["reserved_rows"] == 2
    assert len(artifact.session_windows) == 1
    with pytest.raises(TypeError):
        artifact.source_identity["canonical_source_id"] = "mutated"  # type: ignore[index]
    with pytest.raises(TypeError):
        artifact.session_windows += (_session("2024-03-12", calendar="XKRX"),)
    with pytest.raises(TypeError):
        artifact.capability["ownership_token"] = "loader-cap-mutated"
    with pytest.raises(TypeError):
        artifact.metadata_accounting["reserved_rows"] = 8192
    assert _artifact_path(artifact).is_file()
    assert artifact.content_hash == _sha256(_artifact_path(artifact))


@pytest.mark.parametrize("role", ["execution", "reference"])
@pytest.mark.parametrize("failure", ["missing", "outside", "tampered"])
def test_ingress_artifacts_reject_untrusted_paths_with_exact_typed_codes(
    role: str, failure: str, tmp_path: Path
) -> None:
    root = tmp_path / "owned"
    root.mkdir()
    inside = _write_artifact(root / "raw.parquet", b"raw")
    outside = _write_artifact(tmp_path / "outside.parquet", b"outside")
    relative: Path = Path("raw.parquet")
    content_hash = _sha256(inside)
    if failure == "missing":
        relative = Path("missing.parquet")
    elif failure == "outside":
        relative = Path("..") / outside.name
        content_hash = _sha256(outside)
    else:
        content_hash = "0" * 64
    prefix = "execution" if role == "execution" else "reference"
    suffix = {
        "missing": "artifact_missing",
        "outside": "artifact_outside_owned_root",
        "tampered": "artifact_hash_mismatch",
    }[failure]
    expected = f"{prefix}_ingress_{suffix}"
    windows = (
        _session("2024-03-11", calendar="XNYS" if role == "execution" else "XKRX"),
    )
    capability = _capability(
        root=root,
        relative=relative,
        content_hash=content_hash,
        role=role,
        source_id="execution_1d" if role == "execution" else "provider_direction",
    )
    source_identity = _source_identity(
        role=role,
        source_kind="provider_bars",
        source_id="execution_1d" if role == "execution" else "provider_direction",
        provider="yfinance",
        connector="yfinance_python_v1",
    )
    with pytest.raises(MarketDataContractError) as captured:
        if role == "execution":
            artifact_type = getattr(bundle_module, "ExecutionIngressArtifact")
            accounting = _metadata_accounting_for_descriptor(
                {
                    "artifact_root": str(root.resolve()),
                    "artifact_relative_path": relative.as_posix(),
                    "content_hash": content_hash,
                    "capability": capability,
                    "provider_id": "yfinance",
                    "connector_id": "yfinance_python_v1",
                    "source_identity": source_identity,
                    "session_windows": [item.to_manifest() for item in windows],
                    "calendar_rules_version": "fixture-2024-v1",
                }
            )
            artifact_type(
                artifact_root=root,
                artifact_relative_path=relative,
                content_hash=content_hash,
                capability=capability,
                metadata_accounting=accounting,
                provider_id="yfinance",
                connector_id="yfinance_python_v1",
                source_identity=source_identity,
                session_windows=windows,
                calendar_rules_version="fixture-2024-v1",
            )
        else:
            feature = _features(tmp_path)[0]
            accounting = _metadata_accounting_for_descriptor(
                {
                    "feature_spec": feature,
                    "artifact_root": str(root.resolve()),
                    "artifact_relative_path": relative.as_posix(),
                    "content_hash": content_hash,
                    "capability": capability,
                    "connector_id": "yfinance_python_v1",
                    "source_identity": source_identity,
                    "session_windows": [item.to_manifest() for item in windows],
                    "calendar_rules_version": "fixture-2024-v1",
                }
            )
            ReferenceIngressArtifact(
                feature_spec=feature,
                artifact_root=root,  # type: ignore[call-arg]
                artifact_relative_path=relative,  # type: ignore[call-arg]
                content_hash=content_hash,  # type: ignore[call-arg]
                capability=capability,  # type: ignore[call-arg]
                metadata_accounting=accounting,  # type: ignore[call-arg]
                connector_id="yfinance_python_v1",
                source_identity=source_identity,  # type: ignore[call-arg]
                session_windows=windows,
                calendar_rules_version="fixture-2024-v1",
            )
    assert captured.value.code == expected
    assert not list((tmp_path / "bundles").glob("mdbv3-sha256-*"))


@pytest.mark.parametrize(
    "limit_kind",
    ["rows", "session_bytes", "feature_field_bytes", "source_path_bytes"],
)
def test_real_v3_handoff_caps_execution_and_all_reference_metadata_together(
    limit_kind: str, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    spec = _spec(_features(tmp_path))
    if limit_kind == "rows":
        for module in (bundle_module, loader_module):
            monkeypatch.setattr(
                module, "_V3_HANDOFF_METADATA_MAX_ROWS", 2, raising=False
            )
        state = _install_real_boundary_spies(monkeypatch, tmp_path, spec)
    elif limit_kind == "session_bytes":
        for module in (bundle_module, loader_module):
            monkeypatch.setattr(
                module, "_V3_HANDOFF_METADATA_MAX_BYTES", 128, raising=False
            )
        state = _install_real_boundary_spies(
            monkeypatch, tmp_path, spec, label_padding=1024
        )
    elif limit_kind == "feature_field_bytes":
        spec["external_features"][0]["field"] = "field_" + "x" * 4096
        for module in (bundle_module, loader_module):
            monkeypatch.setattr(
                module, "_V3_HANDOFF_METADATA_MAX_BYTES", 2500, raising=False
            )
        state = _install_real_boundary_spies(monkeypatch, tmp_path, spec)
    else:
        long_source = (
            tmp_path
            / ("long-source-" + "資料" * 30)
            / ("nested-" + "路徑" * 20)
            / "reference.csv"
        )
        spec["external_features"][1]["source"]["path"] = str(long_source)
        for module in (bundle_module, loader_module):
            monkeypatch.setattr(
                module, "_V3_HANDOFF_METADATA_MAX_BYTES", 7000, raising=False
            )
        state = _install_real_boundary_spies(monkeypatch, tmp_path, spec)
    with pytest.raises(MarketDataContractError) as captured:
        MultiAssetMarketDataLoader(repo_root=tmp_path).load_bundle(
            spec, output_root=tmp_path / "bundles"
        )
    assert captured.value.code == "ingress_handoff_metadata_limit_exceeded"
    if limit_kind == "feature_field_bytes":
        assert state.source_calls == ["execution", "provider_direction"]
    elif limit_kind == "source_path_bytes":
        assert state.source_calls == [
            "execution",
            "provider_direction",
            "local_direction",
        ]
    else:
        assert 1 <= len(state.source_calls) < 3
    assert state.closed_sources == state.source_calls
    assert len(state.reservation_events) <= 5
    assert not state.aggregate_builder_calls
    assert not state.aggregate_materializer_calls
    assert not state.rust_seal_calls
    assert all(not root.exists() for root in state.owned_roots)
    assert state.borrowed_local_source.is_file()
    assert state.external_sentinel.is_file()
    assert not list((tmp_path / "bundles").glob("mdbv3-sha256-*"))


@pytest.mark.parametrize(
    "malicious_capability", ["outside_root", "token_mismatch", "symlink_root"]
)
def test_real_v3_rejects_forged_or_alias_owned_root_without_external_cleanup(
    malicious_capability: str,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    spec = _spec(_features(tmp_path))
    state = _install_real_boundary_spies(
        monkeypatch,
        tmp_path,
        spec,
        malicious_capability=malicious_capability,
    )
    with pytest.raises(MarketDataContractError) as captured:
        MultiAssetMarketDataLoader(repo_root=tmp_path).load_bundle(
            spec, output_root=tmp_path / "bundles"
        )
    assert captured.value.code == "ingress_artifact_ownership_capability_invalid"
    assert state.source_calls == ["execution", "provider_direction"]
    assert state.closed_sources == state.source_calls
    assert not state.aggregate_builder_calls
    assert not state.aggregate_materializer_calls
    assert not state.rust_seal_calls
    assert state.external_sentinel.read_bytes() == b"keep"
    assert state.borrowed_local_source.is_file()
    if malicious_capability in {"outside_root", "symlink_root"}:
        assert state.unallocated_paths
        assert all(
            path.parent == state.external_sentinel.parent.resolve()
            for path in state.unallocated_paths
        )
        assert all(path.read_bytes() == b"provider_direction" for path in state.unallocated_paths)
    else:
        assert not state.unallocated_paths
    assert all(not path.exists() for path in state.owned_paths)
    assert all(not root.exists() for root in state.owned_roots)
    assert not list((tmp_path / "bundles").glob("mdbv3-sha256-*"))


def test_real_v3_seal_error_cleans_created_execution_and_multi_reference_artifacts(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    spec = _spec(_features(tmp_path))
    state = _install_real_boundary_spies(
        monkeypatch,
        tmp_path,
        spec,
        seal_error=MarketDataContractError(
            "reference_ingress_artifact_hash_mismatch",
            "reference ingress hash mismatch",
            provider="external_feature",
        ),
    )
    with pytest.raises(MarketDataContractError) as captured:
        MultiAssetMarketDataLoader(repo_root=tmp_path).load_bundle(
            spec, output_root=tmp_path / "bundles"
        )
    assert captured.value.code == "reference_ingress_artifact_hash_mismatch"
    assert state.source_calls == ["execution", "provider_direction", "local_direction"]
    assert len(state.rust_seal_calls) == 1
    assert len(state.aggregate_builder_calls) == 1
    assert len(state.aggregate_materializer_calls) == 1
    assert state.closed_sources == state.source_calls
    assert all(not root.exists() for root in state.owned_roots)
    assert state.borrowed_local_source.is_file()
    assert state.external_sentinel.is_file()
    assert not list((tmp_path / "bundles").glob("mdbv3-sha256-*"))


@pytest.mark.parametrize(
    ("failure", "expected_code"),
    [
        ("missing", "reference_ingress_cardinality_mismatch"),
        ("reordered", "reference_ingress_order_mismatch"),
        ("identity", "reference_ingress_identity_mismatch"),
        ("duplicate", "reference_ingress_duplicate_feature"),
    ],
)
def test_reference_handoff_rejects_nonexact_input_without_sorting(
    failure: str, expected_code: str, tmp_path: Path
) -> None:
    spec = _spec(_features(tmp_path))
    artifacts = _reference_artifacts(tmp_path, spec["external_features"])
    if failure == "missing":
        supplied = artifacts[:1]
    elif failure == "reordered":
        supplied = tuple(reversed(artifacts))
    elif failure == "identity":
        changed = copy.deepcopy(spec["external_features"][1])
        changed["field"] = "different_value"
        supplied = (artifacts[0], replace(artifacts[1], feature_spec=changed))
    else:
        supplied = (artifacts[0], artifacts[0])
    with pytest.raises(MarketDataContractError) as captured:
        bundle_module._validated_reference_ingresses(
            declared=spec["external_features"],
            supplied=supplied,
            execution_stream_id="execution_1d",
            destination_calendar_id="XNYS",
            destination_timezone="America/New_York",
        )
    assert captured.value.code == expected_code
    assert not list((tmp_path / "bundles").glob("mdbv3-sha256-*"))


def test_cancel_after_real_sources_cleans_all_owned_roots_and_publishes_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    spec = _spec(_features(tmp_path))
    state = _install_real_boundary_spies(monkeypatch, tmp_path, spec)

    def cancellation_check() -> bool:
        return len(state.source_calls) == 3

    with pytest.raises(MarketDataContractError) as captured:
        MultiAssetMarketDataLoader(repo_root=tmp_path).load_bundle(
            spec,
            output_root=tmp_path / "bundles",
            cancellation_check=cancellation_check,  # type: ignore[call-arg]
        )
    assert captured.value.code == "canceled_before_bundle_seal"
    assert state.source_calls == ["execution", "provider_direction", "local_direction"]
    assert state.closed_sources == state.source_calls
    assert not state.aggregate_builder_calls
    assert not state.aggregate_materializer_calls
    assert not state.rust_seal_calls
    assert all(not root.exists() for root in state.owned_roots)
    assert all(not path.exists() for path in state.owned_paths)
    assert state.borrowed_local_source.is_file()
    assert state.external_sentinel.is_file()
    assert not list((tmp_path / "bundles").glob("mdbv3-sha256-*"))
