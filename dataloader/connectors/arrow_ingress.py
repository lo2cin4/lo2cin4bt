"""Bounded untrusted Arrow transport shared by Python data connectors.

Python may acquire and encode native values here.  It cannot validate or seal
canonical market data; that authority remains in the Rust ingress operation.
"""

from __future__ import annotations

import hashlib
import json
import os
import secrets
import shutil
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Mapping, Protocol
from zoneinfo import ZoneInfo

import pyarrow as pa  # type: ignore[import-untyped]

from runtime_contracts.provider_authority import MarketDataContractError


PRODUCTION_BATCH_ROWS = 8_192
PRODUCTION_MAX_LIVE_BYTES = 64 * 1024 * 1024


def reference_availability_evidence(request: Mapping[str, Any]) -> str:
    """Select the single declared provider evidence label for a reference row."""

    model = str(
        (request.get("availability_assumption") or {}).get("model") or ""
    )
    evidence = {
        "source_session_close_plus_lag": "source_session_close",
        "source_bar_close_plus_lag": "source_bar_close",
    }.get(model)
    if evidence is None:
        raise MarketDataContractError(
            "python_connector_availability_invalid",
            "provider reference availability model is unsupported",
            provider=str(request.get("provider_id") or ""),
            details={"model": model},
        )
    return evidence


def normalize_provider_event_key(value: Any, request: Mapping[str, Any]) -> str:
    """Return a canonical UTC bar-close key for Python provider transports."""

    bar_spec = request.get("bar_spec") or {}
    unit = str(bar_spec.get("unit") or "")
    if unit == "day":
        if isinstance(value, datetime):
            return value.date().isoformat()
        return str(value).split("T", 1)[0].split(" ", 1)[0]
    try:
        if isinstance(value, datetime):
            timestamp = value
        else:
            timestamp = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except (TypeError, ValueError) as exc:
        raise MarketDataContractError(
            "python_connector_time_invalid",
            "provider bar timestamp is not a valid ISO datetime",
            provider=str(request.get("provider_id") or "python_connector"),
            details={"connector_id": request.get("connector_id")},
        ) from exc
    if timestamp.tzinfo is None:
        timezone_name = str(request.get("native_timezone") or "UTC")
        try:
            timestamp = timestamp.replace(tzinfo=ZoneInfo(timezone_name))
        except Exception as exc:  # pragma: no cover - invalid config is caught upstream
            raise MarketDataContractError(
                "python_connector_timezone_invalid",
                "provider bar timezone is not a certified IANA timezone",
                provider=str(request.get("provider_id") or "python_connector"),
                details={"timezone": timezone_name},
            ) from exc
    step = bar_spec.get("step")
    if not isinstance(step, int) or isinstance(step, bool) or step <= 0:
        raise MarketDataContractError(
            "python_connector_time_invalid",
            "intraday bar step must be a positive integer",
            provider=str(request.get("provider_id") or "python_connector"),
            details={"bar_spec": dict(bar_spec)},
        )
    multiplier = {"minute": 60, "hour": 3600}.get(unit)
    if multiplier is None:
        raise MarketDataContractError(
            "python_connector_time_invalid",
            "intraday provider bar unit is unsupported",
            provider=str(request.get("provider_id") or "python_connector"),
            details={"bar_spec": dict(bar_spec)},
        )
    closed = timestamp.astimezone(timezone.utc) + timedelta(seconds=step * multiplier)
    return closed.isoformat().replace("+00:00", "Z")


class LiveByteLedger(Protocol):
    def reserve(self, category: str, byte_count: int) -> Any: ...

    def release(self, reservation: Any) -> None: ...


class PythonLiveByteLedger:
    """Tracks simultaneously live Python allocations and fails before growth."""

    def __init__(self, *, limit_bytes: int = PRODUCTION_MAX_LIVE_BYTES) -> None:
        self.limit_bytes = limit_bytes
        self.current_bytes = 0
        self.peak_bytes = 0
        self._active: dict[str, int] = {}

    def reserve(self, category: str, byte_count: int) -> str:
        byte_count = max(0, int(byte_count))
        if category in self._active:
            raise RuntimeError(f"duplicate live-byte reservation: {category}")
        proposed = self.current_bytes + byte_count
        if proposed > self.limit_bytes:
            raise MarketDataContractError(
                "python_connector_live_byte_limit_exceeded",
                "Python connector live-memory limit would be exceeded",
                provider="python_connector",
                details={
                    "category": category,
                    "observed_bytes": proposed,
                    "limit_bytes": self.limit_bytes,
                },
            )
        self._active[category] = byte_count
        self.current_bytes = proposed
        self.peak_bytes = max(self.peak_bytes, proposed)
        return category

    def release(self, reservation: str) -> None:
        byte_count = self._active.pop(reservation)
        self.current_bytes -= byte_count


@dataclass
class ScratchTransportOwner:
    """Owns exactly one unpredictable contained transport directory."""

    root: Path
    scratch_root: Path
    ownership_token: str

    @classmethod
    def create(
        cls, scratch_root: Path | str, *, request_id: str
    ) -> "ScratchTransportOwner":
        base = Path(scratch_root)
        base.mkdir(parents=True, exist_ok=True)
        resolved_base = base.resolve()
        for _attempt in range(16):
            token = secrets.token_hex(32)
            safe_request = hashlib.sha256(request_id.encode("utf-8")).hexdigest()[:12]
            root = resolved_base / f"{safe_request}-{secrets.token_hex(12)}"
            try:
                root.mkdir(mode=0o700, exist_ok=False)
            except FileExistsError:
                continue
            if root.parent.resolve() != resolved_base:
                root.rmdir()
                raise RuntimeError("scratch owner escaped configured root")
            return cls(root=root, scratch_root=resolved_base, ownership_token=token)
        raise RuntimeError("unable to allocate exclusive connector scratch")

    @property
    def ownership_token_hash(self) -> str:
        return hashlib.sha256(self.ownership_token.encode("utf-8")).hexdigest()

    def cleanup(self) -> None:
        if self.root.exists() and self.root.parent.resolve() == self.scratch_root:
            shutil.rmtree(self.root)


EXECUTION_SCHEMA = pa.schema(
    [
        pa.field("source_unit_id", pa.string(), nullable=False),
        pa.field("source_unit_ordinal", pa.uint64(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("native_event_key", pa.string(), nullable=False),
        pa.field("open", pa.float64(), nullable=False),
        pa.field("high", pa.float64(), nullable=False),
        pa.field("low", pa.float64(), nullable=False),
        pa.field("close", pa.float64(), nullable=False),
        pa.field("volume", pa.float64(), nullable=False),
        pa.field("native_row_ordinal", pa.uint64(), nullable=False),
    ]
)
REFERENCE_SCHEMA = pa.schema(
    [
        pa.field("source_unit_id", pa.string(), nullable=False),
        pa.field("source_unit_ordinal", pa.uint64(), nullable=False),
        pa.field("feature_id", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("native_event_key", pa.string(), nullable=False),
        pa.field("value", pa.float64(), nullable=False),
        pa.field("availability_evidence", pa.string(), nullable=False),
        pa.field("native_row_ordinal", pa.uint64(), nullable=False),
    ]
)

EXPLICIT_REFERENCE_SCHEMA = pa.schema(
    [
        pa.field("source_unit_id", pa.string(), nullable=False),
        pa.field("source_unit_ordinal", pa.uint64(), nullable=False),
        pa.field("feature_id", pa.string(), nullable=False),
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("native_event_key", pa.string(), nullable=False),
        pa.field("native_available_key", pa.string(), nullable=False),
        pa.field("value", pa.float64(), nullable=False),
        pa.field("availability_evidence", pa.string(), nullable=False),
        pa.field("native_row_ordinal", pa.uint64(), nullable=False),
    ]
)


def new_arrow_builder(rows: list[dict[str, Any]], schema: pa.Schema) -> pa.RecordBatch:
    return pa.RecordBatch.from_pylist(rows, schema=schema)


def new_ipc_writer(handle: Any, schema: pa.Schema) -> Any:
    return pa.ipc.new_stream(handle, schema)


def _physical_schema(schema: pa.Schema) -> list[dict[str, Any]]:
    arrow_type = {
        pa.string(): "utf8",
        pa.uint64(): "uint64",
        pa.float64(): "float64",
    }
    return [
        {
            "name": field.name,
            "arrow_type": arrow_type[field.type],
            "nullable": field.nullable,
        }
        for field in schema
    ]


def _batch_hash(batch: pa.RecordBatch) -> tuple[str, int]:
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    encoded = sink.getvalue().to_pybytes()
    return hashlib.sha256(encoded).hexdigest(), len(encoded)


class TransportSession:
    """Writes accepted native responses as bounded Arrow record batches."""

    def __init__(
        self,
        request: Mapping[str, Any],
        *,
        scratch_root: Path | str,
        live_byte_ledger: LiveByteLedger,
        builder_factory: Callable[[list[dict[str, Any]], pa.Schema], pa.RecordBatch],
        writer_factory: Callable[[Any, pa.Schema], Any],
    ) -> None:
        self.request = dict(request)
        self.ledger = live_byte_ledger
        self.owner = ScratchTransportOwner.create(
            scratch_root, request_id=str(request["request_id"])
        )
        self.transport_path = self.owner.root / "transport.arrow"
        self.manifest_path = self.owner.root / "transport-manifest.json"
        explicit_reference = (
            request["stream_role"] == "reference"
            and (request.get("availability_assumption") or {}).get("model")
            == "explicit_column"
        )
        self.explicit_reference = explicit_reference
        self.schema = (
            EXPLICIT_REFERENCE_SCHEMA
            if explicit_reference
            else REFERENCE_SCHEMA
            if request["stream_role"] == "reference"
            else EXECUTION_SCHEMA
        )
        self._handle = self.transport_path.open("xb")
        self._writer: Any | None = None
        self._builder_factory = builder_factory
        self._writer_factory = writer_factory
        self.batches: list[dict[str, Any]] = []
        self._accepted_event_labels: set[str] = set()
        self._closed = False

    def append_batch(
        self,
        rows: list[dict[str, Any]],
        *,
        source_units: list[dict[str, Any]],
    ) -> None:
        if not rows or len(rows) > PRODUCTION_BATCH_ROWS:
            raise ValueError("transport batch row count is outside the fixed contract")
        estimated = max(
            1,
            sum(
                len(str(value).encode("utf-8"))
                for row in rows
                for value in row.values()
            ),
        )
        record_reservation = self.ledger.reserve("record_batch", estimated)
        writer_reservation: Any | None = None
        try:
            batch = self._builder_factory(rows, self.schema)
            self._accepted_event_labels.update(
                str(row.get("native_event_key") or "").split("T", 1)[0]
                for row in rows
                if row.get("native_event_key")
            )
            if self._writer is None:
                writer_reservation = self.ledger.reserve("ipc_writer", 64 * 1024)
                self._writer = self._writer_factory(self._handle, self.schema)
            else:
                writer_reservation = self.ledger.reserve("ipc_writer", 64 * 1024)
            payload_hash, encoded_bytes = _batch_hash(batch)
            self._writer.write_batch(batch)
            self.batches.append(
                {
                    "sequence": len(self.batches),
                    "row_count": len(rows),
                    "encoded_bytes": encoded_bytes,
                    "source_units": source_units,
                    "payload_hash": payload_hash,
                }
            )
        finally:
            if writer_reservation is not None:
                self.ledger.release(writer_reservation)
            self.ledger.release(record_reservation)

    def finish(
        self,
        *,
        attempts: list[dict[str, Any]],
        max_native_rows: int,
        max_native_bytes: int,
        request_identity_extra: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        if not self.batches:
            raise MarketDataContractError(
                "python_connector_empty_response",
                "Provider returned no accepted rows",
                provider=str(self.request["provider_id"]),
            )
        self._close_writer()
        transport_hash = hashlib.sha256(self.transport_path.read_bytes()).hexdigest()
        request_identity = {
            key: self.request[key]
            for key in (
                "request_id",
                "window",
                "symbols",
                "bar_spec",
                "price_basis",
                "source_calendar_id",
                "native_timezone",
            )
        }
        # The official exchange schedule is part of the untrusted transport
        # identity so Rust can validate daily event timestamps against actual
        # early-close sessions (for example XNYS Thanksgiving Friday), rather
        # than a weekday/regular-hours approximation.
        request_identity["session_windows"] = _transport_session_windows(
            self.request,
            accepted_event_labels=self._accepted_event_labels,
        )
        if self.request.get("stream_role") == "reference":
            request_identity["availability_assumption"] = self.request[
                "availability_assumption"
            ]
            request_identity["feature_id"] = self.request["feature_id"]
        if request_identity_extra:
            request_identity.update(request_identity_extra)
        manifest = {
            "schema_version": "python_connector_transport.v1",
            "contract_id": "lo2cin4bt.python_connector_transport.v1",
            "trust_state": "untrusted_python_transport",
            "transport": "arrow_ipc_stream",
            "provider_id": self.request["provider_id"],
            "connector_id": self.request["connector_id"],
            "stream_role": self.request["stream_role"],
            "request_identity": request_identity,
            "native_payload": {
                "kind": (
                    "reference_native_explicit_timestamps"
                    if self.explicit_reference
                    else "reference_native_scalars"
                    if self.request["stream_role"] == "reference"
                    else "execution_native_bars"
                ),
                "physical_schema": _physical_schema(self.schema),
            },
            "scratch": {
                "contained_relative_path": str(
                    self.transport_path.relative_to(self.owner.scratch_root)
                ).replace("\\", "/"),
                "ownership_token_hash": self.owner.ownership_token_hash,
                "exclusive_create": True,
                "writer_closed": True,
                "fsync_completed": True,
                "manifest_schema_hash": hashlib.sha256(
                    json.dumps(
                        _physical_schema(self.schema),
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest(),
            },
            "resource_limits": {
                "batch_rows": PRODUCTION_BATCH_ROWS,
                "python_live_bytes": PRODUCTION_MAX_LIVE_BYTES,
                "rust_live_bytes": PRODUCTION_MAX_LIVE_BYTES,
                "native_response_rows": max(1, max_native_rows),
                "native_response_bytes": max(1, max_native_bytes),
            },
            "attempts": attempts,
            "batches": self.batches,
            "transport_content_hash": transport_hash,
        }
        with self.manifest_path.open("x", encoding="utf-8", newline="\n") as handle:
            json.dump(manifest, handle, sort_keys=True, separators=(",", ":"))
            handle.flush()
            os.fsync(handle.fileno())
        peak = getattr(self.ledger, "peak_bytes", getattr(self.ledger, "peak", 0))
        return {
            **manifest,
            "transport_manifest": str(
                self.manifest_path.relative_to(self.owner.scratch_root)
            ).replace("\\", "/"),
            "ownership_token": self.owner.ownership_token,
            "resource_usage": {
                "peak_python_live_bytes": int(peak),
                "max_native_response_rows": max_native_rows,
                "max_native_response_bytes": max_native_bytes,
            },
        }

    def abort(self) -> None:
        try:
            self._close_writer()
        finally:
            self.owner.cleanup()

    def _close_writer(self) -> None:
        if self._closed:
            return
        if self._writer is not None:
            self._writer.close()
        self._handle.flush()
        os.fsync(self._handle.fileno())
        self._handle.close()
        self._closed = True


def validate_python_connector_transport_semantics(payload: Mapping[str, Any]) -> None:
    window = payload["request_identity"]["window"]
    start = datetime.fromisoformat(str(window["start"]).replace("Z", "+00:00"))
    end = datetime.fromisoformat(str(window["end_exclusive"]).replace("Z", "+00:00"))
    if start >= end:
        raise ValueError("start must be before end_exclusive")


def _transport_session_windows(
    request: Mapping[str, Any],
    *,
    accepted_event_labels: set[str] | None = None,
) -> list[dict[str, str]]:
    """Materialize official session open/close bounds for one transport.

    This is metadata only; Rust remains the authority that accepts/rejects the
    Arrow rows.  Keeping the exact schedule in the signed transport identity
    prevents the connector from silently replacing exchange half-days with a
    regular close.
    """

    existing = request.get("session_windows")
    if isinstance(existing, list):
        values = [dict(item) for item in existing if isinstance(item, Mapping)]
        if accepted_event_labels and str((request.get("bar_spec") or {}).get("unit")) == "day":
            values = [
                item
                for item in values
                if str(item.get("session_label") or "") in accepted_event_labels
            ]
        return values
    calendar_id = str(request.get("source_calendar_id") or "")
    window = request.get("window") or {}
    try:
        start = datetime.fromisoformat(str(window["start"]).replace("Z", "+00:00"))
        end = datetime.fromisoformat(str(window["end_exclusive"]).replace("Z", "+00:00"))
    except (KeyError, TypeError, ValueError):
        return []
    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)
    else:
        start = start.astimezone(timezone.utc)
    if end.tzinfo is None:
        end = end.replace(tzinfo=timezone.utc)
    else:
        end = end.astimezone(timezone.utc)
    if not start < end:
        return []
    if calendar_id == "CRYPTO_24_7":
        labels = []
        current = start.date()
        last = (end - timedelta(microseconds=1)).date()
        while current <= last:
            labels.append(current)
            current += timedelta(days=1)
        values = [
            {
                "session_label": label.isoformat(),
                "open_timestamp": datetime(
                    label.year, label.month, label.day, tzinfo=timezone.utc
                ).isoformat().replace("+00:00", "Z"),
                "close_timestamp": (
                    datetime(label.year, label.month, label.day, tzinfo=timezone.utc)
                    + timedelta(days=1)
                ).isoformat().replace("+00:00", "Z"),
            }
            for label in labels
        ]
        if accepted_event_labels:
            values = [
                item
                for item in values
                if str(item.get("session_label") or "") in accepted_event_labels
            ]
        return values
    try:
        import exchange_calendars as xcals  # type: ignore[import-untyped]

        calendar = xcals.get_calendar(calendar_id)
        sessions = calendar.sessions_in_range(start.date(), (end - timedelta(microseconds=1)).date())
    except Exception:
        # Unsupported calendars are rejected by the Rust certified-calendar
        # gate; do not invent a schedule here.
        return []
    values = [
        {
            "session_label": str(session.date()),
            "open_timestamp": calendar.session_open(session)
            .tz_convert("UTC")
            .isoformat()
            .replace("+00:00", "Z"),
            "close_timestamp": calendar.session_close(session)
            .tz_convert("UTC")
            .isoformat()
            .replace("+00:00", "Z"),
        }
        for session in sessions
    ]
    if accepted_event_labels and str((request.get("bar_spec") or {}).get("unit")) == "day":
        values = [
            item
            for item in values
            if str(item.get("session_label") or "") in accepted_event_labels
        ]
    return values


def _produce_transport(
    request: Mapping[str, Any],
    *,
    scratch_root: Path | str,
    adapter: Any,
    cancellation_check: Callable[[], bool],
) -> dict[str, Any]:
    return adapter.produce_transport(
        request,
        scratch_root=scratch_root,
        cancellation_check=cancellation_check,
    )


def run_python_connector_ingress_via_cli(payload: dict[str, Any]) -> dict[str, Any]:
    """Lazy bridge import keeps provider-only certification free of Rust startup."""

    from runtime_transport.rust_core_bridge import (
        run_python_connector_ingress_via_cli as rust_bridge,
    )

    return rust_bridge(payload)


def run_python_arrow_ingress(
    request: Mapping[str, Any],
    *,
    scratch_root: Path | str,
    output_root: Path | str,
    adapter: Any,
    cancellation_check: Callable[[], bool],
    progress_callback: Callable[[dict[str, Any]], None] | None = None,
    metadata_observer: Any | None = None,
) -> dict[str, Any]:
    """Acquire an untrusted transport and return only the Rust-sealed result."""

    _ = metadata_observer
    produced = _produce_transport(
        request,
        scratch_root=scratch_root,
        adapter=adapter,
        cancellation_check=cancellation_check,
    )
    scratch = Path(scratch_root)
    manifest_path = scratch / produced["transport_manifest"]
    manifest_hash = (
        hashlib.sha256(manifest_path.read_bytes()).hexdigest()
        if manifest_path.exists()
        else "0" * 64
    )
    ingress_request = {
        "schema_version": "python_connector_ingress_request.v1",
        "transport_manifest": produced["transport_manifest"],
        "expected_provider_id": request["provider_id"],
        "expected_connector_id": request["connector_id"],
        "expected_stream_role": request["stream_role"],
        "expected_request_id": request["request_id"],
        "expected_canonical_source_id": request.get(
            "canonical_source_id", "execution_1d"
        ),
        "expected_transport_content_hash": produced.get(
            "transport_content_hash", "0" * 64
        ),
        "expected_manifest_content_hash": manifest_hash,
        "scratch_root": str(scratch),
        "ownership_token": produced.get("ownership_token", "0" * 32),
        "output_root": str(output_root),
        "destination_name": request.get("destination_name", "canonical.parquet"),
        "resource_limits": {
            "batch_rows": PRODUCTION_BATCH_ROWS,
            "rust_live_bytes": PRODUCTION_MAX_LIVE_BYTES,
        },
        "cancellation": {
            "token_id": request.get("cancellation_token_id", request["request_id"]),
            "checkpoint": "between_batches_and_source_units",
        },
    }
    result = run_python_connector_ingress_via_cli(ingress_request)
    ownership = request.get("ownership_capability")
    artifact = result.get("artifact")
    if isinstance(ownership, Mapping) and isinstance(artifact, dict):
        relative = str(
            artifact.get("relative_path")
            or Path(str(artifact.get("published_path") or "")).name
        )
        content_hash = str(artifact.get("content_hash") or "")
        artifact["artifact_root"] = str(Path(output_root).resolve())
        artifact["capability"] = {
            **dict(ownership),
            "schema_version": "loader_artifact_capability.v1",
            "artifact_relative_path": relative,
            "expected_hash": content_hash,
        }
        result["source_identity"] = {
            "schema_version": "connector_source_identity.v1",
            "stream_role": str(request["stream_role"]),
            "source_kind": str(request.get("source_kind") or "provider_bars"),
            "canonical_source_id": str(
                request.get("canonical_source_id") or "execution"
            ),
            "provider_id": str(request["provider_id"]),
            "connector_id": str(request["connector_id"]),
        }
    if progress_callback is not None:
        for progress in result.get("progress_events", [result.get("progress")]):
            if progress is not None:
                progress_callback(progress)
    return result
