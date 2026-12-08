"""Content-addressed MarketDataBundle v3 runtime boundary.

Python owns the typed handoff and immutable consumer handle. Rust owns replay,
validation, reference eligibility, hashing, and atomic sealing.
"""

from __future__ import annotations

import copy
import hashlib
import json
import re
from dataclasses import dataclass, field
from types import MappingProxyType
from pathlib import Path
from typing import Any, Dict, Mapping, Sequence, cast

import pandas as pd
import pyarrow.parquet as pq
from jsonschema import Draft202012Validator  # type: ignore[import-untyped]

from runtime_contracts.timeframe_contracts import parse_external_feature_max_age_ns
from runtime_contracts.request_coverage import validate_request_coverage_contract
from runtime_contracts.provider_authority import MarketDataContractError


TIME_COLUMN = "Time"
TIMELINE_TABLE = "execution_timeline"
_BARS = ("open", "high", "low", "close", "volume")
_TABLE_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
V3_SCHEMA_VERSION = "market_data_bundle.v3"
# Aggregate descriptor/session-window budget across parents. Each raw or stock
# parent retains its own 32,768-row limit.
V3_HANDOFF_METADATA_MAX_ROWS = 65_536
V3_HANDOFF_METADATA_MAX_BYTES = 64 * 1024 * 1024
_V3_MANIFEST_SCHEMA_PATH = (
    Path(__file__).resolve().parents[1]
    / "backtester" / "contracts" / "runtime" / "market-data-bundle-v3.schema.json"
)


def _validate_availability_max_age(value: Any) -> None:
    if isinstance(value, Mapping) and "max_age" in value:
        parse_external_feature_max_age_ns(value["max_age"])


def _validate_external_feature_max_age(feature: Any) -> None:
    if isinstance(feature, Mapping):
        _validate_availability_max_age(feature.get("availability"))



def _validate_xm2c_stream_coverage(value: Any) -> None:
    """Validate one stream coverage object without inferring missing metadata."""
    if value is None:
        return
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

def _validate_v3_reference_max_ages(manifest: Mapping[str, Any]) -> None:
    streams = manifest.get("reference_streams")
    if not isinstance(streams, list):
        return
    for stream in streams:
        if not isinstance(stream, Mapping):
            continue
        _validate_availability_max_age(stream.get("availability_identity"))
        feature_identity = stream.get("feature_identity")
        if isinstance(feature_identity, Mapping):
            _validate_availability_max_age(feature_identity.get("availability"))


def _execution_bar_duration(bar_spec: Mapping[str, Any]) -> pd.Timedelta:
    step = int(bar_spec.get("step") or 0)
    unit = str(bar_spec.get("unit") or "")
    if step <= 0 or unit not in {"minute", "hour"}:
        raise ValueError("MarketDataBundle v3 intraday bar duration is invalid")
    if unit == "minute":
        return pd.Timedelta(minutes=step)
    return pd.Timedelta(hours=step)


def _v3_table_path(manifest: Mapping[str, Any], table_id: str) -> str:
    """Resolve a v3 table path without allowing a bundle escape."""

    tables = manifest.get("tables")
    if not isinstance(tables, Mapping):
        raise ValueError("MarketDataBundle v3 tables are required")
    if table_id == "execution_rows":
        table = tables.get("execution_rows")
    elif table_id.startswith("session_windows."):
        sessions = tables.get("session_windows")
        table = (
            sessions.get(table_id.split(".", 1)[1])
            if isinstance(sessions, Mapping)
            else None
        )
    elif table_id.startswith("reference_rows."):
        refs = tables.get("reference_rows")
        table = (
            refs.get(table_id.split(".", 1)[1]) if isinstance(refs, Mapping) else None
        )
    else:
        table = tables.get(table_id)
    if not isinstance(table, Mapping) or not isinstance(table.get("path"), str):
        raise ValueError(f"MarketDataBundle v3 table is missing: {table_id}")
    return str(table["path"])


def _resolve_v3_bundle_table_path(
    manifest_path: Path,
    manifest: Mapping[str, Any],
    table_id: str,
) -> Path:
    raw = Path(_v3_table_path(manifest, table_id))
    if raw.is_absolute() or any(part == ".." for part in raw.parts):
        raise ValueError(f"MarketDataBundle v3 table path escapes bundle: {table_id}")
    bundle_root = manifest_path.parent.resolve()
    path = (bundle_root / raw).resolve()
    if path.parent != bundle_root and bundle_root not in path.parents:
        raise ValueError(f"MarketDataBundle v3 table path escapes bundle: {table_id}")
    if not path.is_file():
        raise ValueError(f"MarketDataBundle v3 table is missing: {table_id}")
    return path


@dataclass(frozen=True)
class MarketDataBundleV3:
    """Immutable handle for a sealed v3 bundle.

    The sealed Arrow/Parquet tables are the source of truth.  The narrow
    pandas views returned by ``load_frames`` are consumer views for the
    existing strategy engine; no validation, sorting, filling or correction
    is performed here.
    """

    manifest_path: Path
    _manifest_cache: dict = field(default_factory=dict, init=False, repr=False, compare=False)

    @classmethod
    def open(cls, manifest_path: Path | str) -> "MarketDataBundleV3":
        bundle = cls(Path(manifest_path).resolve())
        bundle.read_manifest()
        return bundle

    @property
    def bundle_id(self) -> str:
        return str(self.read_manifest()["bundle_id"])

    @property
    def content_hash(self) -> str:
        return str(self.read_manifest()["seal"]["content_hash"])

    def read_manifest(self) -> Dict[str, Any]:
        try:
            content = self.manifest_path.read_bytes()
        except OSError as exc:
            raise ValueError(
                f"Invalid MarketDataBundle v3 manifest: {self.manifest_path}"
            ) from exc
        cached = self._manifest_cache.get("entry")
        if cached is not None and cached[0] == content:
            schema = _V3_MANIFEST_SCHEMA_PATH.read_bytes()
            if cached[1] == schema:
                return copy.deepcopy(cached[2])
        try:
            payload = json.loads(content.decode("utf-8"))
        except json.JSONDecodeError as exc:
            raise ValueError(
                f"Invalid MarketDataBundle v3 manifest: {self.manifest_path}"
            ) from exc
        if payload.get("schema_version") != V3_SCHEMA_VERSION:
            raise ValueError(
                "MarketDataBundle v3 manifest has an unexpected schema_version"
            )
        schema = _V3_MANIFEST_SCHEMA_PATH.read_bytes()
        validate_market_data_bundle_v3_manifest(payload, _schema_bytes=schema)
        self._manifest_cache["entry"] = (content, schema, copy.deepcopy(payload))
        return payload

    def _table(
        self, table_id: str, *, columns: Sequence[str] | None = None
    ) -> pd.DataFrame:
        manifest = self.read_manifest()
        path = _resolve_v3_bundle_table_path(self.manifest_path, manifest, table_id)
        expected = (
            [
                field["name"]
                for field in manifest["tables"]["execution_rows"]["ordered_fields"]
            ]
            if table_id == "execution_rows"
            else None
        )
        if columns is not None and expected is not None:
            if pq.ParquetFile(path).schema_arrow.names != expected:
                raise ValueError(f"MarketDataBundle v3 table columns mismatch: {table_id}")
            if not set(columns).issubset(expected):
                raise ValueError(f"MarketDataBundle v3 table lacks requested columns: {table_id}")
            columns = [name for name in expected if name in columns]
        frame = pd.read_parquet(path, columns=columns) if columns is not None else pd.read_parquet(path)
        if expected is not None and columns is None and list(frame.columns) != expected:
            raise ValueError(f"MarketDataBundle v3 table columns mismatch: {table_id}")
        return frame

    def artifact_paths(self) -> list[Path]:
        manifest = self.read_manifest()
        tables = dict(manifest["tables"])
        table_ids = ["execution_rows"]
        table_ids.extend(
            f"reference_rows.{name}"
            for name in sorted(dict(tables.get("reference_rows") or {}))
        )
        table_ids.extend(
            f"session_windows.{name}"
            for name in sorted(dict(tables.get("session_windows") or {}))
        )
        if tables.get("eligibility_mapping") is not None:
            table_ids.append("eligibility_mapping")
        return [
            _resolve_v3_bundle_table_path(self.manifest_path, manifest, table_id)
            for table_id in table_ids
        ]

    def _execution_projection(
        self, *, fields: Sequence[str] | None = None,
    ) -> tuple[Dict[str, Any], pd.DataFrame, pd.DatetimeIndex]:
        manifest = self.read_manifest()
        execution = manifest["execution_stream"]
        row_key = (
            "session_label"
            if execution["bar_spec"]["unit"] == "day"
            else "event_timestamp"
        )
        columns = list(dict.fromkeys([row_key, "symbol", *fields])) if fields is not None else None
        table = self._table("execution_rows", columns=columns)
        if table.empty:
            raise ValueError("MarketDataBundle v3 execution_rows is empty")
        if row_key not in table.columns:
            raise ValueError(f"MarketDataBundle v3 execution table lacks {row_key}")
        index = pd.to_datetime(
            table[row_key], utc=row_key != "session_label", errors="raise"
        )
        if row_key == "session_label":
            index = pd.DatetimeIndex(index).tz_localize(None)
        else:
            index = pd.DatetimeIndex(index).tz_convert("UTC")
        symbols = table["symbol"].astype(str)
        time_symbol_keys = pd.MultiIndex.from_arrays(
            [index, symbols],
            names=[TIME_COLUMN, "symbol"],
        )
        if time_symbol_keys.has_duplicates:
            raise ValueError(
                "MarketDataBundle v3 execution rows contain a duplicate time/symbol key"
            )
        if not index.is_monotonic_increasing:
            raise ValueError(
                "MarketDataBundle v3 execution rows are not sealed in order"
            )
        return execution, table, index

    def load_frames(self, *, financial_window: tuple[str, str] | None = None) -> Dict[str, pd.DataFrame]:
        execution, table, index = self._execution_projection(fields=_BARS)
        if financial_window is not None:
            start, end = (pd.Timestamp(value) for value in financial_window)
            if index.tz is None:
                start, end = (value.tz_localize(None) for value in (start, end))
            else:
                start, end = (value.tz_localize("UTC") if value.tzinfo is None else value.tz_convert("UTC") for value in (start, end))
            if start >= end:
                raise ValueError("MarketDataBundle v3 financial window is invalid")
            selected = (index >= start) & (index < end)
            table, index = table.loc[selected], index[selected]
        declared_symbols = [str(item) for item in execution["symbols"]]
        if set(table["symbol"].astype(str)) != set(declared_symbols):
            raise ValueError(
                "MarketDataBundle v3 execution symbols do not match sealed identity"
            )
        frames: Dict[str, pd.DataFrame] = {}
        for bar_field in _BARS:
            frame = (
                table[["symbol", bar_field]].assign(_index=index)
                .pivot(index="_index", columns="symbol", values=bar_field)
                .rename_axis(index=TIME_COLUMN, columns=None)
                .reindex(columns=declared_symbols)
            )
            if frame.isna().any().any():
                raise ValueError(
                    "MarketDataBundle v3 execution rows are incomplete across symbols"
                )
            frames[bar_field] = frame
        return frames

    def load_reference_rows(self, feature_id: str) -> pd.DataFrame:
        """Load one sealed reference table without filling or realigning it."""

        normalized = str(feature_id or "").strip()
        if not normalized:
            raise ValueError("MarketDataBundle v3 reference feature_id is required")
        manifest = self.read_manifest()
        stream_ids = {
            str(item.get("feature_id") or "")
            for item in manifest.get("reference_streams") or []
            if isinstance(item, Mapping)
        }
        if normalized not in stream_ids:
            raise ValueError(
                f"MarketDataBundle v3 reference stream is not sealed: {normalized}"
            )
        return self._table(f"reference_rows.{normalized}").copy()

    def load_execution_timeline(self) -> pd.DataFrame:
        execution, table, index = self._execution_projection(
            fields=["event_timestamp", "available_timestamp", "session_label"]
        )
        semantics = execution["timestamp_semantics"]
        convention = str(semantics["timestamp_convention"])
        event = pd.to_datetime(table["event_timestamp"], utc=True, errors="raise")
        available = pd.to_datetime(
            table["available_timestamp"], utc=True, errors="raise"
        )
        if execution["bar_spec"]["unit"] == "day":
            session_windows = self._table(f"session_windows.{execution['calendar_id']}")
            opens = dict(
                zip(
                    session_windows["session_label"].astype(str),
                    pd.to_datetime(
                        session_windows["open_timestamp"], utc=True, errors="raise"
                    ),
                )
            )
            closes = dict(
                zip(
                    session_windows["session_label"].astype(str),
                    pd.to_datetime(
                        session_windows["close_timestamp"], utc=True, errors="raise"
                    ),
                )
            )
            opened = pd.DatetimeIndex(
                [opens[str(label)] for label in table["session_label"]]
            )
            close = pd.DatetimeIndex(
                [closes[str(label)] for label in table["session_label"]]
            )
            if convention == "bar_close":
                close = event
            else:
                opened = event
        else:
            duration = _execution_bar_duration(execution["bar_spec"])
            if convention == "bar_close":
                opened = event - duration
                close = event
            else:
                opened = event
                close = event + duration
        lifecycle = pd.DataFrame(
            {
                "bar_open_timestamp": opened.array,
                "bar_close_timestamp": close.array,
                "available_timestamp": available.array,
                "session_label": table["session_label"].astype(str).to_numpy(),
            },
            index=pd.DatetimeIndex(index, name=TIME_COLUMN),
        )
        del table, event, available, opened, close
        lifecycle_counts = lifecycle.groupby(level=0, sort=False).nunique(dropna=False)
        if (lifecycle_counts > 1).any().any():
            raise ValueError(
                "MarketDataBundle v3 symbols disagree on execution lifecycle"
            )
        del lifecycle_counts
        timeline = lifecycle.groupby(level=0, sort=False).first()
        del lifecycle
        timeline.insert(
            0,
            "external_execution_sequence",
            range(len(timeline)),
        )
        for column in (
            "bar_open_timestamp",
            "bar_close_timestamp",
            "available_timestamp",
        ):
            timeline[column] = pd.to_datetime(timeline[column], utc=True)
        return timeline

    def primary_frame(self, *, financial_window: tuple[str, str] | None = None) -> pd.DataFrame:
        return self.load_frames(financial_window=financial_window)["close"]

    def validate_against_engine_request(
        self, engine_request: Mapping[str, Any]
    ) -> None:
        requirements = dict(engine_request.get("data_requirements") or {})
        if requirements.get("bundle_schema_version") != V3_SCHEMA_VERSION:
            raise ValueError("EngineRequest does not require MarketDataBundle v3")
        manifest = self.read_manifest()
        execution = manifest["execution_stream"]
        symbols = [str(item) for item in requirements.get("symbols") or []]
        if execution["symbols"] != symbols:
            raise ValueError("MarketDataBundle v3 symbols do not match EngineRequest")
        bar_time = dict(requirements.get("bar_time") or {})
        session_model = dict(bar_time.get("session_model") or {})
        price_model = dict(bar_time.get("price_model") or {})
        binding = dict(
            dict(engine_request.get("strategy") or {}).get("stream_binding") or {}
        )
        execution_stream_id = str(binding.get("execution_stream_id") or "")
        request_streams = [
            dict(item)
            for item in bar_time.get("streams") or []
            if isinstance(item, Mapping)
            and str(item.get("stream_id") or "") == execution_stream_id
        ]
        if len(request_streams) != 1:
            raise ValueError("EngineRequest execution stream binding is invalid")
        request_stream = request_streams[0]
        source = dict(request_stream.get("source") or {})
        request_bar = dict(request_stream.get("bar_spec") or {})
        request_semantics = dict(request_stream.get("timestamp_semantics") or {})
        sealed_bar = dict(execution.get("bar_spec") or {})
        sealed_semantics = dict(execution.get("timestamp_semantics") or {})
        if (
            execution["stream_id"] != execution_stream_id
            or execution["provider_id"] != str(source.get("provider_id") or "")
            or execution["calendar_id"] != str(session_model.get("calendar_id") or "")
            or execution["timezone"] != str(session_model.get("timezone") or "")
            or execution["session_scope"]
            != str(session_model.get("session_scope") or "")
            or execution["price_basis"] != str(price_model.get("price_basis") or "")
            or any(
                sealed_bar.get(field) != request_bar.get(field)
                for field in ("aggregation", "step", "unit", "price_type")
            )
            or any(
                sealed_semantics.get(field) != request_semantics.get(field)
                for field in (
                    "timestamp_convention",
                    "interval_boundary",
                    "availability_policy",
                )
            )
        ):
            raise ValueError(
                "MarketDataBundle v3 execution identity does not match EngineRequest"
            )
        _validate_v3_reference_requirements(
            manifest=manifest,
            requirements=requirements,
        )


def _canonical_external_feature_identity(
    feature: Mapping[str, Any],
) -> Dict[str, Any]:
    """Return the closed, result-changing external-feature identity.

    ``display_value`` is deliberately excluded because it is presentation
    text.  Every field which can change selection, availability, alignment or
    replay is required by the external-feature schema and copied explicitly;
    this function never supplies defaults or accepts unknown fields.
    """

    _validate_external_feature_max_age(feature)
    feature_schema_path = (
        Path(__file__).resolve().parents[1]
        / "backtester"
        / "contracts"
        / "runtime"
        / "external-feature-time-v1.schema.json"
    )
    validator = Draft202012Validator(
        json.loads(feature_schema_path.read_text(encoding="utf-8"))
    )
    errors = sorted(validator.iter_errors(dict(feature)), key=str)
    if errors:
        raise ValueError(
            f"EngineRequest external feature identity is invalid: {errors[0].message}"
        )

    source = dict(feature["source"])
    if source["kind"] == "provider_bars":
        window = dict(source["window"])
        source_identity: Dict[str, Any] = {
            "kind": source["kind"],
            "provider_id": source["provider_id"],
            "symbol": source["symbol"],
            "window": {
                "start": window["start"],
                "end_exclusive": window["end_exclusive"],
            },
        }
    else:
        source_identity = {
            "kind": source["kind"],
            "path": source["path"],
            "event_time_column": source["event_time_column"],
            "available_time_column": source["available_time_column"],
        }
    bar_spec = dict(feature["bar_spec"])
    availability = dict(feature["availability"])
    alignment = dict(feature["alignment"])
    order_cutoff = dict(alignment["order_cutoff"])
    validator_replay = dict(feature["validator_replay"])
    alignment_identity = {
        "destination_execution_stream_id": alignment[
            "destination_execution_stream_id"
        ],
        "destination_calendar_id": alignment["destination_calendar_id"],
        "destination_timezone": alignment["destination_timezone"],
        "session_relation": alignment["session_relation"],
        "carry_policy": alignment["carry_policy"],
        "order_cutoff": {
            "model": order_cutoff["model"],
            "timestamp_field": order_cutoff["timestamp_field"],
            "destination_open_field": order_cutoff["destination_open_field"],
            "comparison": order_cutoff["comparison"],
        },
        "close_action": alignment["close_action"],
        "missing_destination_close": alignment["missing_destination_close"],
    }
    if "policy_version" in alignment:
        alignment_identity["policy_version"] = alignment["policy_version"]
    return {
        "schema_version": feature["schema_version"],
        "contract_id": feature["contract_id"],
        "feature_id": feature["feature_id"],
        "source": source_identity,
        "field": feature["field"],
        "bar_spec": {
            "aggregation": bar_spec["aggregation"],
            "step": bar_spec["step"],
            "unit": bar_spec["unit"],
            "price_type": bar_spec["price_type"],
            "partial_final_bar_policy": bar_spec["partial_final_bar_policy"],
        },
        "calendar_id": feature["calendar_id"],
        "timezone": feature["timezone"],
        "availability": {
            "model": availability["model"],
            "lag": availability["lag"],
            "lag_semantics": availability["lag_semantics"],
            "identity_component": availability["identity_component"],
            "event_time_field": availability["event_time_field"],
            "available_time_field": availability["available_time_field"],
            "max_age": availability["max_age"],
        },
        "alignment": alignment_identity,
        "validator_replay": {
            "source": validator_replay["source"],
            "policy": validator_replay["policy"],
            "evidence_fields": list(validator_replay["evidence_fields"]),
        },
    }


def _validate_v3_reference_requirements(
    *,
    manifest: Mapping[str, Any],
    requirements: Mapping[str, Any],
) -> None:
    reference_streams = [
        dict(item)
        for item in manifest.get("reference_streams") or []
        if isinstance(item, Mapping)
    ]
    reference_tables = dict(
        dict(manifest.get("tables") or {}).get("reference_rows") or {}
    )
    session_tables = dict(
        dict(manifest.get("tables") or {}).get("session_windows") or {}
    )
    eligibility_mapping = dict(manifest.get("tables") or {}).get("eligibility_mapping")

    def require_bound_reference(
        stream: Mapping[str, Any],
        *,
        label: str,
    ) -> None:
        feature_id = str(stream.get("feature_id") or "")
        table_id = str(stream.get("table") or "")
        calendar_id = str(stream.get("calendar_id") or "")
        if (
            not feature_id
            or table_id not in reference_tables
            or calendar_id not in session_tables
            or eligibility_mapping is None
        ):
            raise ValueError(
                f"MarketDataBundle v3 {label} reference is not fully sealed"
            )

    external_features = requirements.get("external_features") or []
    if not isinstance(external_features, list):
        raise ValueError("EngineRequest external_features must be a list")
    if len(external_features) != len(reference_streams):
        raise ValueError(
            "MarketDataBundle v3 external feature identity cardinality does not "
            "match EngineRequest"
        )
    requested_ids = [
        str(feature.get("feature_id") or "")
        for feature in external_features
        if isinstance(feature, Mapping)
    ]
    sealed_ids = [str(stream.get("feature_id") or "") for stream in reference_streams]
    if len(requested_ids) != len(external_features) or len(set(requested_ids)) != len(
        requested_ids
    ):
        raise ValueError(
            "EngineRequest external feature identity feature_id values must be unique"
        )
    if len(set(sealed_ids)) != len(sealed_ids):
        raise ValueError(
            "MarketDataBundle v3 sealed external feature identity values must be unique"
        )
    for index, (feature, stream) in enumerate(
        zip(external_features, reference_streams, strict=True)
    ):
        if not isinstance(feature, Mapping):
            raise ValueError("EngineRequest external feature must be an object")
        request_identity = _canonical_external_feature_identity(feature)
        feature_id = str(request_identity["feature_id"])
        sealed_feature_id = str(stream.get("feature_id") or "")
        if feature_id != sealed_feature_id:
            raise ValueError(
                "MarketDataBundle v3 external feature identity order does not "
                f"match EngineRequest at index {index}: requested={feature_id}, "
                f"sealed={sealed_feature_id}"
            )
        if dict(stream.get("feature_identity") or {}) != request_identity:
            raise ValueError(
                "MarketDataBundle v3 external feature identity does not match "
                f"EngineRequest: {feature_id}"
            )
        require_bound_reference(stream, label=f"external feature {feature_id}")

    benchmark = requirements.get("benchmark")
    if benchmark is None:
        return
    if not isinstance(benchmark, Mapping):
        raise ValueError("EngineRequest benchmark must be an object or null")
    benchmark_symbol = str(benchmark.get("symbol") or "").strip()
    benchmark_provider = str(
        benchmark.get("provider_id") or benchmark.get("provider") or ""
    ).strip()
    # Every configured benchmark is a reporting reference, even when provider
    # and symbol match the execution stream.  Require its independent sealed
    # identity instead of silently accepting execution rows as benchmark data.
    matches = []
    for stream in reference_streams:
        source = dict(stream.get("source") or {})
        if str(source.get("symbol") or "") != benchmark_symbol:
            continue
        sealed_provider = str(source.get("provider_id") or "")
        if benchmark_provider and sealed_provider != benchmark_provider:
            continue
        matches.append(stream)
    if len(matches) != 1:
        raise ValueError(
            "MarketDataBundle v3 lacks one unambiguous EngineRequest benchmark "
            f"reference: {benchmark_symbol or '<missing symbol>'}"
        )
    require_bound_reference(matches[0], label=f"benchmark {benchmark_symbol}")


def validate_market_data_bundle_v3_manifest(manifest: Mapping[str, Any], *, _schema_bytes: bytes | None = None) -> None:
    _validate_v3_reference_max_ages(manifest)
    schema_text = (_schema_bytes.decode("utf-8") if _schema_bytes is not None
                   else _V3_MANIFEST_SCHEMA_PATH.read_text(encoding="utf-8"))
    Draft202012Validator(json.loads(schema_text)).validate(
        dict(manifest)
    )


@dataclass(frozen=True)
class ExecutionStreamSpec:
    """Typed physical contract for the single external execution stream."""

    stream_id: str
    provider_id: str
    session_scope: str
    row_key_kind: str
    bar_spec: Mapping[str, Any]
    timestamp_semantics: Mapping[str, Any]

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "ExecutionStreamSpec":
        payload = dict(value or {})
        expected = {
            "stream_id",
            "role",
            "source",
            "session_scope",
            "row_key_kind",
            "bar_spec",
            "timestamp_semantics",
            "timeline_table",
            "ohlcv_tables",
        }
        if set(payload) != expected:
            missing = sorted(expected - set(payload))
            extra = sorted(set(payload) - expected)
            raise ValueError(
                "execution_stream fields must match the v2 contract exactly; "
                f"missing={missing}, extra={extra}"
            )
        if payload.get("role") != "execution":
            raise ValueError("execution_stream.role must be execution")
        source = payload.get("source")
        if not isinstance(source, Mapping) or set(source) != {"kind", "provider_id"}:
            raise ValueError(
                "execution_stream.source must declare kind and provider_id"
            )
        if source.get("kind") != "external":
            raise ValueError("execution_stream.source.kind must be external")
        if payload.get("timeline_table") != TIMELINE_TABLE:
            raise ValueError(
                f"execution_stream.timeline_table must be {TIMELINE_TABLE}"
            )
        if payload.get("ohlcv_tables") != {name: name for name in _BARS}:
            raise ValueError(
                "execution_stream.ohlcv_tables must bind the five canonical tables"
            )
        bar_spec = payload.get("bar_spec")
        semantics = payload.get("timestamp_semantics")
        if not isinstance(bar_spec, Mapping) or not isinstance(semantics, Mapping):
            raise ValueError(
                "execution_stream requires typed bar_spec and timestamp_semantics"
            )
        spec = cls(
            stream_id=str(payload.get("stream_id") or ""),
            provider_id=str(source.get("provider_id") or ""),
            session_scope=str(payload.get("session_scope") or ""),
            row_key_kind=str(payload.get("row_key_kind") or ""),
            bar_spec=dict(bar_spec),
            timestamp_semantics=dict(semantics),
        )
        spec.validate()
        return spec

    def validate(self) -> None:
        if not _TABLE_NAME.fullmatch(self.stream_id):
            raise ValueError("execution_stream.stream_id is invalid")
        if not self.provider_id:
            raise ValueError("execution_stream.source.provider_id is required")
        if self.session_scope not in {"regular", "24x7"}:
            raise ValueError("execution_stream.session_scope must be regular or 24x7")
        if self.row_key_kind not in {"session_label", "event_timestamp"}:
            raise ValueError(
                "execution_stream.row_key_kind must be session_label or event_timestamp"
            )
        required_bar_spec = {"aggregation", "step", "unit", "price_type", "alignment"}
        if set(self.bar_spec) != required_bar_spec:
            raise ValueError(
                "execution_stream.bar_spec fields are incomplete or unknown"
            )
        if self.bar_spec.get("aggregation") != "time":
            raise ValueError("execution_stream.bar_spec.aggregation must be time")
        step = self.bar_spec.get("step")
        if not isinstance(step, int) or isinstance(step, bool) or step < 1:
            raise ValueError(
                "execution_stream.bar_spec.step must be a positive integer"
            )
        required_semantics = {
            "timestamp_convention",
            "interval_boundary",
            "external_execution_sequence_column",
            "bar_open_time_column",
            "bar_close_time_column",
            "available_time_column",
            "session_label_column",
            "availability_policy",
        }
        if set(self.timestamp_semantics) != required_semantics:
            raise ValueError(
                "execution_stream.timestamp_semantics fields are incomplete or unknown"
            )
        expected_columns = {
            "external_execution_sequence_column": "external_execution_sequence",
            "bar_open_time_column": "bar_open_timestamp",
            "bar_close_time_column": "bar_close_timestamp",
            "available_time_column": "available_timestamp",
            "session_label_column": "session_label",
        }
        for semantic_field, expected in expected_columns.items():
            if self.timestamp_semantics.get(semantic_field) != expected:
                raise ValueError(
                    f"execution_stream.timestamp_semantics.{semantic_field} must be {expected}"
                )

    def to_manifest(self) -> Dict[str, Any]:
        self.validate()
        return {
            "stream_id": self.stream_id,
            "role": "execution",
            "source": {"kind": "external", "provider_id": self.provider_id},
            "session_scope": self.session_scope,
            "row_key_kind": self.row_key_kind,
            "bar_spec": dict(self.bar_spec),
            "timestamp_semantics": dict(self.timestamp_semantics),
            "timeline_table": TIMELINE_TABLE,
            "ohlcv_tables": {name: name for name in _BARS},
        }


@dataclass(frozen=True)
class SessionWindow:
    """One provider-supplied concrete market session window."""

    session_label: str
    open_timestamp: str
    close_timestamp: str

    @classmethod
    def from_mapping(cls, value: Mapping[str, Any]) -> "SessionWindow":
        payload = dict(value or {})
        expected = {"session_label", "open_timestamp", "close_timestamp"}
        if set(payload) != expected:
            raise ValueError(
                "session_windows entries must match the v2 contract exactly"
            )
        return cls(
            session_label=str(payload["session_label"]),
            open_timestamp=_utc_timestamp_text(payload["open_timestamp"]),
            close_timestamp=_utc_timestamp_text(payload["close_timestamp"]),
        )

    def to_manifest(self) -> Dict[str, str]:
        return {
            "session_label": self.session_label,
            "open_timestamp": self.open_timestamp,
            "close_timestamp": self.close_timestamp,
        }


class _IngressArtifactValidationMixin:
    """Immutable, capability-bound raw artifact shared by v3 ingress roles."""

    artifact_root: Any
    artifact_relative_path: Any
    content_hash: Any
    capability: Any
    metadata_accounting: Any
    source_identity: Any
    session_windows: Any

    def _validate_artifact(self, *, role: str, provider: str) -> None:
        root = Path(cast(Path | str, self.artifact_root)).resolve()
        relative = Path(cast(Path | str, self.artifact_relative_path))
        if relative.is_absolute() or any(part == ".." for part in relative.parts):
            raise MarketDataContractError(
                f"{role}_ingress_artifact_outside_owned_root",
                "artifact_relative_path must remain within allocator root",
                provider=provider,
            )
        path = (root / relative).resolve()
        try:
            path.relative_to(root)
        except ValueError as exc:
            raise MarketDataContractError(
                f"{role}_ingress_artifact_outside_owned_root",
                "artifact path escapes allocator root",
                provider=provider,
            ) from exc
        if not root.is_dir() or not path.is_file():
            raise MarketDataContractError(
                f"{role}_ingress_artifact_missing",
                "declared ingress artifact does not exist",
                provider=provider,
            )
        actual_hash = hashlib.sha256(path.read_bytes()).hexdigest()
        content_hash = cast(str, self.content_hash)
        if actual_hash != content_hash:
            raise MarketDataContractError(
                f"{role}_ingress_artifact_hash_mismatch",
                "declared ingress artifact hash does not match bytes",
                provider=provider,
                details={"expected": content_hash, "actual": actual_hash},
            )
        capability = dict(cast(Mapping[str, Any], self.capability))
        if capability.get("allocator_root") != str(root):
            raise MarketDataContractError(
                f"{role}_ingress_capability_root_mismatch",
                "artifact capability allocator_root does not match artifact root",
                provider=provider,
            )
        if capability.get("artifact_relative_path") != relative.as_posix():
            raise MarketDataContractError(
                f"{role}_ingress_capability_path_mismatch",
                "artifact capability path does not match artifact path",
                provider=provider,
            )
        if capability.get("expected_hash") != content_hash:
            raise MarketDataContractError(
                f"{role}_ingress_capability_hash_mismatch",
                "artifact capability hash does not match artifact hash",
                provider=provider,
            )
        if capability.get("cleanup_authority") != "exact_allocator_issued_root_only":
            raise MarketDataContractError(
                f"{role}_ingress_capability_invalid",
                "artifact capability cleanup authority is not approved",
                provider=provider,
            )
        object.__setattr__(self, "artifact_root", root)
        object.__setattr__(self, "artifact_relative_path", relative)
        object.__setattr__(self, "capability", _freeze_json(capability))
        object.__setattr__(
            self,
            "metadata_accounting",
            _freeze_json(dict(cast(Mapping[str, Any], self.metadata_accounting))),
        )
        object.__setattr__(
            self,
            "source_identity",
            _freeze_json(dict(cast(Mapping[str, Any], self.source_identity))),
        )
        object.__setattr__(
            self,
            "session_windows",
            tuple(cast(Sequence[SessionWindow], self.session_windows)),
        )

    def __setattr__(self, name: str, value: Any) -> None:
        if getattr(self, "_artifact_initialized", False):
            raise TypeError("ingress artifact is immutable after validation")
        object.__setattr__(self, name, value)


def _freeze_json(value: Any) -> Any:
    if isinstance(value, Mapping):
        return MappingProxyType(
            {str(key): _freeze_json(item) for key, item in value.items()}
        )
    if isinstance(value, list):
        return tuple(_freeze_json(item) for item in value)
    if isinstance(value, tuple):
        return tuple(_freeze_json(item) for item in value)
    return value


@dataclass(kw_only=True)
class ExecutionIngressArtifact(_IngressArtifactValidationMixin):
    artifact_root: Path | str
    artifact_relative_path: Path | str
    content_hash: str
    capability: Mapping[str, Any]
    metadata_accounting: Mapping[str, Any]
    provider_id: str
    connector_id: str
    source_identity: Mapping[str, Any]
    session_windows: Sequence[SessionWindow]
    calendar_rules_version: str
    request_coverage: Mapping[str, Any] | None = None

    def __post_init__(self) -> None:
        _validate_xm2c_stream_coverage(self.request_coverage)
        provider = str(self.source_identity.get("provider_id") or self.provider_id)
        self._validate_artifact(role="execution", provider=provider)
        object.__setattr__(self, "artifact_root", Path(self.artifact_root).resolve())
        object.__setattr__(
            self, "artifact_relative_path", Path(self.artifact_relative_path)
        )
        object.__setattr__(self, "capability", _freeze_json(dict(self.capability)))
        object.__setattr__(
            self, "metadata_accounting", _freeze_json(dict(self.metadata_accounting))
        )
        object.__setattr__(
            self, "source_identity", _freeze_json(dict(self.source_identity))
        )
        object.__setattr__(self, "session_windows", tuple(self.session_windows))
        object.__setattr__(self, "_artifact_initialized", True)

    @property
    def ingress_path(self) -> Path:
        return Path(self.artifact_root) / Path(self.artifact_relative_path)


@dataclass(kw_only=True)
class ReferenceIngressArtifact(_IngressArtifactValidationMixin):
    """One raw reference ingress handed to the shared Rust v3 seal.

    This object carries identity and official-session evidence only.  It does
    not contain an execution-aligned projection or an eligibility mapping;
    those are derived inside the Rust atomic-seal transaction.
    """

    feature_spec: Mapping[str, Any]
    connector_id: str = ""
    session_windows: Sequence[SessionWindow] = ()
    calendar_rules_version: str = ""
    ingress_path: Path | str | None = None
    artifact_root: Path | str | None = None
    artifact_relative_path: Path | str | None = None
    content_hash: str | None = None
    capability: Mapping[str, Any] | None = None
    metadata_accounting: Mapping[str, Any] | None = None
    source_identity: Mapping[str, Any] = MappingProxyType({})
    request_coverage: Mapping[str, Any] | None = None

    _role = "reference"

    def __post_init__(self) -> None:
        _validate_xm2c_stream_coverage(self.request_coverage)
        _validate_external_feature_max_age(self.feature_spec)
        legacy_path_only = (
            self.ingress_path is not None
            and self.artifact_root is None
            and self.capability is None
        )
        path = (
            Path(self.ingress_path).resolve() if self.ingress_path is not None else None
        )
        root = (
            Path(self.artifact_root).resolve()
            if self.artifact_root is not None
            else None
        )
        relative = (
            Path(self.artifact_relative_path)
            if self.artifact_relative_path is not None
            else None
        )
        if path is not None:
            root = root or path.parent
            relative = relative or Path(path.name)
        if root is None or relative is None:
            raise ValueError(
                "reference ingress requires artifact_root and artifact_relative_path"
            )
        actual_path = (root / relative).resolve()
        actual_hash = (
            hashlib.sha256(actual_path.read_bytes()).hexdigest()
            if actual_path.is_file()
            else ""
        )
        capability = self.capability or {
            "schema_version": "loader_artifact_capability.v1",
            "allocator_root": str(root),
            "artifact_relative_path": relative.as_posix(),
            "expected_hash": self.content_hash or actual_hash,
            "ownership_token": "loader-cap-"
            + hashlib.sha256(
                f"{root}|{relative.as_posix()}|{self.content_hash or actual_hash}".encode(
                    "utf-8"
                )
            ).hexdigest(),
            "stream_role": "reference",
            "canonical_source_id": str(
                self.feature_spec.get("feature_id") or "reference"
            ),
            "cleanup_authority": "exact_allocator_issued_root_only",
        }
        accounting = self.metadata_accounting or {}
        source = self.feature_spec.get("source") or {}
        source_identity = self.source_identity or {
            "schema_version": "connector_source_identity.v1",
            "stream_role": "reference",
            "source_kind": str(source.get("kind") or "local_file"),
            "canonical_source_id": str(
                self.feature_spec.get("feature_id") or "reference"
            ),
            "provider_id": str(source.get("provider_id") or "market_data"),
            "connector_id": str(self.connector_id or "reference_ingress"),
        }
        object.__setattr__(self, "artifact_root", root)
        object.__setattr__(self, "artifact_relative_path", relative)
        object.__setattr__(self, "content_hash", self.content_hash or actual_hash)
        object.__setattr__(self, "capability", capability)
        object.__setattr__(self, "metadata_accounting", accounting)
        object.__setattr__(self, "source_identity", source_identity)
        if not legacy_path_only or actual_path.is_file():
            self._validate_artifact(
                role="reference",
                provider=str(source_identity.get("provider_id") or "market_data"),
            )
        object.__setattr__(self, "artifact_root", Path(root).resolve())
        object.__setattr__(self, "artifact_relative_path", Path(relative))
        object.__setattr__(self, "capability", _freeze_json(dict(capability)))
        object.__setattr__(self, "metadata_accounting", _freeze_json(dict(accounting)))
        object.__setattr__(self, "source_identity", _freeze_json(dict(source_identity)))
        object.__setattr__(self, "session_windows", tuple(self.session_windows))
        object.__setattr__(self, "feature_spec", copy.deepcopy(dict(self.feature_spec)))
        object.__setattr__(self, "ingress_path", Path(root) / Path(relative))
        object.__setattr__(self, "_artifact_initialized", True)


def validate_market_data_bundle_v3_replay(
    manifest: Mapping[str, Any],
    bundle_root: Path | str,
    *,
    batch_rows: int = 8_192,
    timeout: int = 30,
) -> Dict[str, Any]:
    """Replay one sealed v3 bundle in bounded Arrow/Parquet batches in Rust.

    This is an explicit v3 route.  It never translates to or falls back to the
    v2 MarketDataBundle validator.
    """

    if not isinstance(manifest, Mapping):
        raise TypeError("MarketDataBundle manifest must be a mapping")
    payload = dict(manifest)
    if payload.get("schema_version") != V3_SCHEMA_VERSION:
        raise ValueError(
            "MarketDataBundle v3 replay requires schema_version market_data_bundle.v3"
        )
    _validate_v3_reference_max_ages(payload)
    if isinstance(batch_rows, bool) or not isinstance(batch_rows, int):
        raise TypeError("MarketDataBundle v3 batch_rows must be an integer")
    if not 1 <= batch_rows <= 8_192:
        raise ValueError("MarketDataBundle v3 batch_rows must be within 1..=8192")
    root = Path(bundle_root).resolve(strict=True)
    if not root.is_dir():
        raise ValueError("MarketDataBundle v3 bundle_root must be a directory")

    from runtime_transport.rust_core_bridge import (
        run_market_data_bundle_v3_replay_via_cli,
    )

    return run_market_data_bundle_v3_replay_via_cli(
        {
            "manifest": payload,
            "bundle_root": str(root),
            "batch_rows": batch_rows,
        },
        timeout=timeout,
    )


def validate_market_data_bundle(
    manifest: Mapping[str, Any],
    *,
    bundle_root: Path | str | None = None,
    batch_rows: int = 8_192,
    timeout: int = 30,
) -> Dict[str, Any]:
    """Replay the sole supported MarketDataBundle contract."""

    if not isinstance(manifest, Mapping):
        raise TypeError("MarketDataBundle manifest must be a mapping")
    version = manifest.get("schema_version")
    if not isinstance(version, str) or not version:
        raise ValueError("MarketDataBundle schema_version is required")
    if version != V3_SCHEMA_VERSION:
        raise ValueError(f"unsupported MarketDataBundle schema_version: {version}")
    if bundle_root is None:
        raise ValueError("MarketDataBundle v3 requires bundle_root")
    return validate_market_data_bundle_v3_replay(
        manifest, bundle_root, batch_rows=batch_rows, timeout=timeout
    )


def seal_market_data_bundle_v3(
    draft_manifest: Mapping[str, Any],
    ingress_root: Path | str,
    output_root: Path | str,
    *,
    batch_rows: int = 8_192,
    timeout: int = 30,
) -> Dict[str, Any]:
    """Transport a draft to the sole Rust atomic-seal implementation."""

    if not isinstance(draft_manifest, Mapping):
        raise TypeError("MarketDataBundle draft_manifest must be a mapping")
    payload = dict(draft_manifest)
    if payload.get("schema_version") != V3_SCHEMA_VERSION:
        raise ValueError(
            "MarketDataBundle v3 seal requires schema_version market_data_bundle.v3"
        )
    _validate_v3_reference_max_ages(payload)
    if isinstance(batch_rows, bool) or not isinstance(batch_rows, int):
        raise TypeError("MarketDataBundle v3 batch_rows must be an integer")
    if not 1 <= batch_rows <= 8_192:
        raise ValueError("MarketDataBundle v3 batch_rows must be within 1..=8192")
    source = Path(ingress_root).resolve(strict=True)
    destination = Path(output_root).resolve(strict=True)
    if not source.is_dir() or not destination.is_dir():
        raise ValueError(
            "MarketDataBundle v3 ingress_root/output_root must be directories"
        )
    from runtime_transport.rust_core_bridge import (
        run_market_data_bundle_v3_seal_via_cli,
    )

    return run_market_data_bundle_v3_seal_via_cli(
        {
            "draft_manifest": payload,
            "ingress_root": str(source),
            "output_root": str(destination),
            "batch_rows": batch_rows,
        },
        timeout=timeout,
    )


def _validated_reference_ingresses(
    *,
    declared: Any,
    supplied: Sequence[ReferenceIngressArtifact],
    execution_stream_id: str,
    destination_calendar_id: str,
    destination_timezone: str,
) -> list[tuple[Dict[str, Any], ReferenceIngressArtifact, Path]]:
    """Bind declared external features to raw artifacts exactly once."""

    if not isinstance(declared, Sequence) or isinstance(declared, (str, bytes)):
        raise TypeError("v3 external_features must be an array")
    declared_by_id: Dict[str, Dict[str, Any]] = {}
    declared_order: list[str] = []
    for raw_feature in declared:
        if not isinstance(raw_feature, Mapping):
            raise TypeError("v3 external feature entries must be objects")
        feature = dict(raw_feature)
        feature_identity = _canonical_external_feature_identity(feature)
        feature_id = str(feature_identity["feature_id"])
        if feature_id in declared_by_id:
            raise MarketDataContractError(
                "reference_ingress_duplicate_feature",
                f"duplicate v3 external feature_id: {feature_id}",
                provider="external_feature",
            )
        alignment = dict(feature.get("alignment") or {})
        if (
            alignment.get("destination_execution_stream_id") != execution_stream_id
            or alignment.get("destination_calendar_id") != destination_calendar_id
            or alignment.get("destination_timezone") != destination_timezone
        ):
            raise ValueError(
                f"v3 external feature destination identity mismatch: {feature_id}"
            )
        declared_by_id[feature_id] = feature
        declared_order.append(feature_id)

    supplied_by_id: Dict[str, tuple[ReferenceIngressArtifact, Path]] = {}
    seen_paths: set[Path] = set()
    from runtime_contracts.provider_authority import (
        file_connector_authority,
        provider_connector_authority,
    )

    for artifact in supplied:
        if not isinstance(artifact, ReferenceIngressArtifact):
            raise TypeError(
                "reference_ingresses entries must be ReferenceIngressArtifact"
            )
        feature = dict(artifact.feature_spec or {})
        feature_id = str(feature.get("feature_id") or "")
        declared_feature = declared_by_id.get(feature_id)
        if declared_feature is None or feature != declared_feature:
            raise MarketDataContractError(
                "reference_ingress_identity_mismatch",
                "v3 reference ingress identity does not exactly match declaration: "
                f"{feature_id or '<missing>'}",
                provider="external_feature",
            )
        if feature_id in supplied_by_id:
            raise MarketDataContractError(
                "reference_ingress_duplicate_feature",
                f"duplicate v3 reference ingress: {feature_id}",
                provider="external_feature",
            )
        if artifact.artifact_root is None or artifact.artifact_relative_path is None:
            raise ValueError(
                f"v3 reference ingress artifact path is incomplete: {feature_id}"
            )
        ingress_path = (
            Path(artifact.artifact_root) / Path(artifact.artifact_relative_path)
        ).resolve(strict=True)
        if not ingress_path.is_file() or ingress_path in seen_paths:
            raise ValueError(
                f"v3 reference ingress path must be one unique file: {feature_id}"
            )
        seen_paths.add(ingress_path)
        source = dict(feature["source"])
        if source["kind"] == "provider_bars":
            authority = provider_connector_authority(str(source["provider_id"]))
        else:
            authority = file_connector_authority(Path(str(source["path"])).suffix)
        expected_connector_id = str(authority.get("connector_id") or "")
        if artifact.connector_id != expected_connector_id:
            raise ValueError(
                f"v3 reference ingress connector mismatch for {feature_id}: "
                f"expected {expected_connector_id}, got {artifact.connector_id}"
            )
        if not artifact.calendar_rules_version.strip():
            raise ValueError(
                f"v3 reference ingress calendar rules_version is required: {feature_id}"
            )
        if not artifact.session_windows or any(
            not isinstance(window, SessionWindow) for window in artifact.session_windows
        ):
            raise ValueError(
                f"v3 reference ingress official session windows are required: {feature_id}"
            )
        supplied_by_id[feature_id] = (artifact, ingress_path)

    if set(supplied_by_id) != set(declared_by_id):
        missing = sorted(set(declared_by_id) - set(supplied_by_id))
        extra = sorted(set(supplied_by_id) - set(declared_by_id))
        raise MarketDataContractError(
            "reference_ingress_cardinality_mismatch",
            "v3 declared external features and reference ingresses must match "
            f"exactly; missing={missing}, extra={extra}",
            provider="external_feature",
        )
    supplied_order = [
        str(dict(artifact.feature_spec or {}).get("feature_id") or "")
        for artifact in supplied
    ]
    if supplied_order != declared_order:
        raise MarketDataContractError(
            "reference_ingress_order_mismatch",
            "v3 reference ingress order must match external feature declaration order",
            provider="external_feature",
        )
    return [
        (declared_by_id[feature_id], *supplied_by_id[feature_id])
        for feature_id in declared_by_id
    ]


def _v3_table_fields(role: str) -> list[Dict[str, Any]]:
    fields: Dict[str, list[tuple[str, str, bool, str]]] = {
        "execution_rows": [
            ("source_row_id", "utf8", False, "row_identity"),
            ("execution_stream_id", "utf8", False, "stream_identity"),
            ("symbol", "utf8", False, "instrument_identity"),
            ("session_label", "utf8", False, "official_session_label"),
            ("event_timestamp", "timestamp_ns_utc", False, "event_time"),
            ("available_timestamp", "timestamp_ns_utc", False, "available_time"),
            ("open", "float64", False, "open_price"),
            ("high", "float64", False, "high_price"),
            ("low", "float64", False, "low_price"),
            ("close", "float64", False, "close_price"),
            ("volume", "float64", False, "volume"),
        ],
        "reference_rows": [
            ("feature_id", "utf8", False, "feature_identity"),
            ("symbol", "utf8", False, "instrument_identity"),
            ("value", "float64", False, "feature_value"),
            ("event_timestamp", "timestamp_ns_utc", False, "event_time"),
            ("available_timestamp", "timestamp_ns_utc", False, "available_time"),
            ("source_session_label", "utf8", False, "official_session_label"),
            ("source_row_id", "utf8", False, "row_identity"),
        ],
        "session_windows": [
            ("calendar_id", "utf8", False, "calendar_identity"),
            ("session_label", "utf8", False, "official_session_label"),
            ("open_timestamp", "timestamp_ns_utc", False, "session_open"),
            ("close_timestamp", "timestamp_ns_utc", False, "session_close"),
            ("session_kind", "utf8", False, "session_kind"),
        ],
        "eligibility_mapping": [
            ("feature_id", "utf8", False, "feature_identity"),
            ("source_row_id", "utf8", False, "row_identity"),
            ("source_session_label", "utf8", False, "source_session_label"),
            ("destination_session_label", "utf8", True, "destination_session_label"),
            ("order_cutoff_timestamp", "timestamp_ns_utc", True, "order_cutoff"),
            (
                "destination_open_timestamp",
                "timestamp_ns_utc",
                True,
                "destination_open",
            ),
            (
                "selected_event_timestamp",
                "timestamp_ns_utc",
                False,
                "selected_event_time",
            ),
            (
                "selected_available_timestamp",
                "timestamp_ns_utc",
                False,
                "selected_available_time",
            ),
            ("eligible", "bool", False, "eligibility"),
            ("reason", "utf8", False, "eligibility_reason"),
        ],
        "stock_basis_action_evidence_v1": [('source_row_id', 'utf8', False, 'stock_source_field'), ('symbol', 'utf8', False, 'stock_source_field'), ('session_label', 'utf8', False, 'stock_source_field'), ('evidence_scope', 'utf8', False, 'stock_source_field'), ('source_basis', 'utf8', False, 'stock_source_field'), ('quote_open', 'float64', False, 'stock_source_field'), ('quote_high', 'float64', False, 'stock_source_field'), ('quote_low', 'float64', False, 'stock_source_field'), ('quote_close', 'float64', False, 'stock_source_field'), ('quote_volume', 'float64', False, 'stock_source_field'), ('adj_close', 'float64', False, 'stock_source_field'), ('dividends', 'float64', False, 'stock_source_field'), ('stock_splits', 'float64', False, 'stock_source_field'), ('basis_asof', 'utf8', False, 'stock_source_field'), ('source_input_sha256', 'utf8', False, 'stock_source_field')],
        "stock_basis_action_evidence_v2": [('source_row_id', 'utf8', False, 'stock_source_field'), ('symbol', 'utf8', False, 'stock_source_field'), ('session_label', 'utf8', False, 'stock_source_field'), ('evidence_scope', 'utf8', False, 'stock_source_field'), ('source_basis', 'utf8', False, 'stock_source_field'), ('quote_open', 'float64', False, 'stock_source_field'), ('quote_high', 'float64', False, 'stock_source_field'), ('quote_low', 'float64', False, 'stock_source_field'), ('quote_close', 'float64', False, 'stock_source_field'), ('quote_volume', 'float64', False, 'stock_source_field'), ('adj_close', 'float64', True, 'stock_source_field'), ('dividends', 'float64', True, 'stock_source_field'), ('stock_splits', 'float64', True, 'stock_source_field'), ('basis_asof', 'utf8', False, 'stock_source_field'), ('source_input_sha256', 'utf8', False, 'stock_source_field')],
        "cash_execution_evidence": [
            ("source_row_id", "utf8", False, "execution_row_identity"),
            ("stream_id", "utf8", False, "execution_stream_identity"),
            ("symbol", "utf8", False, "instrument_identity"),
            ("instrument_id", "utf8", False, "instrument_identity"),
            ("event_timestamp", "timestamp_ns_utc", False, "event_time"),
            ("available_timestamp", "timestamp_ns_utc", False, "available_time"),
            ("external_execution_sequence", "int64", False, "execution_sequence"),
            ("session_label", "utf8", False, "session_identity"),
            ("raw_price_atoms", "utf8", False, "raw_tradable_price_atoms"),
            ("price_scale", "int64", False, "price_scale"),
            ("price_increment", "int64", False, "price_increment"),
            ("price_field", "utf8", False, "raw_price_field"),
            ("raw_price_source_identity", "utf8", False, "raw_price_source"),
            ("price_basis", "utf8", False, "price_basis"),
            ("corporate_action_status", "utf8", False, "corporate_action_status"),
            ("capacity_atoms", "utf8", False, "prior_completed_capacity_atoms"),
            ("quantity_scale", "int64", False, "quantity_scale"),
            ("quantity_increment", "int64", False, "quantity_increment"),
            ("capacity_completed_at", "timestamp_ns_utc", False, "capacity_completed_time"),
            ("capacity_source_row_id", "utf8", False, "capacity_source_row"),
            ("capacity_source_identity", "utf8", False, "capacity_source"),
            ("settlement_currency", "utf8", False, "settlement_currency"),
            ("currency_source_identity", "utf8", False, "currency_source"),
            ("money_scale", "int64", False, "money_scale"),
            ("money_increment", "int64", False, "money_increment"),
        ],
        "cash_execution_evidence_v2": [
            ("source_row_id", "utf8", False, "execution_row_identity"),
            ("stream_id", "utf8", False, "execution_stream_identity"),
            ("symbol", "utf8", False, "instrument_identity"),
            ("instrument_id", "utf8", False, "instrument_identity"),
            ("event_timestamp", "timestamp_ns_utc", False, "event_time"),
            ("available_timestamp", "timestamp_ns_utc", False, "available_time"),
            ("session_label", "utf8", False, "session_identity"),
            ("open_price_atoms", "utf8", False, "raw_tradable_open_price_atoms"),
            ("close_price_atoms", "utf8", False, "raw_tradable_close_price_atoms"),
            ("price_scale", "int64", False, "price_scale"),
            ("price_increment", "int64", False, "price_increment"),
            ("raw_price_source_identity", "utf8", False, "raw_price_source"),
            ("price_basis", "utf8", False, "price_basis"),
            ("corporate_action_status", "utf8", False, "corporate_action_status"),
            ("capacity_atoms", "utf8", False, "prior_completed_capacity_atoms"),
            ("quantity_scale", "int64", False, "quantity_scale"),
            ("quantity_increment", "int64", False, "quantity_increment"),
            ("capacity_completed_at", "timestamp_ns_utc", False, "capacity_completed_time"),
            ("capacity_source_row_id", "utf8", False, "capacity_source_row"),
            ("capacity_source_identity", "utf8", False, "capacity_source"),
            ("settlement_currency", "utf8", False, "settlement_currency"),
            ("currency_source_identity", "utf8", False, "currency_source"),
            ("money_scale", "int64", False, "money_scale"),
            ("money_increment", "int64", False, "money_increment"),
        ],
        "cash_execution_evidence_v3": [
            ("source_row_id", "utf8", False, "execution_row_identity"),
            ("stream_id", "utf8", False, "execution_stream_identity"),
            ("symbol", "utf8", False, "instrument_identity"),
            ("instrument_id", "utf8", False, "instrument_identity"),
            ("event_timestamp", "timestamp_ns_utc", False, "event_time"),
            ("available_timestamp", "timestamp_ns_utc", False, "available_time"),
            ("session_label", "utf8", False, "session_identity"),
            ("open_price_atoms", "utf8", False, "raw_tradable_open_price_atoms"),
            ("close_price_atoms", "utf8", False, "raw_tradable_close_price_atoms"),
            ("open_source_f64_bits", "utf8", False, "source_open_float64_bits"),
            ("close_source_f64_bits", "utf8", False, "source_close_float64_bits"),
            ("open_source_precision", "utf8", False, "source_open_precision"),
            ("close_source_precision", "utf8", False, "source_close_precision"),
            ("open_normalization_method", "utf8", False, "open_tick_normalization"),
            ("close_normalization_method", "utf8", False, "close_tick_normalization"),
            ("price_scale", "int64", False, "price_scale"),
            ("price_increment", "int64", False, "price_increment"),
            ("raw_price_source_identity", "utf8", False, "raw_price_source"),
            ("price_basis", "utf8", False, "price_basis"),
            ("corporate_action_status", "utf8", False, "corporate_action_status"),
            ("capacity_atoms", "utf8", False, "prior_completed_capacity_atoms"),
            ("quantity_scale", "int64", False, "quantity_scale"),
            ("quantity_increment", "int64", False, "quantity_increment"),
            ("capacity_completed_at", "timestamp_ns_utc", False, "capacity_completed_time"),
            ("capacity_source_row_id", "utf8", False, "capacity_source_row"),
            ("capacity_source_identity", "utf8", False, "capacity_source"),
            ("settlement_currency", "utf8", False, "settlement_currency"),
            ("currency_source_identity", "utf8", False, "currency_source"),
            ("money_scale", "int64", False, "money_scale"),
            ("money_increment", "int64", False, "money_increment"),
        ],
        "cash_open_quote_evidence": [
            ("quote_row_id", "utf8", False, "quote_row_identity"),
            ("execution_source_row_id", "utf8", False, "execution_row_identity"),
            ("stream_id", "utf8", False, "execution_stream_identity"),
            ("symbol", "utf8", False, "instrument_identity"),
            ("instrument_id", "utf8", False, "instrument_identity"),
            ("session_label", "utf8", False, "session_identity"),
            ("quote_event_timestamp", "timestamp_ns_utc", False, "quote_event_time"),
            ("quote_available_timestamp", "timestamp_ns_utc", False, "quote_available_time"),
            ("external_execution_sequence", "int64", False, "execution_event_sequence"),
            ("raw_price_atoms", "utf8", False, "raw_tradable_price_atoms"),
            ("price_scale", "int64", False, "price_scale"),
            ("price_increment", "int64", False, "price_increment"),
            ("price_field", "utf8", False, "raw_price_field"),
            ("raw_price_source_identity", "utf8", False, "raw_price_source"),
            ("price_basis", "utf8", False, "price_basis"),
            ("corporate_action_status", "utf8", False, "corporate_action_status"),
        ],
    }
    return [
        {
            "name": name,
            "arrow_type": arrow_type,
            "nullable": nullable,
            "semantic_role": semantic_role,
        }
        for name, arrow_type, nullable, semantic_role in fields[role]
    ]


def _execution_ingress_artifact_from_published_path(
    *,
    ingress_path: Path | str,
    session_windows: Sequence[SessionWindow],
    provider_id: str,
    connector_id: str,
    stream_id: str,
    request_coverage: Mapping[str, Any] | None = None,
) -> ExecutionIngressArtifact:
    path = Path(ingress_path).resolve(strict=True)
    content_hash = hashlib.sha256(path.read_bytes()).hexdigest()
    root = path.parent
    relative = Path(path.name)
    capability = {
        "schema_version": "loader_artifact_capability.v1",
        "ownership_token": f"loader-cap-{hashlib.sha256(str(path).encode()).hexdigest()}",
        "allocator_root": str(root),
        "artifact_relative_path": relative.as_posix(),
        "expected_hash": content_hash,
        "stream_role": "execution",
        "canonical_source_id": stream_id,
        "cleanup_authority": "exact_allocator_issued_root_only",
    }
    source_identity = {
        "schema_version": "connector_source_identity.v1",
        "stream_role": "execution",
        "source_kind": "provider_bars",
        "canonical_source_id": stream_id,
        "provider_id": provider_id,
        "connector_id": connector_id,
    }
    windows = [item.to_manifest() for item in session_windows]
    descriptor = {
        "artifact_root": str(root),
        "artifact_relative_path": relative.as_posix(),
        "content_hash": content_hash,
        "capability": capability,
        "provider_id": provider_id,
        "connector_id": connector_id,
        "source_identity": source_identity,
        "session_windows": windows,
        "calendar_rules_version": "runtime-v1",
    }
    accounting = {
        "reserved_rows": 1 + len(windows),
        "reserved_encoded_bytes": len(
            json.dumps(
                descriptor,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
        )
        + sum(
            len(
                json.dumps(
                    item,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            )
            for item in windows
        ),
        "reservation_phase": "before_python_materialization",
    }
    return ExecutionIngressArtifact(
        artifact_root=root,
        artifact_relative_path=relative,
        content_hash=content_hash,
        capability=capability,
        metadata_accounting=accounting,
        provider_id=provider_id,
        connector_id=connector_id,
        source_identity=source_identity,
        session_windows=session_windows,
        calendar_rules_version="runtime-v1",
        request_coverage=request_coverage,
    )


def _atomic_seal_request_from_artifacts(
    execution_artifact: ExecutionIngressArtifact,
    reference_artifacts: Sequence[ReferenceIngressArtifact],
) -> Dict[str, Any]:
    def descriptor(artifact: Any, *, reference: bool) -> Dict[str, Any]:
        value: Dict[str, Any] = {
            "artifact_root": str(Path(artifact.artifact_root).resolve()),
            "artifact_relative_path": Path(artifact.artifact_relative_path).as_posix(),
            "content_hash": str(artifact.content_hash),
            "capability": dict(artifact.capability),
            "metadata_accounting": dict(artifact.metadata_accounting),
            "connector_id": str(artifact.connector_id),
            "source_identity": dict(artifact.source_identity),
            "session_windows": [
                window.to_manifest() for window in artifact.session_windows
            ],
            "calendar_rules_version": str(artifact.calendar_rules_version),
        }
        if artifact.request_coverage is not None:
            value["request_coverage"] = copy.deepcopy(dict(artifact.request_coverage))
        if reference:
            value["feature_spec"] = copy.deepcopy(dict(artifact.feature_spec))
        else:
            value["provider_id"] = str(artifact.provider_id)
        if not value["metadata_accounting"]:
            without_accounting = dict(value)
            without_accounting.pop("metadata_accounting", None)
            encoded = len(
                json.dumps(
                    without_accounting,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            )
            encoded += sum(
                len(
                    json.dumps(
                        item,
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    ).encode("utf-8")
                )
                for item in value["session_windows"]
            )
            value["metadata_accounting"] = {
                "reserved_rows": 1 + len(value["session_windows"]),
                "reserved_encoded_bytes": encoded,
                "reservation_phase": "before_python_materialization",
            }
        return value

    execution = descriptor(execution_artifact, reference=False)
    references = [descriptor(item, reference=True) for item in reference_artifacts]
    values = [execution, *references]
    return {
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": execution,
        "reference_artifacts": references,
        "aggregate_metadata": {
            "reserved_rows": sum(
                int(item["metadata_accounting"]["reserved_rows"]) for item in values
            ),
            "reserved_encoded_bytes": sum(
                int(item["metadata_accounting"]["reserved_encoded_bytes"])
                for item in values
            ),
            "max_rows": V3_HANDOFF_METADATA_MAX_ROWS,
            "max_encoded_bytes": V3_HANDOFF_METADATA_MAX_BYTES,
            "reservation_mode": "streaming_before_materialize",
        },
    }


def build_v3_atomic_draft_manifest(
    spec: Mapping[str, Any], request: Mapping[str, Any]
) -> Dict[str, Any]:
    """Build metadata only; Rust owns every raw read, copy and Parquet write."""

    stream = dict(spec.get("execution_stream") or {})
    session_model = dict(spec.get("session_model") or {})
    execution = dict(request["execution_artifact"])
    references = [dict(item) for item in request.get("reference_artifacts") or []]
    execution_coverage = execution.get("request_coverage")
    reference_coverages = [item.get("request_coverage") for item in references]
    coverage_opt_in = execution_coverage is not None or any(
        coverage is not None for coverage in reference_coverages
    )
    if coverage_opt_in:
        if execution_coverage is None or any(
            coverage is None for coverage in reference_coverages
        ):
            raise ValueError(
                "xm2c-1 atomic draft requires request_coverage on execution and every reference"
            )
        _validate_xm2c_stream_coverage(execution_coverage)
        for coverage in reference_coverages:
            _validate_xm2c_stream_coverage(coverage)
    calendar_id = str(session_model.get("calendar_id") or "")
    timezone = str(session_model.get("timezone") or "")
    session_scope = str(stream.get("session_scope") or "")
    bar = dict(stream.get("bar_spec") or {})
    semantics = dict(stream.get("timestamp_semantics") or {})
    price_basis = str(spec.get("adjustment_policy") or "")
    zero = "0" * 64

    calendars: Dict[str, Dict[str, Any]] = {}
    session_tables: Dict[str, Dict[str, Any]] = {}
    calendar_windows: Dict[str, list[Dict[str, Any]]] = {}

    def register_calendar(
        registered_id: str,
        registered_timezone: str,
        rules_version: str,
        windows: Sequence[Mapping[str, Any]],
    ) -> None:
        values = [dict(item) for item in windows]
        if (
            registered_id in calendar_windows
            and calendar_windows[registered_id] != values
        ):
            raise ValueError(
                f"v3 atomic ingress calendars disagree for {registered_id}"
            )
        existing = calendars.get(registered_id)
        if existing is not None:
            if existing["timezone"] != registered_timezone:
                raise ValueError(f"v3 atomic ingress calendar timezone disagrees for {registered_id}")
            previous_version = existing["rules_version"]
            if previous_version != rules_version:
                if rules_version == "runtime-v1":
                    rules_version = previous_version
                elif previous_version != "runtime-v1":
                    raise ValueError(f"v3 atomic ingress calendar rules disagree for {registered_id}")
        calendar_windows[registered_id] = values
        calendars[registered_id] = {
            "calendar_id": registered_id,
            "timezone": registered_timezone,
            "rules_version": rules_version,
            "logical_rows_hash": zero,
            "session_window_table": registered_id,
        }
        session_tables[registered_id] = {
            "table_id": f"session_windows.{registered_id}",
            "role": "session_windows",
            "transport": "parquet",
            "path": f"session_windows_{registered_id.lower()}.parquet",
            "row_count": len(values),
            "ordered_fields": _v3_table_fields("session_windows"),
            "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
            "logical_rows_hash": zero,
        }

    register_calendar(
        calendar_id,
        timezone,
        str(execution.get("calendar_rules_version") or "runtime-v1"),
        execution.get("session_windows") or [],
    )
    reference_streams: list[Dict[str, Any]] = []
    reference_tables: Dict[str, Dict[str, Any]] = {}
    reference_lineage: Dict[str, Dict[str, Any]] = {}
    for descriptor in references:
        feature = dict(descriptor["feature_spec"])
        feature_id = str(feature["feature_id"])
        feature_identity = _canonical_external_feature_identity(feature)
        source = dict(feature["source"])
        sealed_source = (
            {
                "kind": "provider_bars",
                "provider_id": str(source["provider_id"]),
                "symbol": str(source["symbol"]),
            }
            if source["kind"] == "provider_bars"
            else {
                "kind": "local_file",
                "path": str(source["path"]),
                "event_time_column": str(source["event_time_column"]),
                "available_time_column": str(source["available_time_column"]),
            }
        )
        reference_calendar = str(feature["calendar_id"])
        register_calendar(
            reference_calendar,
            str(feature["timezone"]),
            str(descriptor.get("calendar_rules_version") or "runtime-v1"),
            descriptor.get("session_windows") or [],
        )
        identity_availability = dict(feature_identity["availability"])
        reference_bar = dict(feature_identity["bar_spec"])
        reference_stream = {
            "feature_id": feature_id,
            "feature_identity": feature_identity,
            "source": sealed_source,
            "connector_id": str(descriptor["connector_id"]),
            "availability_identity": identity_availability,
            "calendar_id": reference_calendar,
            "timezone": str(feature["timezone"]),
            "bar_spec": reference_bar,
            "event_time_field": "event_timestamp",
            "available_time_field": "available_timestamp",
            "source_row_id_field": "source_row_id",
            "table": feature_id,
            "session_window_table": reference_calendar,
        }
        if descriptor.get("request_coverage") is not None:
            reference_stream["request_coverage"] = copy.deepcopy(
                descriptor["request_coverage"]
            )
        reference_streams.append(reference_stream)
        reference_tables[feature_id] = {
            "table_id": f"reference_rows.{feature_id}",
            "role": "reference_rows",
            "transport": "parquet",
            "path": f"reference_rows_{feature_id}.parquet",
            "row_count": 0,
            "ordered_fields": _v3_table_fields("reference_rows"),
            "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
            "logical_rows_hash": zero,
        }
        availability = dict(feature["availability"])
        reference_lineage[feature_id] = {
            "source_hash": zero,
            "connector_id": str(descriptor["connector_id"]),
            "availability_model": (
                f"{availability['model']}:{availability['lag']}:"
                f"{availability['identity_component']}"
            ),
        }

    source_units: Dict[str, list[Dict[str, Any]]] = {
        "execution_rows": [
            {
                "kind": "source_page",
                "unit_id": "execution_rows",
                "ordinal": 1,
                "logical_rows_hash": zero,
            }
        ]
    }
    has_asof_alignment = any(
        (stream.get("feature_identity") or {})
        .get("alignment", {})
        .get("policy_version")
        in {"asof_available.v1", "asof_available_v1"}
        for stream in reference_streams
    )
    mapping_policy_id = (
        "cross_market_session_eligibility.v2"
        if has_asof_alignment
        else "cross_market_session_eligibility.v1"
    )
    for registered_id, table in session_tables.items():
        source_units[table["table_id"]] = [
            {
                "kind": "file_chunk",
                "unit_id": table["path"],
                "ordinal": 1,
                "logical_rows_hash": zero,
            }
        ]
    for feature_id, table in reference_tables.items():
        source_units[table["table_id"]] = [
            {
                "kind": "source_page",
                "unit_id": table["table_id"],
                "ordinal": 1,
                "logical_rows_hash": zero,
            }
        ]
    eligibility = None
    if reference_streams:
        eligibility = {
            "table_id": "eligibility_mapping",
            "role": "eligibility_mapping",
            "transport": "parquet",
            "path": "eligibility_mapping.parquet",
            "row_count": 0,
            "ordered_fields": _v3_table_fields("eligibility_mapping"),
            "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
            "logical_rows_hash": zero,
        }
        source_units["eligibility_mapping"] = [
            {
                "kind": "derived_table",
                "unit_id": mapping_policy_id,
                "ordinal": 1,
                "logical_rows_hash": zero,
            }
        ]
    cash_artifact = request.get("cash_evidence_artifact")
    quote_artifact = request.get("cash_open_quote_artifact")
    stock_artifact = request.get("stock_basis_action_evidence_artifact")
    if quote_artifact is not None and cash_artifact is None:
        raise ValueError(
            "cash_open_quote_artifact requires cash_evidence_artifact capacity sidecar"
        )

    def add_cash_evidence_table(
        artifact: Mapping[str, Any], *, table_id: str, role: str
    ) -> Dict[str, Any]:
        relative_path = str(artifact.get("artifact_relative_path") or "")
        accounting = artifact.get("metadata_accounting")
        if not relative_path or not isinstance(accounting, Mapping):
            raise ValueError(f"{table_id} artifact descriptor is incomplete")
        try:
            row_count = int(accounting["reserved_rows"])
        except (KeyError, TypeError, ValueError) as exc:
            raise ValueError(f"{table_id} artifact row reservation is invalid") from exc
        if row_count < 1:
            raise ValueError(f"{table_id} artifact row reservation must be positive")
        fields = _v3_table_fields(role if role in {"cash_execution_evidence_v2", "cash_execution_evidence_v3", "stock_basis_action_evidence_v1", "stock_basis_action_evidence_v2"} else table_id)
        if role in {"stock_basis_action_evidence_v1","stock_basis_action_evidence_v2"}:
            from runtime_contracts.windows_path_io import io_path
            owned_root = Path(str(artifact["artifact_root"])).resolve(strict=True)
            evidence_path = (owned_root / relative_path).resolve(strict=True)
            evidence_path.relative_to(owned_root)
            actual = pq.read_schema(io_path(evidence_path))
            for field in fields:
                if field["name"] in {"adj_close","dividends","stock_splits"}:
                    field["nullable"] = actual.field(field["name"]).nullable
        source_units[table_id] = [
            {
                "kind": "file_chunk",
                "unit_id": relative_path,
                "ordinal": 1,
                "logical_rows_hash": zero,
            }
        ]
        return {
            "table_id": table_id,
            "role": role,
            "transport": "parquet",
            "path": relative_path,
            "row_count": row_count,
            "ordered_fields": fields,
            "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
            "logical_rows_hash": zero,
        }

    cash_schema_version = (
        str(cash_artifact.get("evidence_schema_version") or "")
        if isinstance(cash_artifact, Mapping)
        else ""
    )
    if cash_schema_version not in {
        "",
        "cash_execution_evidence.v2",
        "cash_execution_evidence.v3",
    }:
        raise ValueError("unsupported cash evidence schema version")
    cash_evidence_role = {
        "": "cash_execution_evidence",
        "cash_execution_evidence.v2": "cash_execution_evidence_v2",
        "cash_execution_evidence.v3": "cash_execution_evidence_v3",
    }[cash_schema_version]
    cash_evidence_table = (
        add_cash_evidence_table(
            cash_artifact,
            table_id="cash_execution_evidence",
            role=cash_evidence_role,
        )
        if isinstance(cash_artifact, Mapping)
        else None
    )
    quote_evidence_table = (
        add_cash_evidence_table(
            quote_artifact,
            table_id="cash_open_quote_evidence",
            role="cash_open_quote_evidence_v1",
        )
        if isinstance(quote_artifact, Mapping)
        else None
    )
    stock_table = add_cash_evidence_table(stock_artifact, table_id="stock_basis_action_evidence", role="stock_basis_action_evidence_v2" if stock_artifact.get("evidence_schema_version") == "stock_basis_action_evidence.v2" else "stock_basis_action_evidence_v1") if isinstance(stock_artifact, Mapping) else None
    return {
        "schema_version": V3_SCHEMA_VERSION,
        "contract_id": "lo2cin4bt.market_data_bundle.v3",
        **({"request_coverage_contract_version": "xm2c-1"} if coverage_opt_in else {}),
        "bundle_id": f"mdbv3-sha256-{zero}",
        "seal": {
            "state": "sealed",
            "descriptor_version": "market_data_bundle_seal_descriptor.v1",
            "canonicalization": "rfc8785-jcs",
            "unicode_policy": "reject_non_nfc",
            "hash_algorithm": "sha256",
            "content_hash": zero,
        },
        "ingress_contract": "market_data_ingress_batch.v1",
        "aggregation_policy": {
            "engine": "shared_rust_bar_aggregation",
            "direct_source": "preserve_declared_bar",
            "derived_source": "aggregate_only_when_declared",
        },
        "execution_stream": {
            "stream_id": str(stream.get("stream_id") or "execution"),
            **({"market_type": execution["source_identity"]["market_type"]}
               if "market_type" in execution.get("source_identity", {}) else {}),
            **({"archived_contract_spec_sha256": execution["source_identity"]["archived_contract_spec_sha256"]}
               if "archived_contract_spec_sha256" in execution.get("source_identity", {}) else {}),
            **({"account_inputs": execution["source_identity"]["account_inputs"]}
               if "account_inputs" in execution.get("source_identity", {}) else {}),
            "role": "execution",
            "symbols": [str(item) for item in spec.get("symbols") or []],
            "provider_id": str(execution.get("provider_id") or ""),
            "connector_id": str(execution.get("connector_id") or ""),
            "calendar_id": calendar_id,
            "timezone": timezone,
            "session_scope": session_scope,
            "price_basis": price_basis,
            "bar_spec": {
                "aggregation": "time",
                "step": int(bar.get("step") or 1),
                "unit": str(bar.get("unit") or "day"),
                "price_type": "last",
                "partial_final_bar_policy": "omit",
            },
            "timestamp_semantics": {
                key: semantics.get(key)
                for key in (
                    "timestamp_convention",
                    "interval_boundary",
                    "availability_policy",
                )
            },
            "table": "execution_rows",
            "session_window_table": calendar_id,
            **({"request_coverage": copy.deepcopy(execution_coverage)} if execution_coverage is not None else {}),
        },
        "reference_streams": reference_streams,
        "calendars": calendars,
        "tables": {
            "execution_rows": {
                "table_id": "execution_rows",
                "role": "execution_rows",
                "transport": "parquet",
                "path": "execution_rows.parquet",
                "row_count": 0,
                "ordered_fields": _v3_table_fields("execution_rows"),
                "logical_rows_hash_algorithm": "arrow-logical-row-sha256.v1",
                "logical_rows_hash": zero,
            },
            "reference_rows": reference_tables,
            "session_windows": session_tables,
            "eligibility_mapping": eligibility,
            **({"stock_basis_action_evidence":stock_table} if stock_table is not None else {}),
            **(
                {"cash_execution_evidence": cash_evidence_table}
                if cash_evidence_table is not None
                else {}
            ),
            **(
                {"cash_open_quote_evidence": quote_evidence_table}
                if quote_evidence_table is not None
                else {}
            ),
        },
        "quality": {
            "missing": "fail",
            "duplicate": "fail",
            "out_of_order": "fail",
            "non_finite": "fail",
            "ohlcv": "fail_outside_tolerance",
            "carry": "forbidden_unless_explicitly_declared",
        },
        "lineage": {
            "finalized": True,
            "execution": {
                "source_hash": zero,
                "connector_id": str(execution.get("connector_id") or ""),
                "availability_model": "direct_provider_bar",
            },
            "references": reference_lineage,
            "source_units": source_units,
        },
        "mapping_derivation_policy": {
            "policy_id": mapping_policy_id,
            "source_calendar_field": "reference_stream.calendar_id",
            "destination_calendar_id": calendar_id,
            "session_relation": (
                "latest_available_at_destination_cutoff"
                if has_asof_alignment
                else "same_official_session_label"
            ),
            "order_cutoff": {
                "basis": "destination_open_minus",
                "offset": "PT1S",
                "available_time_comparison": "less_than_or_equal",
            },
            "missing_destination_session": "skip_no_carry",
            "selection_tie_break": [
                "available_timestamp_desc",
                "event_timestamp_desc",
                "source_row_id_asc",
            ],
            "reference_fields": {
                "feature_id": "feature_id",
                "source_row_id": "source_row_id",
                "session_label": "source_session_label",
                "event_time": "event_timestamp",
                "available_time": "available_timestamp",
            },
            "session_fields": {
                "calendar_id": "calendar_id",
                "session_label": "session_label",
                "open_time": "open_timestamp",
            },
            "freshness": {
                "basis": "destination_session_open_minus_selected_available_time",
                "max_age_field": "reference_stream.availability_identity.max_age",
                "comparison": "less_than_or_equal",
                "applies_after": "order_cutoff_selection",
                "stale_reason": "stale_by_max_age",
                "stale_value_policy": "null_no_carry",
            },
            "reason_enum": [
                "eligible_available_by_cutoff",
                "destination_session_missing",
                "available_after_cutoff",
                "stale_by_max_age",
            ],
        },
        "compatibility_policy": "reject_v2_without_fallback",
    }


def seal_execution_ingress_as_v3(
    *,
    ingress_path: Path | str,
    session_windows: Sequence[SessionWindow],
    spec: Mapping[str, Any],
    provider_id: str,
    connector_id: str,
    reference_ingresses: Sequence[ReferenceIngressArtifact] = (),
    output_root: Path | str,
    batch_rows: int = 8_192,
    timeout: int = 120,
) -> MarketDataBundleV3:
    """Send immutable ingress descriptors to the one Rust atomic seal."""

    declared_external_features = spec.get("external_features")
    if isinstance(declared_external_features, Sequence) and not isinstance(
        declared_external_features, (str, bytes)
    ):
        for feature in declared_external_features:
            _validate_external_feature_max_age(feature)
    stream = dict(spec.get("execution_stream") or {})
    execution_artifact = _execution_ingress_artifact_from_published_path(
        ingress_path=ingress_path,
        session_windows=session_windows,
        provider_id=provider_id,
        connector_id=connector_id,
        stream_id=str(stream.get("stream_id") or "execution"),
        request_coverage=spec.get("request_coverage"),
    )
    if not isinstance(execution_artifact, ExecutionIngressArtifact):
        raise TypeError("execution ingress descriptor is invalid")
    if any(
        not isinstance(item, ReferenceIngressArtifact) for item in reference_ingresses
    ):
        raise TypeError("reference ingress descriptors are invalid")
    session_model = dict(spec.get("session_model") or {})
    ordered_references = _validated_reference_ingresses(
        declared=spec.get("external_features") or [],
        supplied=reference_ingresses,
        execution_stream_id=str(stream.get("stream_id") or "execution"),
        destination_calendar_id=str(session_model.get("calendar_id") or ""),
        destination_timezone=str(session_model.get("timezone") or ""),
    )
    request = _atomic_seal_request_from_artifacts(
        execution_artifact, [item[1] for item in ordered_references]
    )
    from runtime_transport import rust_core_bridge as rust_bridge

    result = rust_bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
        request,
        draft_manifest=build_v3_atomic_draft_manifest(dict(spec), request),
        output_root=Path(output_root),
        batch_rows=batch_rows,
        timeout=timeout,
    )
    if isinstance(result, MarketDataBundleV3):
        return result
    root = Path(str(result["bundle_root"]))
    return MarketDataBundleV3.open(root / "manifest.json")


def market_data_bundle_content_hash(manifest: Mapping[str, Any]) -> str:
    payload = dict(manifest or {})
    tables = {
        str(name): {key: value for key, value in dict(table).items() if key != "path"}
        for name, table in sorted(dict(payload.get("tables") or {}).items())
    }
    canonical = {
        key: value
        for key, value in payload.items()
        if key not in {"bundle_id", "content_hash", "tables"}
    }
    canonical["tables"] = tables
    encoded = json.dumps(
        canonical,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _utc_timestamp_text(value: Any) -> str:
    timestamp = pd.Timestamp(value)
    if timestamp.tzinfo is None:
        raise ValueError("session window timestamps must be timezone-aware")
    return timestamp.tz_convert("UTC").isoformat().replace("+00:00", "Z")
