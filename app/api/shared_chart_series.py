"""Content-addressed storage for repeated chart and detail series."""

from __future__ import annotations

import copy
from contextlib import contextmanager
import hashlib
import json
import os
import re
import tempfile
from pathlib import Path
from typing import Any, Dict

from app.runtime.registry import AppRegistry
from app.runtime.artifact_coordination import coordinate


SHARED_SERIES_SCHEMA_VERSION = "chart_shared_series.v1"
SHARED_SERIES_CONTRACT_ID = "lo2cin4bt.chart_shared_series.v1"


class ResponseBudgetExceededError(ValueError):
    """Raised when an API payload request exceeds its explicit response budget."""
SHARED_SERIES_REF_SCHEMA_VERSION = "chart_shared_series_ref.v1"
METRICS_RESPONSE_BUDGET_SCHEMA_VERSION = "metrics_response_budget.v1"
MAX_METRICS_SERIES_PER_REQUEST = 8
DEFAULT_METRICS_SERIES_POINT_LIMIT = 2000
BACKTEST_DETAIL_CURVE_FIELDS = frozenset(
    {
        "ohlc",
        "equity_series",
        "execution_equity_series",
        "drawdown_series",
        "benchmark_series",
    }
)
BACKTEST_DETAIL_ROW_FIELDS = frozenset(
    {
        "trade_rows",
        "closed_trade_rows",
        "holding_rows",
        "rebalance_rows",
        "allocation_change_rows",
        "risk_gate_rows",
        "signal_rows",
        "audit_rows",
        "bar_time_audit_rows",
        "monthly_return_rows",
        "yearly_return_rows",
        "turnover_distribution",
        "asset_contribution_rows",
    }
)
BACKTEST_DETAIL_SECTION_FIELDS = BACKTEST_DETAIL_CURVE_FIELDS | BACKTEST_DETAIL_ROW_FIELDS
BACKTEST_DETAIL_INITIAL_SECTIONS = frozenset(
    {
        "ohlc",
        "equity_series",
        "execution_equity_series",
        "drawdown_series",
        "benchmark_series",
        "trade_rows",
        "closed_trade_rows",
        "holding_rows",
        "rebalance_rows",
        "allocation_change_rows",
        "risk_gate_rows",
        "signal_rows",
        "audit_rows",
        "bar_time_audit_rows",
        "monthly_return_rows",
        "yearly_return_rows",
        "turnover_distribution",
        "asset_contribution_rows",
    }
)
BACKTEST_DETAIL_CURVE_POINT_LIMIT = 2000
BACKTEST_DETAIL_PAGE_SIZE = 50
BACKTEST_DETAIL_STORAGE_PAGE_SIZE = 500
_CONTENT_HASH = re.compile(r"^[0-9a-f]{64}$")


@contextmanager
def _shared_family_lock(base_path: Path):
    # Identity excludes kind: legacy and salted entries share one value family.
    # The coordinator owns both thread reentrancy and OS locking/lifecycle.
    with coordinate(base_path.parents[3], base_path.parents[1].name,
                    "shared", base_path.stem):
        yield


class SharedChartSeriesStore:
    """Store a run's repeated arrays once and address them by content hash."""

    def __init__(self, registry: AppRegistry):
        self.registry = registry

    def put(self, run_id: str, kind: str, value: Any) -> Dict[str, str]:
        normalized_kind = str(kind or "").strip()
        if not normalized_kind:
            raise ValueError("shared series kind is required")
        value_bytes = self._canonical_bytes(value)
        content_hash = hashlib.sha256(value_bytes).hexdigest()
        ref = {
            "schema_version": SHARED_SERIES_REF_SCHEMA_VERSION,
            "series_id": content_hash,
            "kind": normalized_kind,
        }
        path = self._path(run_id, content_hash)
        with _shared_family_lock(path):
            if path.is_file():
                existing = self.read_json(path)
                existing_kind = existing.get("kind")
                self._validate_envelope(
                    existing, run_id=run_id, series_id=content_hash, kind=existing_kind
                )
                if existing_kind == normalized_kind:
                    return ref
                # The legacy key was value-only.  Keep it stable, but salt a
                # same-value/different-kind entry so section references remain
                # independently verifiable.
                content_hash = hashlib.sha256(
                    value_bytes + b"\0" + normalized_kind.encode("utf-8")
                ).hexdigest()
                ref["series_id"] = content_hash
                path = self._path(run_id, content_hash)
                if path.is_file():
                    self._validate_envelope(
                        self.read_json(path), run_id=run_id,
                        series_id=content_hash, kind=normalized_kind,
                    )
                    return ref
            envelope = {
                "schema_version": SHARED_SERIES_SCHEMA_VERSION,
                "contract_id": SHARED_SERIES_CONTRACT_ID,
                "run_id": str(run_id),
                "series_id": content_hash,
                "kind": normalized_kind,
                "value": value,
            }
            self.write_json(path, envelope)
            return ref

    def load(
        self,
        run_id: str,
        ref: Dict[str, Any],
        *,
        expected_kind: str | None = None,
    ) -> Any:
        return self._load_envelope(
            run_id, ref, expected_kind=expected_kind, verify_package=True
        )

    def _load_envelope(
        self,
        run_id: str,
        ref: Dict[str, Any],
        *,
        expected_kind: str | None,
        verify_package: bool,
    ) -> Any:
        if (
            not isinstance(ref, dict)
            or ref.get("schema_version") != SHARED_SERIES_REF_SCHEMA_VERSION
        ):
            raise ValueError("shared series reference is invalid")
        series_id = str(ref.get("series_id") or "")
        kind = str(ref.get("kind") or "")
        if not _CONTENT_HASH.fullmatch(series_id):
            raise ValueError("shared series content hash is invalid")
        if expected_kind is not None and kind != expected_kind:
            raise ValueError("shared series kind does not match its field")
        path = self._path(run_id, series_id)
        if verify_package:
            self.registry.result_packages.verify_artifact_path(run_id, path)
        envelope = self.read_json(path)
        return self._validate_envelope(
            envelope, run_id=run_id, series_id=series_id, kind=kind
        )

    @staticmethod
    def _validate_envelope(
        envelope: Dict[str, Any], *, run_id: str, series_id: str, kind: Any
    ) -> Any:
        # Validate the already-read object before choosing another kind's salt.
        # Missing value is invalid even when the expected value hashes as null.
        if (
            not isinstance(envelope, dict)
            or not isinstance(kind, str)
            or not kind.strip()
            or "value" not in envelope
        ):
            raise ValueError("shared series envelope is invalid")
        if (
            envelope.get("schema_version") != SHARED_SERIES_SCHEMA_VERSION
            or envelope.get("contract_id") != SHARED_SERIES_CONTRACT_ID
            or envelope.get("run_id") != str(run_id)
            or envelope.get("series_id") != series_id
            or envelope.get("kind") != kind
        ):
            raise ValueError("shared series envelope is invalid")
        value_bytes = SharedChartSeriesStore._canonical_bytes(envelope["value"])
        valid_hashes = {
            hashlib.sha256(value_bytes).hexdigest(),
            hashlib.sha256(value_bytes + b"\0" + kind.encode("utf-8")).hexdigest(),
        }
        if series_id not in valid_hashes:
            raise ValueError("shared series content hash does not match its value")
        return envelope.get("value")

    def compact_plot_bundle(
        self, run_id: str, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        return self._compact_series_payload(
            run_id,
            payload,
            schema_version="plot_bundle_index.v1",
            contract_id="lo2cin4bt.plot_bundle_index.v1",
        )

    def materialize_plot_bundle(
        self, run_id: str, index: Dict[str, Any]
    ) -> Dict[str, Any]:
        return self._materialize_series_payload(
            run_id,
            index,
            schema_version="plot_bundle_index.v1",
            contract_id="lo2cin4bt.plot_bundle_index.v1",
        )

    def compact_metrics_overview(
        self, run_id: str, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        index = self._compact_series_payload(
            run_id,
            payload,
            schema_version="metrics_overview_index.v1",
            contract_id="lo2cin4bt.metrics_overview_index.v1",
        )
        benchmark = payload.get("benchmark_series")
        index["payload"].pop("benchmark_series", None)
        index["benchmark_series"] = self._compact_one_series(run_id, benchmark)
        return index

    def iter_verified_plot_series(self, run_id: str, index: Dict[str, Any]):
        """Read and verify one complete persisted curve at a time."""
        self._validate_index(
            run_id, index, schema_version="plot_bundle_index.v1",
            contract_id="lo2cin4bt.plot_bundle_index.v1",
        )
        if not isinstance(index.get("series"), list):
            raise ValueError("series index must contain a series list")
        for ref_item in index["series"]:
            materialized = self._materialize_one_series(run_id, ref_item)
            yield ref_item, materialized
            del materialized

    def materialize_metrics_overview(
        self, run_id: str, index: Dict[str, Any]
    ) -> Dict[str, Any]:
        payload = self._materialize_series_payload(
            run_id,
            index,
            schema_version="metrics_overview_index.v1",
            contract_id="lo2cin4bt.metrics_overview_index.v1",
        )
        payload["benchmark_series"] = self._materialize_one_series(
            run_id, index.get("benchmark_series")
        )
        return payload

    def materialize_metrics_overview_summary(
        self, run_id: str, index: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Return the ranking payload without materializing any curve."""

        self._validate_index(
            run_id,
            index,
            schema_version="metrics_overview_index.v1",
            contract_id="lo2cin4bt.metrics_overview_index.v1",
        )
        payload = dict(index["payload"])
        payload["series"] = [self._series_metadata(item) for item in index["series"]]
        payload["benchmark_series"] = self._series_metadata(
            index.get("benchmark_series")
        )
        payload["data_delivery"] = {
            "schema_version": METRICS_RESPONSE_BUDGET_SCHEMA_VERSION,
            "mode": "summary",
            "full_series_included": False,
            "series_count": len(index["series"]),
            "series_endpoint": f"/api/app/metrics/{run_id}/series",
        }
        return payload

    def materialize_metrics_overview_header(
        self, run_id: str, index: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Validate an overview index and return only run-selector metadata."""

        self._validate_index(
            run_id,
            index,
            schema_version="metrics_overview_index.v1",
            contract_id="lo2cin4bt.metrics_overview_index.v1",
        )
        payload = index["payload"]
        return {
            key: copy.deepcopy(payload[key])
            for key in (
                "schema_version",
                "contract_id",
                "run_id",
                "result_type",
                "artifact_type",
                "strategy_summary",
                "time_context",
                "annualization",
                "generated_at",
            )
            if key in payload
        }

    def materialize_metrics_series(
        self,
        run_id: str,
        index: Dict[str, Any],
        *,
        candidate_ids: list[str] | None = None,
        include_benchmark: bool = True,
        point_limit: int = DEFAULT_METRICS_SERIES_POINT_LIMIT,
    ) -> Dict[str, Any]:
        """Materialize only an explicitly requested, bounded set of curves."""

        self._validate_index(
            run_id,
            index,
            schema_version="metrics_overview_index.v1",
            contract_id="lo2cin4bt.metrics_overview_index.v1",
        )
        if point_limit < 1:
            raise ValueError("metrics series point_limit must be between 1 and 10000")
        if point_limit > 10000:
            raise ResponseBudgetExceededError(
                "metrics series point_limit must be between 1 and 10000"
            )
        requested = [str(value) for value in (candidate_ids or []) if str(value)]
        if len(requested) > MAX_METRICS_SERIES_PER_REQUEST:
            raise ResponseBudgetExceededError(
                f"metrics series request exceeds {MAX_METRICS_SERIES_PER_REQUEST} candidates"
            )
        by_id = {
            str(item.get("backtest_id") or item.get("series_id") or ""): item
            for item in index["series"]
            if isinstance(item, dict)
        }
        unknown = [value for value in requested if value not in by_id]
        if unknown:
            raise ValueError("metrics series request contains an unknown candidate")
        selected = [by_id[value] for value in requested]
        series = [self._bounded_series(run_id, item, point_limit) for item in selected]
        benchmark = None
        if include_benchmark and index.get("benchmark_series") is not None:
            benchmark = self._bounded_series(
                run_id, index["benchmark_series"], point_limit
            )
        return {
            "schema_version": "metrics_series_payload.v1",
            "contract_id": "lo2cin4bt.metrics_series_payload.v1",
            "run_id": str(run_id),
            "series": series,
            "benchmark_series": benchmark,
            "data_delivery": {
                "schema_version": METRICS_RESPONSE_BUDGET_SCHEMA_VERSION,
                "mode": "selected_series",
                "candidate_count": len(series),
                "point_limit": point_limit,
                "full_series_included": False,
                "raw_data_available": True,
            },
        }

    def compact_backtest_detail(
        self, run_id: str, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        compact_payload = dict(payload)
        refs: Dict[str, Dict[str, str]] = {}
        # Keep the raw OHLC map as a legacy shared series.  Benchmark data is a
        # bounded/pageable v2 section so the initial view does not need to read it
        # wholesale from a shared-series payload.
        for field in ("ohlc_by_asset",):
            if field in compact_payload:
                refs[field] = self.put(
                    run_id, f"backtest_detail.{field}", compact_payload.pop(field)
                )
        section_refs: Dict[str, Dict[str, Any]] = {}
        for field in BACKTEST_DETAIL_SECTION_FIELDS:
            value = compact_payload.pop(field, None)
            if not isinstance(value, list):
                if value is not None:
                    compact_payload[field] = value
                continue
            page_refs = {
                str(page): self.put(
                    run_id,
                    f"backtest_detail.section.{field}.page.{page}",
                    value[start : start + BACKTEST_DETAIL_STORAGE_PAGE_SIZE],
                )
                for page, start in enumerate(
                    range(0, len(value), BACKTEST_DETAIL_STORAGE_PAGE_SIZE),
                    start=1,
                )
            }
            descriptor: Dict[str, Any] = {
                "schema_version": "backtest_detail_section_ref.v2",
                "row_count": len(value),
                "page_size": BACKTEST_DETAIL_STORAGE_PAGE_SIZE,
                "page_refs": page_refs,
            }
            if field in BACKTEST_DETAIL_CURVE_FIELDS:
                sample_kind = f"backtest_detail.section.{field}.sample"
                if len(value) <= BACKTEST_DETAIL_STORAGE_PAGE_SIZE and page_refs:
                    descriptor["sample_ref"] = page_refs["1"]
                    descriptor["sample_kind"] = (
                        f"backtest_detail.section.{field}.page.1"
                    )
                else:
                    descriptor["sample_ref"] = self.put(
                        run_id,
                        sample_kind,
                        self._uniform_sample(value, BACKTEST_DETAIL_CURVE_POINT_LIMIT),
                    )
                    descriptor["sample_kind"] = sample_kind
            section_refs[field] = descriptor
        return {
            "schema_version": "backtest_detail_index.v2",
            "contract_id": "lo2cin4bt.backtest_detail_index.v2",
            "run_id": str(run_id),
            "backtest_id": str(payload.get("backtest_id") or ""),
            "payload": compact_payload,
            "shared_series_refs": refs,
            "section_refs": section_refs,
        }

    def materialize_backtest_detail(
        self, run_id: str, index: Dict[str, Any]
    ) -> Dict[str, Any]:
        schema_version = str(index.get("schema_version") or "")
        contract_id = str(index.get("contract_id") or "")
        if schema_version == "backtest_detail_index.v1":
            self._validate_index(
                run_id,
                index,
                schema_version=schema_version,
                contract_id=contract_id,
            )
        elif schema_version == "backtest_detail_index.v2":
            self._validate_index(
                run_id,
                index,
                schema_version=schema_version,
                contract_id="lo2cin4bt.backtest_detail_index.v2",
            )
        else:
            raise ValueError("backtest detail index schema is unsupported")
        payload = dict(index["payload"])
        refs = index.get("shared_series_refs")
        if not isinstance(refs, dict):
            raise ValueError("backtest detail shared series references are invalid")
        for field, ref in refs.items():
            if field not in {"ohlc_by_asset", "benchmark_series"}:
                raise ValueError(f"unsupported backtest detail shared field: {field}")
            payload[field] = self.load(
                run_id,
                ref,
                expected_kind=f"backtest_detail.{field}",
            )
        if schema_version == "backtest_detail_index.v2":
            for field, descriptor in self._detail_section_refs(index).items():
                payload[field] = self._materialize_detail_section_all(
                    run_id,
                    field,
                    descriptor,
                )
        return payload

    def materialize_backtest_detail_initial(
        self, run_id: str, index: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Read only the summary plus bounded initial detail sections."""

        self._validate_index(
            run_id,
            index,
            schema_version="backtest_detail_index.v2",
            contract_id="lo2cin4bt.backtest_detail_index.v2",
        )
        payload = dict(index["payload"])
        refs = self._detail_section_refs(index)
        for field, descriptor in refs.items():
            if field not in BACKTEST_DETAIL_INITIAL_SECTIONS:
                continue
            if field in BACKTEST_DETAIL_CURVE_FIELDS:
                sample_ref = descriptor.get("sample_ref")
                if not isinstance(sample_ref, dict):
                    raise ValueError(f"backtest detail curve sample is missing: {field}")
                payload[field] = self.load(
                    run_id,
                    sample_ref,
                    expected_kind=str(
                        descriptor.get("sample_kind")
                        or f"backtest_detail.section.{field}.sample"
                    ),
                )
            else:
                payload[field] = self._materialize_detail_section_page(
                    run_id, field, descriptor, page=1
                )[:BACKTEST_DETAIL_PAGE_SIZE]
        payload["data_delivery"] = self._detail_delivery_metadata(index, mode="initial")
        return payload

    def materialize_backtest_detail_section_page(
        self,
        run_id: str,
        index: Dict[str, Any],
        section: str,
        *,
        page: int,
        page_size: int,
    ) -> Dict[str, Any]:
        """Read one content-addressed detail section and return one page."""

        self._validate_index(
            run_id,
            index,
            schema_version="backtest_detail_index.v2",
            contract_id="lo2cin4bt.backtest_detail_index.v2",
        )
        descriptor = self._detail_section_refs(index).get(section)
        if descriptor is None:
            raise ValueError(f"backtest detail section is unavailable: {section}")
        row_count = int(descriptor.get("row_count") or 0)
        storage_page_size = int(descriptor.get("page_size") or 0)
        if storage_page_size <= 0 or storage_page_size > BACKTEST_DETAIL_STORAGE_PAGE_SIZE:
            raise ValueError(f"backtest detail section page size is invalid: {section}")
        start = (page - 1) * page_size
        end = start + page_size
        rows: list[Any] = []
        bounded_end = min(end, row_count)
        if start < bounded_end:
            first_storage_page = start // storage_page_size + 1
            last_storage_page = (bounded_end - 1) // storage_page_size + 1
            for storage_page in range(first_storage_page, last_storage_page + 1):
                value = self._materialize_detail_section_page(
                    run_id, section, descriptor, page=storage_page
                )
                storage_start = (storage_page - 1) * storage_page_size
                local_start = max(start - storage_start, 0)
                local_end = min(bounded_end - storage_start, len(value))
                rows.extend(value[local_start:local_end])
        return {
            "rows": rows,
            "total_rows": row_count,
            "page": page,
            "page_size": page_size,
            "total_pages": max(1, (row_count + page_size - 1) // page_size),
            "has_next": end < row_count,
        }

    @staticmethod
    def _detail_section_refs(index: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
        refs = index.get("section_refs")
        if not isinstance(refs, dict):
            raise ValueError("backtest detail section references are missing")
        result: Dict[str, Dict[str, Any]] = {}
        for field, descriptor in refs.items():
            if field not in BACKTEST_DETAIL_SECTION_FIELDS or not isinstance(descriptor, dict):
                raise ValueError(f"backtest detail section reference is invalid: {field}")
            if descriptor.get("schema_version") != "backtest_detail_section_ref.v2":
                raise ValueError(f"backtest detail section reference is legacy: {field}")
            if not isinstance(descriptor.get("page_refs"), dict):
                raise ValueError(f"backtest detail section pages are missing: {field}")
            result[str(field)] = descriptor
        return result

    def _materialize_detail_section_page(
        self,
        run_id: str,
        field: str,
        descriptor: Dict[str, Any],
        *,
        page: int,
    ) -> list[Any]:
        page_refs = descriptor.get("page_refs")
        if not isinstance(page_refs, dict):
            raise ValueError(f"backtest detail section pages are missing: {field}")
        ref = page_refs.get(str(page))
        if ref is None:
            return []
        value = self.load(
            run_id,
            ref,
            expected_kind=f"backtest_detail.section.{field}.page.{page}",
        )
        if not isinstance(value, list):
            raise ValueError(f"backtest detail section page is not a list: {field}")
        return value

    def _materialize_detail_section_all(
        self, run_id: str, field: str, descriptor: Dict[str, Any]
    ) -> list[Any]:
        page_refs = descriptor.get("page_refs")
        if not isinstance(page_refs, dict):
            raise ValueError(f"backtest detail section pages are missing: {field}")
        values: list[Any] = []
        for page in sorted(page_refs, key=lambda value: int(value)):
            values.extend(
                self._materialize_detail_section_page(
                    run_id, field, descriptor, page=int(page)
                )
            )
        return values

    @staticmethod
    def _detail_delivery_metadata(index: Dict[str, Any], *, mode: str) -> Dict[str, Any]:
        refs = index.get("section_refs") if isinstance(index.get("section_refs"), dict) else {}
        sections = {
            field: {
                "total_rows": int(descriptor.get("row_count") or 0),
                "mode": "downsampled" if field in BACKTEST_DETAIL_CURVE_FIELDS else "page",
                "page_size": BACKTEST_DETAIL_PAGE_SIZE,
                "raw_data_available": True,
            }
            for field, descriptor in refs.items()
            if isinstance(descriptor, dict)
        }
        return {
            "schema_version": METRICS_RESPONSE_BUDGET_SCHEMA_VERSION,
            "mode": mode,
            "curve_point_limit": BACKTEST_DETAIL_CURVE_POINT_LIMIT,
            "row_page_size": BACKTEST_DETAIL_PAGE_SIZE,
            "sections": sections,
            "raw_data_available": True,
            "section_endpoint": "/sections/{section}",
            "raw_download": "export.csv",
        }

    @staticmethod
    def _uniform_sample(values: list[Any], limit: int) -> list[Any]:
        if len(values) <= limit:
            return list(values)
        return [values[round(index * (len(values) - 1) / (limit - 1))] for index in range(limit)]

    def _compact_series_payload(
        self,
        run_id: str,
        payload: Dict[str, Any],
        *,
        schema_version: str,
        contract_id: str,
    ) -> Dict[str, Any]:
        series = payload.get("series")
        if not isinstance(series, list):
            raise ValueError("series payload must contain a series list")
        compact_payload = dict(payload)
        compact_payload.pop("series", None)
        return {
            "schema_version": schema_version,
            "contract_id": contract_id,
            "run_id": str(run_id),
            "payload": compact_payload,
            "series": [self._compact_one_series(run_id, item) for item in series],
        }

    def _materialize_series_payload(
        self,
        run_id: str,
        index: Dict[str, Any],
        *,
        schema_version: str,
        contract_id: str,
    ) -> Dict[str, Any]:
        self._validate_index(
            run_id,
            index,
            schema_version=schema_version,
            contract_id=contract_id,
        )
        series = index.get("series")
        if not isinstance(series, list):
            raise ValueError("series index must contain a series list")
        payload = dict(index["payload"])
        payload["series"] = [
            self._materialize_one_series(run_id, item) for item in series
        ]
        return payload

    def _compact_one_series(self, run_id: str, item: Any) -> Any:
        if item is None:
            return None
        if (
            not isinstance(item, dict)
            or not isinstance(item.get("x"), list)
            or not isinstance(item.get("y"), list)
        ):
            raise ValueError("chart series must contain x and y lists")
        compact = {key: value for key, value in item.items() if key not in {"x", "y"}}
        compact["data_ref"] = self.put(
            run_id,
            "chart_xy",
            {"x": item["x"], "y": item["y"]},
        )
        return compact

    def _materialize_one_series(self, run_id: str, item: Any) -> Any:
        if item is None:
            return None
        if not isinstance(item, dict):
            raise ValueError("chart series index item is invalid")
        ref = item.get("data_ref")
        if not isinstance(ref, dict):
            raise ValueError("chart series data reference is invalid")
        data = self.load(run_id, ref, expected_kind="chart_xy")
        if (
            not isinstance(data, dict)
            or not isinstance(data.get("x"), list)
            or not isinstance(data.get("y"), list)
        ):
            raise ValueError("shared chart series data is invalid")
        materialized = {key: value for key, value in item.items() if key != "data_ref"}
        materialized.update(data)
        return materialized

    @staticmethod
    def _series_metadata(item: Any) -> Any:
        if item is None:
            return None
        if not isinstance(item, dict):
            raise ValueError("chart series index item is invalid")
        metadata = {
            key: value
            for key, value in item.items()
            if key not in {"data_ref", "x", "y"}
        }
        metadata.setdefault("backtest_id", metadata.get("series_id"))
        return metadata

    def _bounded_series(
        self, run_id: str, item: Dict[str, Any], point_limit: int
    ) -> Dict[str, Any]:
        materialized = self._materialize_one_series(run_id, item)
        x_values = materialized.get("x", [])
        y_values = materialized.get("y", [])
        if len(x_values) <= point_limit:
            return {**materialized, "sampling": {
                "mode": "full", "original_points": len(x_values),
                "returned_points": len(x_values),
            }}
        indices = [
            round(index * (len(x_values) - 1) / (point_limit - 1))
            for index in range(point_limit)
        ]
        return {
            **{key: value for key, value in materialized.items() if key not in {"x", "y"}},
            "x": [x_values[index] for index in indices],
            "y": [y_values[index] for index in indices],
            "sampling": {
                "mode": "uniform_with_terminal_point",
                "original_points": len(x_values),
                "returned_points": len(indices),
            },
        }

    @staticmethod
    def _validate_index(
        run_id: str,
        index: Dict[str, Any],
        *,
        schema_version: str,
        contract_id: str,
    ) -> None:
        if not isinstance(index, dict):
            raise ValueError("shared series index must be an object")
        if (
            index.get("schema_version") != schema_version
            or index.get("contract_id") != contract_id
            or index.get("run_id") != str(run_id)
            or not isinstance(index.get("payload"), dict)
        ):
            raise ValueError("shared series index contract is invalid")

    def _path(self, run_id: str, content_hash: str) -> Path:
        if not _CONTENT_HASH.fullmatch(content_hash):
            raise ValueError("shared series content hash is invalid")
        return self._io_path(
            self.registry.resolve_run_paths(run_id)["shared_series_dir"]
            / f"{content_hash}.json"
        )

    @staticmethod
    def _io_path(path: Path) -> Path:
        """Use Windows long-path I/O without shortening content identities."""
        if os.name != "nt":
            return path
        text = os.path.abspath(path)
        if not text.startswith("\\\\?\\"):
            text = "\\\\?\\UNC\\" + text[2:] if text.startswith("\\\\") else "\\\\?\\" + text
        return Path(text)

    @staticmethod
    def read_json(path: Path) -> Dict[str, Any]:
        try:
            payload = json.loads(SharedChartSeriesStore._io_path(path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise FileNotFoundError(
                f"shared chart payload is unavailable: {path}"
            ) from exc
        if not isinstance(payload, dict):
            raise ValueError("shared chart payload must be an object")
        return payload

    @staticmethod
    def write_json(path: Path, payload: Dict[str, Any]) -> None:
        path = SharedChartSeriesStore._io_path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        encoded = json.dumps(
            payload,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        SharedChartSeriesStore._atomic_write(path, encoded)

    @staticmethod
    def _atomic_write(path: Path, content: bytes) -> None:
        path = SharedChartSeriesStore._io_path(path)
        # mkstemp uses exclusive creation; the name does not grow with the target.
        descriptor, name = tempfile.mkstemp(prefix=".s-", suffix=".tmp", dir=path.parent)
        temporary = Path(name)
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(content)
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)

    @staticmethod
    def _canonical_bytes(value: Any) -> bytes:
        return json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
