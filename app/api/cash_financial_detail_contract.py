"""Bounded cash financial detail contract over committed F6 artifacts."""

from __future__ import annotations

import base64
import hashlib
import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from app.runtime.result_package import ResultPackageError
from utils.filename_utils import artifact_run_id_from_canonical_id
from runtime_contracts.windows_path_io import io_path, read_bytes as io_read_bytes


class CashFinancialDetailError(ValueError):
    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code


class CashFinancialDetailContractService:
    DEFAULT_PAGE_SIZE = 50
    MAX_PAGE_SIZE = 200
    ARTIFACT_TYPE = "cash_financial_events.v1"
    SCHEMA_VERSION = "cash_financial_events.v1"
    CONTRACT_SCHEMA = "cash_financial_detail.v1"
    CONTRACT_ID = "lo2cin4bt.cash_financial_detail.v1"
    LINEAGE_SCHEMA = "cash_fill_lineage.v1"
    LINEAGE_COLUMNS = (
        "fill_id",
        "execution_source_row_id",
        "destination_row_id",
        "prior_capacity_source_row_id",
        "prior_capacity_source_identity",
    )
    SECTION = "cash_financial_events"
    REQUIRED_COLUMNS = (
        "stable_event_id",
        "event_order",
        "fill_id",
        "event_kind",
        "effective_time_decimal",
        "sequence_decimal",
        "canonical_payload",
    )
    EXACT_DECIMAL_SUFFIXES = ("_decimal", "_atoms")
    FAMILY_NAMES = ("orders", "fills", "marks", "borrow_fees")

    def __init__(self, registry: Any):
        self.registry = registry

    def load_page(
        self,
        run_id: str,
        candidate_id: str,
        *,
        cursor: str | None = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> dict[str, Any]:
        self._validate_page_size(page_size)
        package = self.registry.result_packages
        try:
            record, path = package.require_candidate_artifact(
                run_id, candidate_id, (self.ARTIFACT_TYPE,)
            )
        except Exception as exc:
            if cursor is not None:
                raise CashFinancialDetailError(
                    "cursor_identity_mismatch",
                    "cursor is not valid for this candidate or run",
                ) from exc
            if isinstance(exc, ResultPackageError) and exc.code == "artifact_locator":
                return self._no_trade_page(run_id, candidate_id, page_size)
            raise CashFinancialDetailError(
                "detail_unavailable", "cash financial artifact is not committed"
            ) from exc

        if record.get("artifact_type") != self.ARTIFACT_TYPE:
            raise CashFinancialDetailError(
                "artifact_schema", "cash financial artifact type is not supported"
            )
        try:
            verified = package.verify_artifact_path(run_id, path)
        except Exception as exc:
            raise CashFinancialDetailError(
                "artifact_invalid",
                "committed cash financial artifact failed verification",
            ) from exc
        artifact_hash = str(
            verified.get("content_hash") or record.get("content_hash") or ""
        )
        if not artifact_hash:
            raise CashFinancialDetailError(
                "artifact_identity", "committed cash artifact has no content hash"
            )
        if record.get("schema_version") != self.SCHEMA_VERSION:
            if record.get("legacy") or record.get("detail_mode") == "legacy":
                return self._legacy_payload(run_id, candidate_id, record, artifact_hash)
            raise CashFinancialDetailError(
                "artifact_schema", "cash financial artifact schema is not supported"
            )
        if Path(path).suffix.lower() != ".parquet":
            raise CashFinancialDetailError(
                "artifact_schema", "cash financial detail requires a Parquet artifact"
            )

        if record.get("detail_available") is False:
            if cursor is not None:
                raise CashFinancialDetailError(
                    "cursor_invalid", "summary-only detail has no cursor"
                )
            return self._summary_payload(run_id, candidate_id, record, artifact_hash)

        after_order = self._decode_cursor(
            cursor,
            run_id=run_id,
            candidate_id=candidate_id,
            page_size=page_size,
            artifact_hash=artifact_hash,
        )
        parquet_file = pq.ParquetFile(io_path(path))
        names = set(parquet_file.schema_arrow.names)
        missing = [column for column in self.REQUIRED_COLUMNS if column not in names]
        if missing:
            raise CashFinancialDetailError(
                "artifact_schema",
                f"cash financial artifact is missing columns: {missing}",
            )
        metadata_rows = int(parquet_file.metadata.num_rows)
        expected_rows = record.get("row_count")
        if expected_rows is not None and int(expected_rows) != metadata_rows:
            raise CashFinancialDetailError(
                "artifact_row_count", "cash financial artifact row count changed"
            )

        page_rows = {family: [] for family in self.FAMILY_NAMES}
        family_counts = {family: 0 for family in self.FAMILY_NAMES}
        family_page_counts = {family: 0 for family in self.FAMILY_NAMES}
        page_event_count = 0
        has_next = False
        last_served_order: int | None = None
        expected_order: int | None = None
        all_fill_ids: set[str] = set()

        for row_group in range(parquet_file.num_row_groups):
            table = parquet_file.read_row_group(
                row_group, columns=list(self.REQUIRED_COLUMNS)
            )
            for row in table.to_pylist():
                event_order = self._positive_int(row.get("event_order"), "event_order")
                if expected_order is None:
                    expected_order = event_order
                elif event_order != expected_order:
                    raise CashFinancialDetailError(
                        "artifact_order",
                        f"event_order is not contiguous: expected {expected_order}, got {event_order}",
                    )
                expected_order = event_order + 1
                base, payload = self._validated_row(row)
                family = self._family_for_row(base, payload)
                if family is not None:
                    family_counts[family] += 1
                    if family == "fills":
                        fill_id = str(
                            payload.get("fill_id") or base.get("fill_id") or ""
                        )
                        if not fill_id or fill_id in all_fill_ids:
                            raise CashFinancialDetailError(
                                "artifact_identity",
                                "fill IDs must be present and unique",
                            )
                        all_fill_ids.add(fill_id)
                self._exact_payload_fields(payload)
                if event_order <= after_order:
                    continue
                if page_event_count < page_size:
                    page_event_count += 1
                    if family is not None:
                        page_rows[family].append(base)
                        page_rows[family][-1].update(
                            self._exact_payload_fields(payload)
                        )
                        family_page_counts[family] += 1
                    last_served_order = event_order
                else:
                    has_next = True
        lineage = self._load_lineage(
            financial_path=Path(path),
            run_id=run_id,
            candidate_id=candidate_id,
            financial_hash=artifact_hash,
            expected_fill_ids=all_fill_ids,
            page_rows=page_rows,
        )
        next_cursor = None
        if has_next and last_served_order is not None:
            next_cursor = self._encode_cursor(
                run_id=run_id,
                candidate_id=candidate_id,
                page_size=page_size,
                artifact_hash=artifact_hash,
                after_event_order=last_served_order,
            )

        family_availability = {}
        for family in self.FAMILY_NAMES:
            if family_counts[family]:
                family_availability[family] = {
                    "available": True,
                    "reason": None,
                    "count": str(family_counts[family]),
                }
            else:
                family_availability[family] = {
                    "available": False,
                    "reason": f"no_verified_{family}_records",
                    "count": "0",
                }

        return {
            "schema_version": self.CONTRACT_SCHEMA,
            "contract_id": self.CONTRACT_ID,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "section": self.SECTION,
            "detail_availability": "full",
            "unavailable_reason": None,
            "family_availability": family_availability,
            "retention": {
                "mode": "full",
                "event_count": str(metadata_rows),
                "order_count": str(family_counts["orders"]),
                "fill_count": str(family_counts["fills"]),
                "mark_count": str(family_counts["marks"]),
                "financial_digest": record.get("financial_digest"),
                "artifact": self._artifact_locator(record, artifact_hash),
            },
            "rows": page_rows,
            "lineage": lineage,
            "pagination": {
                "cursor": cursor,
                "next_cursor": next_cursor,
                "page_size": page_size,
                "has_next": has_next,
                "stable_order": "committed_event_order",
            },
        }

    def load_projection_page(
        self,
        run_id: str,
        candidate_id: str,
        *,
        family: str,
        offset: int = 0,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> dict[str, Any]:
        """Read the native keyed display projection; never derive orders/cycles from fills."""
        self._validate_page_size(page_size)
        if (
            family not in {"orders", "fills", "trade_cycles"}
            or isinstance(offset, bool)
            or not isinstance(offset, int)
            or offset < 0
        ):
            raise CashFinancialDetailError(
                "projection_page", "invalid native projection family/offset"
            )
        package = self.registry.result_packages
        try:
            record, path = package.require_candidate_artifact(
                run_id, candidate_id, ("cash_execution_projection.v1",)
            )
        except ResultPackageError as exc:
            if exc.code == "artifact_locator":
                return dict(
                    available=False,
                    reason="original_reducer_projection_unavailable",
                    rows=[],
                )
            raise
        try:
            verified = package.verify_artifact_path(run_id, path)
            _, manifest_path = package.require_candidate_artifact(
                run_id, candidate_id, ("cash_execution_projection_manifest.v1",)
            )
            package.verify_artifact_path(run_id, manifest_path)
            financial_record, financial_path = package.require_candidate_artifact(
                run_id, candidate_id, (self.ARTIFACT_TYPE,)
            )
            financial = package.verify_artifact_path(run_id, financial_path)
            manifest = json.loads(io_read_bytes(manifest_path))
            table = pq.ParquetFile(io_path(path))
            expected = {
                "Backtest_id",
                "record_order",
                "record_kind",
                "event_id",
                "order_id",
                "fill_id",
                "cycle_id",
                "projection_json",
            }
            if (
                set(table.schema_arrow.names) != expected
                or manifest.get("schema_version") != "cash_execution_projection.v1"
                or manifest.get("run_id")
                != artifact_run_id_from_canonical_id(candidate_id)
                or manifest.get("candidate_id") != candidate_id
                or manifest.get("artifact_file_sha256")
                != str(verified["content_hash"]).removeprefix("sha256:")
                or manifest.get("financial_artifact_sha256")
                != str(financial["content_hash"]).removeprefix("sha256:")
                or manifest.get("row_count") != table.metadata.num_rows
                or record.get("row_count") != table.metadata.num_rows
            ):
                raise ValueError("native projection binding differs")
            kinds = {
                "orders": {"order"},
                "fills": {"fill"},
                "trade_cycles": {"completed_cycle", "open_cycle"},
            }[family]
            rows = []
            count = 0
            previous = 0
            for batch in table.iter_batches(batch_size=self.MAX_PAGE_SIZE):
                for row in batch.to_pylist():
                    if (
                        row["Backtest_id"] != candidate_id
                        or row["record_order"] != previous + 1
                    ):
                        raise ValueError("native projection identity/order differs")
                    previous += 1
                    payload = json.loads(row["projection_json"])
                    if row["record_kind"] in kinds:
                        if offset <= count < offset + page_size:
                            rows.append(
                                dict(
                                    record_kind=row["record_kind"],
                                    record_order=row["record_order"],
                                    **payload,
                                )
                            )
                        count += 1
            return dict(
                available=True,
                family=family,
                rows=rows,
                trade_summary=manifest["trade_summary"],
                pagination=dict(
                    offset=offset,
                    page_size=page_size,
                    row_count=count,
                    has_next=offset + len(rows) < count,
                ),
                source=dict(
                    artifact_hash=verified["content_hash"],
                    financial_hash=financial["content_hash"],
                ),
            )
        except (ValueError, KeyError, OSError, TypeError) as exc:
            raise CashFinancialDetailError(
                "projection_invalid", "committed native projection failed verification"
            ) from exc

    def _no_trade_page(
        self, run_id: str, candidate_id: str, page_size: int
    ) -> dict[str, Any]:
        # Only a committed runtime attestation can distinguish no trading from missing files.
        from .cash_valuation_detail_contract import CashValuationDetailContractService

        valuation = CashValuationDetailContractService(self.registry).load_page(
            run_id,
            candidate_id,
            page_size=1,
        )
        proof = valuation.get("no_trade_attestation")
        if proof is None:
            raise CashFinancialDetailError(
                "detail_unavailable",
                "missing financial events have no verified no-trade proof",
            )
        return {
            "schema_version": self.CONTRACT_SCHEMA,
            "contract_id": self.CONTRACT_ID,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "section": self.SECTION,
            "status": "no_trade",
            "reason": proof["reason"],
            "detail_availability": "full",
            "unavailable_reason": None,
            "family_availability": {
                family: {"available": False, "reason": "no_entry_signal", "count": "0"}
                for family in self.FAMILY_NAMES
            },
            "retention": {
                "mode": "full",
                "event_count": "0",
                "order_count": "0",
                "fill_count": "0",
                "mark_count": "0",
                "financial_digest": None,
                "artifact": {
                    "schema": None,
                    "relative_path": None,
                    "sha256": None,
                    "row_count": None,
                    "byte_count": None,
                },
            },
            "rows": {family: [] for family in self.FAMILY_NAMES},
            "lineage": {
                "schema_version": None,
                "availability": "unavailable",
                "reason": "no_entry_signal",
            },
            "pagination": {
                "cursor": None,
                "next_cursor": None,
                "page_size": page_size,
                "has_next": False,
                "stable_order": "committed_event_order",
            },
        }

    @classmethod
    def _load_lineage(
        cls,
        *,
        financial_path: Path,
        run_id: str,
        candidate_id: str,
        financial_hash: str,
        expected_fill_ids: set[str],
        page_rows: dict[str, list[dict[str, Any]]],
    ) -> dict[str, Any]:
        root = Path(io_path(financial_path)).parent
        manifest_path = root / "cash_fill_lineage.v1.manifest.json"
        lineage_path = root / "cash_fill_lineage.v1.parquet"
        if not manifest_path.is_file() and not lineage_path.exists():
            return {
                "schema_version": None,
                "availability": "unavailable",
                "reason": "no_lineage_sidecar",
            }
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise CashFinancialDetailError(
                "lineage_manifest_invalid", "cash lineage manifest is unreadable"
            ) from exc
        if (
            not isinstance(manifest, Mapping)
            or manifest.get("schema_version") != cls.LINEAGE_SCHEMA
            or manifest.get("run_id") != artifact_run_id_from_canonical_id(candidate_id)
            or manifest.get("candidate_id") != candidate_id
        ):
            raise CashFinancialDetailError(
                "lineage_identity", "cash lineage manifest identity is invalid"
            )
        if manifest.get("financial_artifact_sha256") != financial_hash.removeprefix(
            "sha256:"
        ):
            raise CashFinancialDetailError(
                "lineage_identity",
                "cash lineage is not bound to this financial artifact",
            )
        if not lineage_path.is_file():
            raise CashFinancialDetailError(
                "lineage_artifact_missing", "cash lineage sidecar is missing"
            )
        actual_lineage_hash = hashlib.sha256(lineage_path.read_bytes()).hexdigest()
        if manifest.get("artifact_file_sha256") != actual_lineage_hash:
            raise CashFinancialDetailError(
                "lineage_artifact_invalid", "cash lineage sidecar hash does not match"
            )
        try:
            parquet_file = pq.ParquetFile(io_path(lineage_path))
            names = set(parquet_file.schema_arrow.names)
            missing = [name for name in cls.LINEAGE_COLUMNS if name not in names]
            if missing:
                raise CashFinancialDetailError(
                    "lineage_schema",
                    f"cash lineage sidecar is missing columns: {missing}",
                )
            actual_count = int(parquet_file.metadata.num_rows)
            if int(
                manifest.get("row_count", -1)
            ) != actual_count or actual_count != len(expected_fill_ids):
                raise CashFinancialDetailError(
                    "lineage_row_count", "cash lineage rows do not cover every fill"
                )
            lineage_by_fill: dict[str, dict[str, str]] = {}
            for batch in parquet_file.iter_batches(columns=list(cls.LINEAGE_COLUMNS)):
                for row in batch.to_pylist():
                    fill_id = row.get("fill_id")
                    values = {key: row.get(key) for key in cls.LINEAGE_COLUMNS[1:]}
                    if (
                        not isinstance(fill_id, str)
                        or not fill_id
                        or fill_id in lineage_by_fill
                        or fill_id not in expected_fill_ids
                        or any(
                            not isinstance(value, str) or not value
                            for value in values.values()
                        )
                    ):
                        raise CashFinancialDetailError(
                            "lineage_identity",
                            "cash lineage fill IDs or row identities are invalid",
                        )
                    lineage_by_fill[fill_id] = values
        except CashFinancialDetailError:
            raise
        except Exception as exc:
            raise CashFinancialDetailError(
                "lineage_artifact_invalid", "cash lineage Parquet is unreadable"
            ) from exc
        if set(lineage_by_fill) != expected_fill_ids:
            raise CashFinancialDetailError(
                "lineage_identity", "cash lineage fill IDs do not match financial fills"
            )
        for fill in page_rows["fills"]:
            fill_id = str(fill.get("fill_id") or "")
            fill.update(lineage_by_fill[fill_id])
        return {
            "schema_version": cls.LINEAGE_SCHEMA,
            "availability": "full",
            "reason": None,
            "row_count": str(len(lineage_by_fill)),
        }

    def load_section(
        self,
        run_id: str,
        candidate_id: str,
        *,
        cursor: str | None = None,
        page_size: int = DEFAULT_PAGE_SIZE,
    ) -> dict[str, Any]:
        return self.load_page(run_id, candidate_id, cursor=cursor, page_size=page_size)

    @classmethod
    def _validate_page_size(cls, page_size: int) -> None:
        if isinstance(page_size, bool) or not isinstance(page_size, int):
            raise CashFinancialDetailError(
                "page_size_invalid", "page_size must be an integer"
            )
        if page_size < 1 or page_size > cls.MAX_PAGE_SIZE:
            raise CashFinancialDetailError(
                "page_size_exceeded",
                f"cash financial detail page_size must be between 1 and {cls.MAX_PAGE_SIZE}",
            )

    @staticmethod
    def _positive_int(value: Any, field: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int) or value < 1:
            raise CashFinancialDetailError(
                "artifact_schema", f"{field} must be a positive integer"
            )
        return value

    def _validated_row(
        self, row: Mapping[str, Any]
    ) -> tuple[dict[str, Any], Mapping[str, Any]]:
        stable_event_id = row.get("stable_event_id")
        event_kind = row.get("event_kind")
        sequence = row.get("sequence_decimal")
        effective_time = row.get("effective_time_decimal")
        canonical_payload = row.get("canonical_payload")
        if not all(
            isinstance(value, str) and value
            for value in (stable_event_id, event_kind, sequence, effective_time)
        ):
            raise CashFinancialDetailError(
                "artifact_schema", "cash event identity fields must be strings"
            )
        if not isinstance(canonical_payload, str):
            raise CashFinancialDetailError(
                "payload_invalid", "canonical_payload must be UTF-8 text"
            )
        try:
            payload = json.loads(canonical_payload)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise CashFinancialDetailError(
                "payload_invalid", str(stable_event_id)
            ) from exc
        if not isinstance(payload, Mapping):
            raise CashFinancialDetailError("payload_invalid", str(stable_event_id))
        if payload.get("event_id") not in (None, stable_event_id):
            raise CashFinancialDetailError("payload_identity", str(stable_event_id))
        if payload.get("event_kind") not in (None, event_kind):
            raise CashFinancialDetailError("payload_identity", str(stable_event_id))
        if payload.get("sequence_decimal") not in (None, sequence):
            raise CashFinancialDetailError("payload_identity", str(stable_event_id))
        return (
            {
                "stable_event_id": stable_event_id,
                "event_order": row["event_order"],
                "fill_id": row.get("fill_id"),
                "event_kind": event_kind,
                "effective_time_decimal": effective_time,
                "sequence_decimal": sequence,
                "canonical_payload": canonical_payload,
            },
            payload,
        )

    def _family_for_row(
        self, row: Mapping[str, Any], payload: Mapping[str, Any]
    ) -> str | None:
        kind = str(row["event_kind"]).casefold()
        if kind == "stock_borrow_fee":
            return "borrow_fees"
        if kind in {"fill", "filled", "partial_fill"}:
            fill_id = payload.get("fill_id") or row.get("fill_id")
            return "fills" if isinstance(fill_id, str) and fill_id else None
        if kind in {"order", "submitted_order", "accepted_order"}:
            return "orders"
        if kind in {"mark", "valuation", "valuation_mark"}:
            price = payload.get("price_decimal") or payload.get("mark_price_decimal")
            return "marks" if isinstance(price, str) and price else None
        return None

    def _exact_payload_fields(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in payload.items():
            if key == "side":
                if value == "":
                    continue  # Marks and older records carry an empty side.
                if value not in ("Buy", "Sell"):
                    raise CashFinancialDetailError(
                        "financial_field_invalid", "unknown order side"
                    )
                result[key] = value
            elif key.endswith(self.EXACT_DECIMAL_SUFFIXES):
                if not isinstance(value, str):
                    raise CashFinancialDetailError(
                        "financial_field_invalid", f"{key} must remain a decimal string"
                    )
                result[key] = value
            elif key in {"currency", "order_id", "fill_id", "mark_id"}:
                if value is not None and not isinstance(value, str):
                    raise CashFinancialDetailError(
                        "financial_field_invalid", f"{key} must remain a string"
                    )
                result[key] = value
        return result

    @staticmethod
    def _artifact_locator(
        record: Mapping[str, Any], artifact_hash: str
    ) -> dict[str, Any]:
        return {
            "schema": record.get("schema_version"),
            "relative_path": record.get("relative_path"),
            "sha256": artifact_hash,
            "row_count": record.get("row_count"),
            "byte_count": record.get("size_bytes"),
        }

    def _summary_payload(
        self,
        run_id: str,
        candidate_id: str,
        record: Mapping[str, Any],
        artifact_hash: str,
    ) -> dict[str, Any]:
        family_availability = {
            family: {
                "available": False,
                "reason": "detail_not_retained",
                "count": None,
            }
            for family in self.FAMILY_NAMES
        }
        return {
            "schema_version": self.CONTRACT_SCHEMA,
            "contract_id": self.CONTRACT_ID,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "section": self.SECTION,
            "detail_availability": "summary",
            "unavailable_reason": "detail_not_retained",
            "family_availability": family_availability,
            "retention": {
                "mode": "summary",
                "event_count": str(record.get("row_count", "0")),
                "order_count": None,
                "fill_count": None,
                "mark_count": None,
                "financial_digest": record.get("financial_digest"),
                "artifact": self._artifact_locator(record, artifact_hash),
            },
            "rows": {family: [] for family in self.FAMILY_NAMES},
            "pagination": {
                "cursor": None,
                "next_cursor": None,
                "page_size": self.DEFAULT_PAGE_SIZE,
                "has_next": False,
                "stable_order": "committed_event_order",
            },
        }

    def _legacy_payload(
        self,
        run_id: str,
        candidate_id: str,
        record: Mapping[str, Any],
        artifact_hash: str,
    ) -> dict[str, Any]:
        return {
            "schema_version": self.CONTRACT_SCHEMA,
            "contract_id": self.CONTRACT_ID,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "section": self.SECTION,
            "detail_availability": "legacy",
            "unavailable_reason": "legacy_artifact_schema",
            "family_availability": {
                family: {
                    "available": False,
                    "reason": "legacy_artifact_schema",
                    "count": None,
                }
                for family in self.FAMILY_NAMES
            },
            "retention": {
                "mode": "legacy",
                "event_count": str(record.get("row_count", "0")),
                "order_count": None,
                "fill_count": None,
                "mark_count": None,
                "financial_digest": record.get("financial_digest"),
                "artifact": self._artifact_locator(record, artifact_hash),
            },
            "rows": {family: [] for family in self.FAMILY_NAMES},
            "pagination": {
                "cursor": None,
                "next_cursor": None,
                "page_size": self.DEFAULT_PAGE_SIZE,
                "has_next": False,
                "stable_order": "committed_event_order",
            },
        }

    def _encode_cursor(
        self,
        *,
        run_id: str,
        candidate_id: str,
        page_size: int,
        artifact_hash: str,
        after_event_order: int,
    ) -> str:
        identity = {
            "version": 1,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "section": self.SECTION,
            "schema": self.SCHEMA_VERSION,
            "artifact_hash": artifact_hash,
            "page_size": page_size,
            "after_event_order": after_event_order,
        }
        body = dict(identity)
        body["binding_digest"] = self._binding_digest(identity)
        raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")

    def _decode_cursor(
        self,
        cursor: str | None,
        *,
        run_id: str,
        candidate_id: str,
        page_size: int,
        artifact_hash: str,
    ) -> int:
        if cursor is None:
            return 0
        try:
            padded = cursor + "=" * (-len(cursor) % 4)
            body = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        except (ValueError, UnicodeError, json.JSONDecodeError) as exc:
            raise CashFinancialDetailError(
                "cursor_invalid", "cursor is not valid"
            ) from exc
        if not isinstance(body, dict):
            raise CashFinancialDetailError("cursor_invalid", "cursor is not an object")
        expected_keys = {
            "version",
            "run_id",
            "candidate_id",
            "section",
            "schema",
            "artifact_hash",
            "page_size",
            "after_event_order",
            "binding_digest",
        }
        if set(body) != expected_keys:
            raise CashFinancialDetailError(
                "cursor_invalid", "cursor fields are invalid"
            )
        identity = {key: body[key] for key in expected_keys if key != "binding_digest"}
        expected = {
            "version": 1,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "section": self.SECTION,
            "schema": self.SCHEMA_VERSION,
            "artifact_hash": artifact_hash,
            "page_size": page_size,
        }
        for key, value in expected.items():
            if identity.get(key) != value:
                raise CashFinancialDetailError("cursor_identity_mismatch", key)
        if body.get("binding_digest") != self._binding_digest(identity):
            raise CashFinancialDetailError(
                "cursor_invalid", "cursor binding digest mismatch"
            )
        after_order = identity.get("after_event_order")
        if (
            isinstance(after_order, bool)
            or not isinstance(after_order, int)
            or after_order < 0
        ):
            raise CashFinancialDetailError(
                "cursor_invalid", "cursor event order is invalid"
            )
        return after_order

    @staticmethod
    def _binding_digest(identity: Mapping[str, Any]) -> str:
        encoded = json.dumps(
            identity, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()
