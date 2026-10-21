"""Read-only cash valuation pages backed only by committed result artifacts."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from app.runtime.result_package import ResultPackageError
from runtime_contracts.windows_path_io import (
    io_path,
    read_bytes as io_read_bytes,
    read_text as io_read_text,
)
from utils.filename_utils import artifact_run_id_from_canonical_id

from .cash_financial_detail_contract import CashFinancialDetailError


class CashValuationDetailError(CashFinancialDetailError):
    """Typed errors for the candidate-scoped valuation detail contract."""


class CashValuationDetailContractService:
    DEFAULT_PAGE_SIZE = 50
    MAX_PAGE_SIZE = 200
    SECTION = "cash_valuation"
    CONTRACT_SCHEMA = "cash_valuation_detail.v1"
    CONTRACT_ID = "lo2cin4bt.cash_valuation_detail.v1"
    SUMMARY_ARTIFACT = "cash_valuation_result.v1"
    SUMMARY_MANIFEST_ARTIFACT = "cash_valuation_result_manifest.v1"
    SERIES_ARTIFACT = "cash_valuation_series.v1"
    SERIES_MANIFEST_ARTIFACT = "cash_valuation_series_manifest.v1"
    SERIES_SCHEMA = "cash_valuation_series.v1"
    SERIES_MANIFEST_SCHEMA = "cash_valuation_series_manifest.v1"
    SUMMARY_SCHEMA = "cash_valuation_result.v1"
    SUMMARY_MANIFEST_SCHEMA = "cash_valuation_result_manifest.v1"
    REQUIRED_COLUMNS = (
        "stable_mark_event_id",
        "source_row_id",
        "source_identity",
        "event_time_ns",
        "available_time_ns",
        "sequence_decimal",
        "mark_price_atoms",
        "cash_atoms",
        "position_quantity_atoms",
        "position_basis_atoms",
        "entry_fee_pool_atoms",
        "market_value_atoms",
        "unrealized_atoms",
        "nav_atoms",
        "currency",
        "currency_source_identity",
        "price_scale",
        "price_basis",
        "corporate_action_status",
    )
    ATOM_COLUMNS = (
        "mark_price_atoms",
        "cash_atoms",
        "position_quantity_atoms",
        "position_basis_atoms",
        "entry_fee_pool_atoms",
        "market_value_atoms",
        "unrealized_atoms",
        "nav_atoms",
    )
    IDENTITY_FIELDS = (
        "candidate_id",
        "request_id",
        "request_hash",
        "source_bundle_id",
        "source_content_hash",
        "currency",
        "valuation_model_id",
        "nav_status",
        "series_complete",
        "expected_mark_count",
        "observed_mark_count",
        "window_start",
        "window_end",
        "final_nav_atoms",
        "unavailable_reason",
        "terminal_liquidation",
        "performance_claims",
        "total_return_status",
    )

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
        summary_record, summary_path = self._require_artifact(
            package, run_id, candidate_id, self.SUMMARY_ARTIFACT, cursor
        )
        summary_manifest_record, summary_manifest_path = self._require_artifact(
            package, run_id, candidate_id, self.SUMMARY_MANIFEST_ARTIFACT, cursor
        )
        series_record, series_path = self._require_artifact(
            package, run_id, candidate_id, self.SERIES_ARTIFACT, cursor
        )
        series_manifest_record, series_manifest_path = self._require_artifact(
            package, run_id, candidate_id, self.SERIES_MANIFEST_ARTIFACT, cursor
        )

        summary_hash = self._verify_record(
            package, run_id, summary_record, summary_path,
            artifact_type=self.SUMMARY_ARTIFACT,
            schema_version=self.SUMMARY_SCHEMA,
            suffix=".json",
            candidate_id=candidate_id,
        )
        self._verify_record(
            package, run_id, summary_manifest_record, summary_manifest_path,
            artifact_type=self.SUMMARY_MANIFEST_ARTIFACT,
            schema_version=self.SUMMARY_MANIFEST_SCHEMA,
            suffix=".json",
            candidate_id=candidate_id,
        )
        series_hash = self._verify_record(
            package, run_id, series_record, series_path,
            artifact_type=self.SERIES_ARTIFACT,
            schema_version=self.SERIES_SCHEMA,
            suffix=".parquet",
            candidate_id=candidate_id,
        )
        series_manifest_hash = self._verify_record(
            package, run_id, series_manifest_record, series_manifest_path,
            artifact_type=self.SERIES_MANIFEST_ARTIFACT,
            schema_version=self.SERIES_MANIFEST_SCHEMA,
            suffix=".json",
            candidate_id=candidate_id,
        )

        summary = self._read_json(summary_path, "summary")
        summary_manifest = self._read_json(summary_manifest_path, "summary manifest")
        series_manifest = self._read_json(series_manifest_path, "series manifest")
        metadata_rows = self._validate_provenance(
            summary=summary,
            summary_manifest=summary_manifest,
            series_manifest=series_manifest,
            run_id=run_id,
            candidate_id=candidate_id,
            summary_hash=summary_hash,
            summary_record=summary_record,
            series_record=series_record,
            series_hash=series_hash,
            series_manifest_hash=series_manifest_hash,
        )

        after_index = self._decode_cursor(
            cursor,
            run_id=run_id,
            candidate_id=candidate_id,
            page_size=page_size,
            series_hash=series_hash,
            total_count=metadata_rows,
        )
        rows, has_more = self._read_series_page(
            series_path,
            summary=summary,
            start_index=after_index,
            page_size=page_size,
            total_count=metadata_rows,
        )
        next_cursor = None
        if has_more:
            next_cursor = self._encode_cursor(
                run_id=run_id,
                candidate_id=candidate_id,
                page_size=page_size,
                series_hash=series_hash,
                after_index=after_index + len(rows),
            )

        return {
            "schema_version": self.CONTRACT_SCHEMA,
            "contract_id": self.CONTRACT_ID,
            "run_id": run_id,
            "candidate_id": candidate_id,
            "section": self.SECTION,
            **({"no_trade_attestation": summary["no_trade_attestation"]}
               if summary.get("no_trade_attestation") is not None else {}),
            "detail_availability": (
                "full" if summary["series_complete"] else "partial"
            ),
            "request_id": summary["request_id"],
            "request_hash": summary["request_hash"],
            "source_bundle_id": summary["source_bundle_id"],
            "source_content_hash": summary["source_content_hash"],
            "currency": summary["currency"],
            "valuation_model_id": summary["valuation_model_id"],
            "status": summary["nav_status"],
            "nav_status": summary["nav_status"],
            "series_complete": summary["series_complete"],
            "expected_mark_count": summary["expected_mark_count"],
            "observed_mark_count": summary["observed_mark_count"],
            "window_start": summary["window_start"],
            "window_end": summary["window_end"],
            "final_nav_atoms": summary["final_nav_atoms"],
            "realized_pnl_atoms": summary.get("realized_pnl_atoms"),
            "terminal_position_open": summary["terminal_position_open"],
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "unavailable_reason": summary["unavailable_reason"],
            "artifact": {
                "schema_version": self.SERIES_SCHEMA,
                "relative_path": series_record.get("relative_path"),
                "sha256": series_hash,
                "manifest_sha256": series_manifest_hash,
                "row_count": str(metadata_rows),
            },
            "rows": rows,
            "pagination": {
                "cursor": cursor,
                "next_cursor": next_cursor,
                "page_size": page_size,
                "total_count": metadata_rows,
                "has_more": has_more,
                "stable_order": "committed_series_order",
            },
        }

    @classmethod
    def _require_artifact(
        cls,
        package: Any,
        run_id: str,
        candidate_id: str,
        artifact_type: str,
        cursor: str | None,
    ) -> tuple[dict[str, Any], Any]:
        try:
            record, path = package.require_candidate_artifact(
                run_id, candidate_id, (artifact_type,)
            )
        except ResultPackageError as exc:
            code = "cursor_identity_mismatch" if cursor else "detail_unavailable"
            if not cursor and exc.code not in {
                "artifact_locator",
                "candidate_not_published",
                "package_not_committed",
            }:
                raise CashValuationDetailError(
                    "artifact_invalid", "committed valuation package could not be verified"
                ) from exc
            detail = (
                "cursor is not valid for this run or candidate"
                if cursor
                else "cash valuation artifacts are not committed for this candidate"
            )
            raise CashValuationDetailError(code, detail) from exc
        except Exception as exc:
            raise CashValuationDetailError(
                "artifact_invalid", "committed valuation package could not be read"
            ) from exc
        return record, path

    @classmethod
    def _verify_record(
        cls,
        package: Any,
        run_id: str,
        record: Mapping[str, Any],
        path: Any,
        *,
        artifact_type: str,
        schema_version: str,
        suffix: str,
        candidate_id: str,
    ) -> str:
        if (
            record.get("artifact_type") != artifact_type
            or record.get("schema_version") != schema_version
            or record.get("candidate_id") != candidate_id
            or path.suffix.casefold() != suffix
        ):
            raise CashValuationDetailError(
                "artifact_identity", f"committed {artifact_type} identity or schema differs"
            )
        if artifact_type == cls.SERIES_MANIFEST_ARTIFACT:
            verified = cls._verify_series_manifest_package_record(
                package,
                run_id,
                candidate_id,
                record,
                path,
            )
        else:
            try:
                verified = package.verify_artifact_path(run_id, path)
            except Exception as exc:
                raise CashValuationDetailError(
                    "artifact_invalid",
                    f"committed {artifact_type} failed hash or size verification",
                ) from exc
        digest = str(verified.get("content_hash") or "")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            raise CashValuationDetailError(
                "artifact_hash", f"committed {artifact_type} has an invalid digest"
            )
        return digest

    @classmethod
    def _verify_series_manifest_package_record(
        cls,
        package: Any,
        run_id: str,
        candidate_id: str,
        record: Mapping[str, Any],
        path: Any,
    ) -> Mapping[str, Any]:
        """Verify the committed locator separately from its domain JSON schema.

        The package record identifies the manifest artifact type, while the
        JSON document describes the underlying series schema. Both identities
        are checked independently because they intentionally differ.
        """
        try:
            committed_record, committed_path = package.require_candidate_artifact(
                run_id, candidate_id, (cls.SERIES_MANIFEST_ARTIFACT,)
            )
        except Exception as exc:
            raise CashValuationDetailError(
                "artifact_invalid", "committed valuation series manifest locator is unavailable"
            ) from exc
        if dict(committed_record) != dict(record) or Path(committed_path) != Path(path):
            raise CashValuationDetailError(
                "artifact_identity", "committed valuation series manifest locator differs"
            )
        try:
            content = io_read_bytes(committed_path)
        except OSError as exc:
            raise CashValuationDetailError(
                "artifact_invalid", "committed valuation series manifest is unreadable"
            ) from exc
        content_hash = "sha256:" + hashlib.sha256(content).hexdigest()
        if len(content) != record.get("size_bytes") or content_hash != record.get("content_hash"):
            raise CashValuationDetailError(
                "artifact_invalid", "committed valuation series manifest hash or size differs"
            )
        try:
            manifest = json.loads(content.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise CashValuationDetailError(
                "artifact_schema", "committed valuation series manifest is not valid JSON"
            ) from exc
        if not isinstance(manifest, dict) or record.get("row_count") != 1:
            raise CashValuationDetailError(
                "artifact_row_count", "committed valuation series manifest row count differs"
            )
        if manifest.get("schema_version") != cls.SERIES_SCHEMA:
            raise CashValuationDetailError(
                "artifact_schema", "valuation series manifest schema differs"
            )
        return record

    @staticmethod
    def _read_json(path: Any, label: str) -> dict[str, Any]:
        try:
            payload = json.loads(io_read_text(path, encoding="utf-8"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise CashValuationDetailError(
                "artifact_invalid", f"committed cash valuation {label} is unreadable"
            ) from exc
        if not isinstance(payload, dict):
            raise CashValuationDetailError(
                "artifact_schema", f"committed cash valuation {label} must be an object"
            )
        return payload

    @classmethod
    def _validate_provenance(
        cls,
        *,
        summary: Mapping[str, Any],
        summary_manifest: Mapping[str, Any],
        series_manifest: Mapping[str, Any],
        run_id: str,
        candidate_id: str,
        summary_hash: str,
        summary_record: Mapping[str, Any],
        series_record: Mapping[str, Any],
        series_hash: str,
        series_manifest_hash: str,
    ) -> int:
        if summary.get("schema_version") != cls.SUMMARY_SCHEMA or summary.get(
            "result_type"
        ) != "cash_valuation":
            raise CashValuationDetailError("artifact_schema", "valuation summary schema differs")
        if (
            summary.get("candidate_id") != candidate_id
            or summary_manifest.get("candidate_id") != candidate_id
            or summary_manifest.get("run_id") != run_id
            or series_manifest.get("candidate_id") != candidate_id
            or series_manifest.get("run_id")
            != artifact_run_id_from_canonical_id(candidate_id)
        ):
            raise CashValuationDetailError(
                "artifact_identity", "valuation run or candidate identity differs"
            )
        if summary_manifest.get("schema_version") != cls.SUMMARY_MANIFEST_SCHEMA:
            raise CashValuationDetailError(
                "artifact_schema", "valuation summary manifest schema differs"
            )
        if series_manifest.get("schema_version") != cls.SERIES_SCHEMA:
            raise CashValuationDetailError(
                "artifact_schema", "valuation series manifest schema differs"
            )
        for key in cls.IDENTITY_FIELDS:
            if summary.get(key) != summary_manifest.get(key):
                raise CashValuationDetailError(
                    "artifact_identity", f"valuation summary manifest {key} differs"
                )
        for key in (
            "request_id",
            "request_hash",
            "source_bundle_id",
            "source_content_hash",
            "valuation_model_id",
            "series_complete",
        ):
            if summary.get(key) != series_manifest.get(key):
                raise CashValuationDetailError(
                    "artifact_identity", f"valuation series manifest {key} differs"
                )

        for key in ("request_id", "source_bundle_id", "currency", "valuation_model_id"):
            value = summary.get(key)
            if not isinstance(value, str) or not value.strip():
                raise CashValuationDetailError(
                    "artifact_identity", f"valuation summary {key} is missing"
                )
        for key in ("request_hash", "source_content_hash"):
            if not isinstance(summary.get(key), str) or not re.fullmatch(
                r"[0-9a-f]{64}", summary[key]
            ):
                raise CashValuationDetailError(
                    "artifact_identity", f"valuation summary {key} is invalid"
                )
        if summary.get("nav_status") not in {"available", "unavailable"}:
            raise CashValuationDetailError("artifact_status", "valuation NAV status is invalid")
        if (
            summary.get("performance_claims") is not False
            or summary.get("terminal_liquidation") is not False
            or summary.get("total_return_status") != "unavailable"
        ):
            raise CashValuationDetailError(
                "artifact_status", "valuation summary contains unsupported performance claims"
            )
        if not isinstance(summary.get("series_complete"), bool):
            raise CashValuationDetailError(
                "artifact_status", "valuation series_complete must be boolean"
            )
        if not isinstance(summary.get("terminal_position_open"), bool):
            raise CashValuationDetailError(
                "artifact_status", "valuation terminal position state is invalid"
            )
        expected_count = cls._count_string(
            summary.get("expected_mark_count"), "expected_mark_count"
        )
        observed_count = cls._count_string(
            summary.get("observed_mark_count"), "observed_mark_count"
        )
        series_expected_count = cls._manifest_count(
            series_manifest.get("expected_mark_count"), "expected_mark_count"
        )
        series_observed_count = cls._manifest_count(
            series_manifest.get("observed_mark_count"), "observed_mark_count"
        )
        if (
            expected_count < observed_count
            or series_expected_count != expected_count
            or series_observed_count != observed_count
        ):
            raise CashValuationDetailError(
                "artifact_row_count", "valuation summary and series manifest counts differ"
            )
        for key in ("window_start", "window_end"):
            if summary.get(key) is not None and not isinstance(summary.get(key), str):
                raise CashValuationDetailError(
                    "artifact_schema", f"valuation summary {key} must be a string or null"
                )
        if summary.get("nav_status") == "available":
            if (
                summary.get("series_complete") is not True
                or expected_count == 0
                or observed_count != expected_count
                or not isinstance(summary.get("final_nav_atoms"), str)
                or not re.fullmatch(r"-?[0-9]+", summary["final_nav_atoms"])
                or summary.get("unavailable_reason") is not None
            ):
                raise CashValuationDetailError(
                    "artifact_status", "available NAV summary is incomplete or invalid"
                )
        elif (
            summary.get("series_complete") is not False
            or summary.get("final_nav_atoms") is not None
            or not isinstance(summary.get("unavailable_reason"), str)
            or not summary["unavailable_reason"].strip()
        ):
            raise CashValuationDetailError(
                "artifact_status", "unavailable NAV must omit final NAV and state a reason"
            )

        proof = summary.get("no_trade_attestation")
        realized = summary.get("realized_pnl_atoms")
        if realized is not None and (
            not isinstance(realized, str) or not re.fullmatch(r"0|-?[1-9][0-9]*", realized)
        ):
            raise CashValuationDetailError(
                "artifact_accounting", "realized PnL must be a canonical integer string"
            )
        if proof is not None:
            if (
                not isinstance(proof, Mapping)
                or proof.get("schema_version") != "cash_no_trade_attestation.v1"
                or proof.get("capability") != "cash_quantity_execution.v3"
                or type(proof.get("target_weight")) is not int
                or proof.get("target_weight") != 1
                or proof.get("reason") != "no_entry_signal"
                or proof.get("financial_event_count") != "0"
                or not isinstance(proof.get("starting_cash_atoms"), str)
                or not re.fullmatch(r"[0-9]+", proof["starting_cash_atoms"])
                or summary.get("final_nav_atoms") != proof["starting_cash_atoms"]
                or summary.get("nav_status") != "available"
                or summary.get("terminal_position_open") is not False
                or not summary.get("window_start") or not summary.get("window_end")
            ):
                raise CashValuationDetailError(
                    "artifact_identity", "no-trade valuation attestation differs"
                )

        artifacts = summary.get("artifacts")
        series_ref = artifacts.get("valuation_series") if isinstance(artifacts, Mapping) else None
        if not isinstance(series_ref, Mapping):
            raise CashValuationDetailError(
                "artifact_identity", "valuation summary has no series locator"
            )
        if (
            series_ref.get("schema_version") != cls.SERIES_SCHEMA
            or series_ref.get("sha256") != cls._bare_digest(series_hash)
            or series_ref.get("manifest_sha256")
            != cls._bare_digest(series_manifest_hash)
            or str(series_ref.get("row_count")) != str(series_record.get("row_count"))
        ):
            raise CashValuationDetailError(
                "artifact_identity", "valuation summary points to a different series artifact"
            )
        expected_manifest = {
            "summary_sha256": summary_hash,
            "valuation_series_sha256": cls._bare_digest(series_hash),
            "valuation_series_manifest_sha256": cls._bare_digest(series_manifest_hash),
        }
        for key, expected in expected_manifest.items():
            if summary_manifest.get(key) != expected:
                raise CashValuationDetailError(
                    "artifact_hash", f"valuation summary manifest {key} differs"
                )
        summary_size = summary_manifest.get("summary_size_bytes")
        if (
            not isinstance(summary_size, int)
            or isinstance(summary_size, bool)
            or summary_size != summary_record.get("size_bytes")
        ):
            raise CashValuationDetailError(
                "artifact_size", "valuation summary manifest size differs from package"
            )
        metadata_rows = int(series_record.get("row_count", -1))
        manifest_rows = cls._manifest_count(series_manifest.get("row_count"), "row_count")
        if metadata_rows < 0 or metadata_rows != observed_count or manifest_rows != metadata_rows:
            raise CashValuationDetailError(
                "artifact_row_count", "committed valuation row count differs from summary"
            )
        if series_manifest.get("artifact_file_sha256") != cls._bare_digest(series_hash):
            raise CashValuationDetailError(
                "artifact_hash", "valuation series manifest digest differs"
            )
        return metadata_rows

    @classmethod
    def _read_series_page(
        cls,
        path: Any,
        *,
        summary: Mapping[str, Any],
        start_index: int,
        page_size: int,
        total_count: int,
    ) -> tuple[list[dict[str, str]], bool]:
        try:
            parquet_file = pq.ParquetFile(io_path(path))
        except Exception as exc:
            raise CashValuationDetailError(
                "artifact_invalid", "committed valuation series is unreadable"
            ) from exc
        missing = [key for key in cls.REQUIRED_COLUMNS if key not in parquet_file.schema_arrow.names]
        if missing:
            raise CashValuationDetailError(
                "artifact_schema", f"valuation series columns are missing: {missing}"
            )
        if int(parquet_file.metadata.num_rows) != total_count:
            raise CashValuationDetailError(
                "artifact_row_count", "valuation series row count changed"
            )
        if start_index < 0 or start_index > total_count:
            raise CashValuationDetailError("cursor_invalid", "valuation cursor position is invalid")
        page_rows: list[dict[str, str]] = []
        end_index = min(start_index + page_size, total_count)
        position = 0
        verify_all_flat = summary.get("no_trade_attestation") is not None
        for batch in parquet_file.iter_batches(
            batch_size=page_size,
            columns=list(cls.REQUIRED_COLUMNS) + [key for key in ("account_scope", "positions_json", "receivable_atoms") if key in parquet_file.schema_arrow.names],
        ):
            for raw in batch.to_pylist():
                validated = cls._validate_row(raw, summary) if verify_all_flat else None
                if start_index <= position < end_index:
                    page_rows.append(validated or cls._validate_row(raw, summary))
                position += 1
                if position >= end_index and not verify_all_flat:
                    break
            if position >= end_index and not verify_all_flat:
                break
        if len(page_rows) != end_index - start_index:
            raise CashValuationDetailError(
                "artifact_row_count", "valuation page rows differ from committed count"
            )
        return page_rows, end_index < total_count

    @classmethod
    def _validate_row(
        cls, row: Mapping[str, Any], summary: Mapping[str, Any]
    ) -> dict[str, str]:
        if row.get("account_scope") == "shared_candidate_wallet":
            from runtime_contracts.cash_portfolio_projection import validate_portfolio_row
            try:
                return validate_portfolio_row(row, str(summary.get("currency") or ""),signed=summary.get("valuation_model_id")=="sealed_raw_common_close_shared_stock_margin_r2")
            except (ValueError, TypeError) as exc:
                raise CashValuationDetailError("artifact_accounting", str(exc)) from exc
        if any(not isinstance(row.get(key), str) for key in cls.REQUIRED_COLUMNS):
            raise CashValuationDetailError(
                "artifact_schema", "valuation series rows must preserve string fields"
            )
        result = {key: row[key] for key in cls.REQUIRED_COLUMNS}
        for key in (
            "stable_mark_event_id",
            "source_row_id",
            "source_identity",
            "currency_source_identity",
        ):
            if not result[key].strip():
                raise CashValuationDetailError(
                    "artifact_identity", f"valuation row {key} is empty"
                )
        if result["currency"] != summary.get("currency"):
            raise CashValuationDetailError(
                "artifact_identity", "valuation row currency differs from summary"
            )
        for key in ("event_time_ns", "available_time_ns", "sequence_decimal", "price_scale"):
            if not re.fullmatch(r"-?[0-9]+", result[key]):
                raise CashValuationDetailError(
                    "artifact_schema", f"valuation row {key} is not an exact integer string"
                )
        atoms: dict[str, int] = {}
        for key in cls.ATOM_COLUMNS:
            if not re.fullmatch(r"-?[0-9]+", result[key]):
                raise CashValuationDetailError(
                    "artifact_schema", f"valuation row {key} is not an exact integer string"
                )
            atoms[key] = int(result[key])
        if (
            atoms["mark_price_atoms"] <= 0
            or atoms["position_quantity_atoms"] < 0
            or (atoms["position_quantity_atoms"] == 0 and any(
                atoms[key] != 0 for key in (
                    "position_basis_atoms", "entry_fee_pool_atoms",
                    "market_value_atoms", "unrealized_atoms",
                )
            ))
            or atoms["position_quantity_atoms"] * atoms["mark_price_atoms"]
            != atoms["market_value_atoms"]
            or atoms["market_value_atoms"]
            - (atoms["position_basis_atoms"] + atoms["entry_fee_pool_atoms"])
            != atoms["unrealized_atoms"]
            or atoms["cash_atoms"] + atoms["market_value_atoms"] != atoms["nav_atoms"]
        ):
            raise CashValuationDetailError(
                "artifact_accounting", "valuation row exact accounting identity differs"
            )
        proof = summary.get("no_trade_attestation")
        if proof is not None and (
            atoms["position_quantity_atoms"] != 0
            or result["cash_atoms"] != proof["starting_cash_atoms"]
        ):
            raise CashValuationDetailError(
                "artifact_accounting", "no-trade valuation must remain at starting cash"
            )
        return result

    @classmethod
    def _decode_cursor(
        cls,
        cursor: str | None,
        *,
        run_id: str,
        candidate_id: str,
        page_size: int,
        series_hash: str,
        total_count: int,
    ) -> int:
        if cursor is None:
            return 0
        try:
            raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
            payload = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise CashValuationDetailError("cursor_invalid", "valuation cursor is malformed") from exc
        if not isinstance(payload, Mapping) or (
            payload.get("schema_version") != "cash_valuation_cursor.v1"
            or payload.get("run_id") != run_id
            or payload.get("candidate_id") != candidate_id
            or payload.get("page_size") != page_size
            or payload.get("series_hash") != series_hash
            or not isinstance(payload.get("after_index"), int)
            or isinstance(payload.get("after_index"), bool)
            or payload["after_index"] < 0
            or payload["after_index"] >= total_count
        ):
            raise CashValuationDetailError(
                "cursor_identity_mismatch", "valuation cursor does not match this result page"
            )
        return payload["after_index"]

    @staticmethod
    def _encode_cursor(
        *, run_id: str, candidate_id: str, page_size: int, series_hash: str, after_index: int
    ) -> str:
        payload = {
            "schema_version": "cash_valuation_cursor.v1",
            "run_id": run_id,
            "candidate_id": candidate_id,
            "page_size": page_size,
            "series_hash": series_hash,
            "after_index": after_index,
        }
        return base64.urlsafe_b64encode(
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).decode("ascii").rstrip("=")

    @classmethod
    def _validate_page_size(cls, page_size: int) -> None:
        if (
            not isinstance(page_size, int)
            or isinstance(page_size, bool)
            or page_size < 1
            or page_size > cls.MAX_PAGE_SIZE
        ):
            raise CashValuationDetailError(
                "page_size_exceeded", f"valuation page_size must be between 1 and {cls.MAX_PAGE_SIZE}"
            )

    @staticmethod
    def _count_string(value: Any, name: str) -> int:
        if not isinstance(value, str) or not re.fullmatch(r"[0-9]+", value):
            raise CashValuationDetailError(
                "artifact_schema", f"valuation {name} must be an integer string"
            )
        return int(value)

    @staticmethod
    def _manifest_count(value: Any, name: str) -> int:
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise CashValuationDetailError(
                "artifact_schema", f"valuation manifest {name} must be a non-negative integer"
            )
        return value

    @staticmethod
    def _bare_digest(prefixed: str) -> str:
        return prefixed.removeprefix("sha256:")
