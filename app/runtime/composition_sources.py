"""Verified saved-source descriptors. No portfolio math or chart projections.

Only the committed package, canonical candidate index and sealed market clock
are authoritative. Legacy/missing evidence is an explicit capability failure;
neither a ticker suffix nor a chart sample can repair it.
"""

from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq

from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
from runtime_contracts.windows_path_io import io_path, is_file as io_is_file
from .result_package import ResultPackageStore

RESULT_ROLES = frozenset(
    {
        "execution_equity_curve",
        "asset_trade_ledger",
        "asset_fill_ledger",
        "asset_ledger_summary",
        "asset_pnl_ledger",
    }
)
MAX_CONTROL_BYTES = 16 * 1024 * 1024


class CompositionSourceError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def _fail(code: str, message: str) -> None:
    raise CompositionSourceError(code, message)


def validate_composition_run_id(run_id: str) -> None:
    """A single portable directory component, never a Windows device or ADS."""
    devices = {
        "CON",
        "PRN",
        "AUX",
        "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
    if (
        not isinstance(run_id, str)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,254}", run_id)
        or run_id.endswith(".")
        or run_id.split(".")[0].upper() in devices
    ):
        _fail("source_identity_invalid", "Invalid composition run identity")


def _digest(value: str) -> str:
    text = str(value).removeprefix("sha256:")
    if not re.fullmatch(r"[0-9a-f]{64}", text):
        _fail("source_identity_invalid", "Source requires a SHA-256 identity")
    return text


class CompositionSources:
    def __init__(self, packages: ResultPackageStore):
        self.packages = packages
        self.root = packages.app_root

    def _path(
        self, run_id: str, value: str | Path, *, require_committed: bool = True
    ) -> Path:
        validate_composition_run_id(run_id)
        path = self.packages._filesystem_path(value)
        if not path.is_absolute():
            path = self.root / path
        expected = self.root / "run_snapshots" / run_id
        try:
            relative = path.relative_to(expected)
            if any(part in {"..", "."} for part in relative.parts):
                raise ValueError("traversal")
            current = expected
            for part in ("", *relative.parts):
                current = current / part
                if self.packages._is_directory_link(current):
                    raise ValueError("symlink")
            if self.packages._resolve_existing_path(path) != path or not io_is_file(path):
                raise ValueError("redirected file")
            if self.packages._is_directory_link(expected.parent):
                raise ValueError("symlink")
        except (OSError, ValueError) as exc:
            raise CompositionSourceError(
                "source_path_escape", "Source is outside its saved run"
            ) from exc
        if require_committed:
            self.packages.require_artifact_path(run_id, path)
        return path

    def _json(self, run_id: str, record: dict[str, Any]) -> dict[str, Any]:
        path = self._path(run_id, record["relative_path"])
        if record["size_bytes"] > MAX_CONTROL_BYTES:
            _fail("source_metadata_budget", "Source metadata exceeds the read budget")
        with open(io_path(path), "rb") as handle:
            data = handle.read(MAX_CONTROL_BYTES + 1)
        if len(data) != record["size_bytes"] or hashlib.sha256(
            data
        ).hexdigest() != _digest(record["content_hash"]):
            _fail("source_hash_mismatch", "Saved metadata changed after publication")
        result = json.loads(data)
        if (
            not isinstance(result, dict)
            or result.get("schema_version") != record["schema_version"]
        ):
            _fail(
                "source_schema_invalid",
                "Saved metadata schema disagrees with its package",
            )
        return result

    def describe(
        self,
        run_id: str,
        candidate_id: str,
        weight_bps: int,
        *,
        expected_identity: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        """Resolve a candidate, including candidates outside the overview top 20.

        Preflight reads bounded control files and Parquet metadata, not NAVs.
        Rust checks every selected row and source-file hash during execution.
        """
        validate_composition_run_id(run_id)
        self.packages.require_candidate(run_id, candidate_id)
        package = self.packages.load_committed(run_id)
        if package["workflow"] not in {"single_backtest", "parameter_matrix"}:
            _fail(
                "source_workflow_unsupported",
                "Require a saved backtest candidate, not a nested composition or WFA aggregate",
            )
        if type(weight_bps) is not int or not 1 <= weight_bps <= 10000:
            _fail(
                "source_weight_invalid", "Active source allocation must be 1..10000 bps"
            )
        metadata: list[tuple[dict[str, Any], dict[str, Any]]] = []
        market: list[tuple[Path, dict[str, Any]]] = []
        for record in package["artifacts"]:
            schema = record["schema_version"]
            if schema not in {"canonical_result_bundle.v1", "market_data_bundle.v3"}:
                continue
            body = self._json(run_id, record)
            if schema == "canonical_result_bundle.v1":
                metadata.extend(
                    (body, row)
                    for row in body.get("candidates", [])
                    if row.get("strategy_id") == candidate_id and row.get("config")
                )
            elif body.get("seal", {}).get("state") == "sealed" and body.get("tables"):
                market.append((self.root / record["relative_path"], body))
        if len(metadata) != 1 or len(market) != 1:
            _fail(
                "source_provenance_missing",
                "Require one unambiguous candidate config and one sealed market manifest",
            )
        canonical, candidate = metadata[0]
        config = candidate["config"]
        validation = candidate.get("run_validation", {})
        report = validation.get("result_validation", {})
        if (
            validation.get("status") != "valid"
            or report.get("status") != "valid"
            or report.get("errors")
        ):
            _fail(
                "source_not_validated",
                "Candidate has no successful canonical result validation",
            )
        manifest_path, manifest = market[0]
        identity = {
            "run_id": run_id,
            "candidate_id": candidate_id,
            "result_hash": _digest(report.get("result_hash", "")),
            # Entire resolved strategy snapshot binds the parameters AND semantics.
            "parameter_hash": hashlib.sha256(
                json.dumps(
                    config,
                    sort_keys=True,
                    ensure_ascii=False,
                    allow_nan=False,
                    separators=(",", ":"),
                ).encode()
            ).hexdigest(),
            "data_version": "mdbv3-sha256-"
            + _digest(manifest["seal"].get("content_hash", "")),
        }
        if manifest.get("bundle_id") != identity["data_version"]:
            _fail("source_identity_invalid", "Market bundle identity and seal disagree")
        if expected_identity is not None and identity != expected_identity:
            _fail(
                "source_changed",
                "Selected result, parameters or market data version changed; select it again",
            )
        account = config.get("simulation", {}).get("account", {})
        currency = account.get("base_currency")
        if (
            account.get("balance_mode") != "normalized_equity"
            or not isinstance(currency, str)
            or not currency.strip()
        ):
            _fail(
                "source_nav_unsupported",
                "Require normalized after-cost NAV and an explicit source valuation currency",
            )
        stream = manifest["execution_stream"]
        spec = stream["bar_spec"]
        semantics = stream["timestamp_semantics"]
        units = {"second": 1, "minute": 60, "hour": 3600, "day": 86400}
        step = spec.get("step")
        if (
            spec.get("aggregation") != "time"
            or spec.get("unit") not in units
            or type(step) is not int
            or step <= 0
            or step * units[spec["unit"]] > 86400
            or (spec["unit"] == "day" and step != 1)
            or semantics.get("timestamp_convention") != "bar_close"
            or semantics.get("availability_policy") != "bar_close"
            or semantics.get("interval_boundary") != "left_open_right_closed"
        ):
            _fail(
                "source_clock_unsupported",
                "Require a fixed intraday or official-session daily close/availability clock",
            )
        bundle = validation.get("rust_artifact_bundle", {})
        if bundle.get("candidate_index_path"):
            refs = self._indexed_refs(run_id, candidate_id, bundle)
        else:
            # Full and indexed bundles are two formal transport representations
            # of the same canonical result. Never dispatch by strategy name.
            refs = {
                role: {
                    "path": path,
                    "row_count": report.get("table_row_counts", {}).get(role),
                }
                for role, path in canonical.get("bundle_paths", {}).items()
            }
        nav_role = "execution_equity_curve"
        if (
            nav_role not in refs
            and spec["unit"] == "day"
            and step == 1
            and "equity_curve" in refs
        ):
            # Daily kernels use one canonical NAV at each official execution
            # close. Rust still proves exact row/time coverage; this is NOT a
            # fallback to a sampled metric or chart curve for intraday sources.
            nav_role = "equity_curve"
            refs["execution_equity_curve"] = refs[nav_role]
        if not RESULT_ROLES.issubset(refs):
            _fail(
                "source_ledger_missing",
                "Saved result lacks the complete asset ledger required for composition",
            )
        tables = {}
        for role in sorted(RESULT_ROLES):
            count = refs[role]["row_count"]
            if (
                report.get("table_row_counts", {}).get(
                    nav_role if role == "execution_equity_curve" else role
                )
                != count
            ):
                _fail(
                    "source_count_mismatch",
                    "Candidate index and validated result counts disagree",
                )
            tables[role] = self._table(run_id, refs[role]["path"], count)
        for role, ref in (
            ("execution_rows", manifest["tables"][stream["table"]]),
            (
                "session_windows",
                manifest["tables"]["session_windows"][stream["session_window_table"]],
            ),
        ):
            tables[role] = self._table(
                run_id, manifest_path.parent / ref["path"], ref["row_count"]
            )
        nav_path = self.root / tables["execution_equity_curve"]["relative_path"]
        columns = set(pq.ParquetFile(io_path(nav_path)).schema_arrow.names)
        symbols = stream["symbols"]
        if not {
            "Observation_basis",
            "Actual_cash_weight",
            *(f"Actual_weight_{s}" for s in symbols),
        }.issubset(columns):
            _fail(
                "source_actual_holdings_missing",
                "Saved NAV has no actual post-execution holdings evidence; existing results are unchanged",
            )
        return {
            "identity": identity,
            "weight_bps": weight_bps,
            "valuation_currency": currency,
            "period_seconds": step * units[spec["unit"]],
            "daily": spec["unit"] == "day",
            "calendar_id": stream["calendar_id"],
            "execution_stream_id": stream["stream_id"],
            "symbols": symbols,
            "tables": tables,
        }

    def _indexed_refs(
        self, run_id: str, candidate_id: str, bundle: dict[str, Any]
    ) -> dict[str, Any]:
        index_path = self._path(run_id, str(bundle.get("candidate_index_path", "")))
        record = self.packages.require_artifact_path(run_id, index_path)
        if record["size_bytes"] > 4 * 1024 * 1024:
            _fail(
                "source_index_budget",
                "Candidate index exceeds the control-plane budget",
            )
        self.packages.verify_artifact_path(run_id, index_path)
        index_meta = pq.ParquetFile(io_path(index_path)).metadata
        if (
            record["size_bytes"] > 4 * 1024 * 1024
            or index_meta.num_rows > 50000
            or sum(
                index_meta.row_group(i).total_byte_size
                for i in range(index_meta.num_row_groups)
            )
            > 32 * 1024 * 1024
        ):
            _fail(
                "source_index_budget",
                "Candidate index exceeds the control-plane budget",
            )
        index = load_candidate_detail_index(
            {
                "schema_version": "shared_matrix_artifact_metadata.v2",
                "index_schema": bundle.get("candidate_index_schema"),
                "hash_algorithm": "sha256",
                "index_path": str(index_path),
                "index_content_hash": bundle.get("candidate_index_content_hash"),
                "storage_run_id": bundle.get("run_id"),
                "candidate_count": bundle.get("candidate_count"),
            },
            managed_root=self.root / "run_snapshots" / run_id / "managed_artifacts",
            candidate_id=candidate_id,
        )
        return index["tables"]

    def _table(
        self, run_id: str, value: str | Path, selected_rows: int
    ) -> dict[str, Any]:
        path = self._path(run_id, value)
        record = self.packages.require_artifact_path(run_id, path)
        if (
            type(selected_rows) is not int
            or selected_rows < 0
            or selected_rows > 2_000_000
            or selected_rows > record["row_count"]
            or record["size_bytes"] > 2 * 1024**3
        ):
            _fail(
                "source_table_budget",
                "Invalid selected row count or source table exceeds budget",
            )
        return {
            key: record[key]
            for key in ("relative_path", "size_bytes", "row_count", "content_hash")
        } | {"selected_rows": selected_rows}
