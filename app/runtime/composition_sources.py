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

    def _json(self, run_id: str, record: dict[str, Any], *, body_schema: str | None = None) -> dict[str, Any]:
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
            or result.get("schema_version") != (body_schema or record["schema_version"])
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
                    if row.get("strategy_id") == candidate_id and (row.get("config") or body.get("artifact_type") == "perpetual_backtest_bundle")
                )
            elif body.get("seal", {}).get("state") == "sealed" and body.get("tables"):
                market.append((self.root / record["relative_path"], body))
        if len(metadata) != 1 or len(market) != 1:
            _fail(
                "source_provenance_missing",
                "Require one unambiguous candidate config and one sealed market manifest",
            )
        canonical, candidate = metadata[0]
        perpetual_native = canonical.get("artifact_type") == "perpetual_backtest_bundle"
        perp_result = None
        if perpetual_native:
            records = [r for r in package["artifacts"] if r.get("artifact_type") == "perpetual_backtest_result.v1" and r.get("candidate_id") == candidate_id]
            if len(records) != 1:
                _fail("source_provenance_missing", "Perpetual candidate result is not uniquely committed")
            perp_result = self._json(run_id, records[0])
            config, _ = self._committed_request(run_id, package, candidate_id, perp_result.get("request_hash"))
        else:
            config = candidate["config"]
        validation = candidate.get("run_validation", {})
        report = validation.get("result_validation", {})
        cash_native = canonical.get("artifact_type") == "cash_spot_bundle" and candidate.get("result_type") == "cash_spot"
        if (
            (canonical.get("validation", {}).get("status") != "valid" if cash_native else validation.get("status") != "valid")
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
        mode, account_type = account.get("balance_mode"), account.get("account_type")
        if perpetual_native:
            source_account_verified = mode == "cash" and account_type == "usdt_perpetual"
        elif cash_native:
            source_account_verified = mode == "normalized_equity" or (
                mode == "cash" and account_type in {"cash", "margin"}
            )
        else:
            # Historical normalized NAV is retained behind the verified saved-artifact reader.
            source_account_verified = mode == "normalized_equity"
        if not source_account_verified or not isinstance(currency, str) or not currency.strip():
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
        if perpetual_native:
            return self._perpetual_descriptor(run_id, candidate_id, weight_bps, package, candidate, report,
                manifest_path, manifest, identity, currency, spec, stream, config, perp_result)
        if cash_native:
            return self._cash_descriptor(run_id, candidate_id, weight_bps, package, canonical,
                candidate, report, manifest_path, manifest, identity, currency, spec, stream)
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

    def _committed_request(self, run_id, package, candidate_id, request_hash):
        records = [r for r in package["artifacts"] if r.get("artifact_type") == "engine_request_collection.v2"]
        if len(records) != 1:
            _fail("source_provenance_missing", "One committed engine request collection is required")
        record = records[0]
        path = self._path(run_id, record["relative_path"])
        if record["size_bytes"] > MAX_CONTROL_BYTES:
            _fail("source_metadata_budget", "Request collection exceeds the read budget")
        with open(io_path(path), "rb") as handle:
            raw = handle.read(MAX_CONTROL_BYTES + 1)
        if len(raw) != record["size_bytes"] or hashlib.sha256(raw).hexdigest() != _digest(record["content_hash"]):
            _fail("source_hash_mismatch", "Saved request collection changed after publication")
        collection = json.loads(raw)
        if not isinstance(collection, list) or len(collection) != record["row_count"]:
            _fail("source_schema_invalid", "Saved request collection population differs")
        matches = [r for r in collection if isinstance(r, dict) and r.get("request_id") == candidate_id and r.get("request_hash") == request_hash]
        if len(matches) != 1:
            _fail("source_identity_invalid", "Candidate request is missing or ambiguous")
        from backtester.EngineRequest_backtester import validate_engine_request
        validate_engine_request(matches[0])
        return matches[0], record

    def _perpetual_descriptor(self, run_id, candidate_id, weight_bps, package, candidate, report,
                              manifest_path, manifest, identity, currency, spec, stream, request, result):
        refs = set(self.packages.require_candidate(run_id, candidate_id).get("artifact_refs") or [])
        controls = [r for r in package["artifacts"] if r.get("artifact_type") == "perpetual_backtest_result.v1" and r.get("candidate_id") == candidate_id and r.get("relative_path") in refs]
        if len(controls) != 1 or result.get("candidate_id") != candidate_id or result.get("request_id") != candidate_id or result.get("request_hash") != request.get("request_hash"):
            _fail("source_identity_invalid", "Perpetual result/request identity differs")
        if result.get("status") != "complete" or result.get("validator") != "sealed_perpetual_source_journal_and_tables.v1" or result.get("source_bundle_id") != identity["data_version"] or "mdbv3-sha256-" + str(result.get("source_content_hash")) != identity["data_version"]:
            _fail("source_not_validated", "Perpetual result or sealed source is not validated")
        checks = {r.get("check_id") for r in report.get("checks",[]) if r.get("status") == "passed"}
        if not {"independent_account_journal_replay", "exact_source_derived_table_values", "complete_sealed_source_coverage"} <= checks:
            _fail("source_not_validated", "Perpetual journal/source validation evidence missing")
        table_names=("execution_equity_curve","perpetual_account_history","perpetual_fills","perpetual_orders","perpetual_trade_cycles","perpetual_valuation_series")
        canonicals = [r for r in package["artifacts"] if r.get("schema_version") == "canonical_result_bundle.v1"]
        if len(canonicals) != 1:
            _fail("source_provenance_missing", "Perpetual canonical bundle is not unique")
        tables = {"perpetual_result":self._table(run_id,controls[0]["relative_path"],1),
                  "canonical":self._table(run_id,canonicals[0]["relative_path"],1),
                  "market_manifest":self._table(run_id,manifest_path,1)}
        for role in table_names:
            item=result.get("artifacts",{}).get(role,{})
            if item.get("row_count") != report.get("table_row_counts",{}).get(role):
                _fail("source_identity_invalid", "Perpetual source table population differs")
            ref=self._table(run_id,item.get("path", ""),item.get("row_count"))
            if ref["relative_path"] not in refs or ref["content_hash"] != item.get("sha256"):
                _fail("source_identity_invalid", "Perpetual source table is not the candidate's committed artifact")
            tables[role]=ref
        bound, request_record=self._committed_request(run_id,package,candidate_id,result.get("request_hash"))
        tables["perpetual_request"]=self._table(run_id,request_record["relative_path"],request_record["row_count"])
        for role,ref in (("execution_rows",manifest["tables"][stream["table"]]),("session_windows",manifest["tables"]["session_windows"][stream["session_window_table"]])):
            tables[role]=self._table(run_id,manifest_path.parent/ref["path"],ref["row_count"])
        account=result.get("execution_spec",{}).get("account",{})
        if account.get("identity",{}).get("candidate_id") != candidate_id or account.get("identity",{}).get("base_currency") != currency or account.get("initial_wallet") != request.get("simulation",{}).get("account",{}).get("starting_balance_atoms"):
            _fail("source_identity_invalid", "Perpetual initial wallet or account identity differs")
        return {"identity":identity,"weight_bps":weight_bps,"valuation_currency":currency,
            "period_seconds":spec["step"]*{"second":1,"minute":60,"hour":3600,"day":86400}[spec["unit"]],"daily":spec["unit"]=="day",
            "calendar_id":stream["calendar_id"],"execution_stream_id":stream["stream_id"],"symbols":stream["symbols"],"tables":tables,
            "perpetual":{"request_hash":bound["request_hash"],"source_content_hash":result["source_content_hash"]}}

    def _cash_descriptor(self, run_id, candidate_id, weight_bps, package, canonical,
                         candidate, report, manifest_path, manifest, identity, currency, spec, stream):
        """Bind the native cash evidence; Rust performs full source proof before composition."""
        if spec["unit"] != "day" or spec["step"] != 1:
            _fail("source_clock_unsupported", "Native cash source requires its proved daily close clock")
        refs = set(self.packages.require_candidate(run_id, candidate_id).get("artifact_refs") or [])
        def one(kind):
            matches = [row for row in package["artifacts"] if row.get("artifact_type") == kind
                       and row.get("candidate_id") == candidate_id and row.get("relative_path") in refs]
            if len(matches) != 1:
                _fail("source_ledger_missing", f"Native cash evidence is not uniquely committed: {kind}")
            return matches[0]
        names = {"cash_financial_events":"cash_financial_events.v1", "cash_fill_lineage":"cash_fill_lineage.v1",
                 "cash_execution_projection":"cash_execution_projection.v1", "cash_execution_manifest":"cash_execution_projection_manifest.v1",
                 "cash_valuation_series":"cash_valuation_series.v1", "cash_valuation_manifest":"cash_valuation_series_manifest.v1",
                 "cash_valuation_result":"cash_valuation_result.v1"}
        records = {role: one(kind) for role,kind in names.items()}
        canonical_records = [row for row in package["artifacts"] if row.get("schema_version") == "canonical_result_bundle.v1"]
        performance_records = [row for row in package["artifacts"] if row.get("schema_version") == "cash_performance.v1"]
        selected_performance = [(row, self._json(run_id,row)) for row in performance_records]
        selected_performance = [(row,body) for row,body in selected_performance if body.get("candidate_id") == candidate_id]
        if len(canonical_records)!=1 or len(selected_performance)!=1:
            _fail("source_provenance_missing", "Native cash canonical or performance evidence is ambiguous")
        records["canonical"] = canonical_records[0]
        records["cash_performance"], performance = selected_performance[0]
        projection = self._json(run_id,records["cash_execution_manifest"])
        valuation = self._json(run_id,records["cash_valuation_result"])
        valuation_manifest = self._json(run_id,records["cash_valuation_manifest"],body_schema="cash_valuation_series.v1")
        def digest(role):
            return _digest(records[role]["content_hash"])
        request_id, request_hash, source_hash = candidate.get("request_id"), candidate.get("request_hash"), candidate.get("source_content_hash")
        if (not isinstance(request_id,str) or not request_id or not re.fullmatch(r"[a-f0-9]{64}",str(request_hash or ""))
            or not re.fullmatch(r"[a-f0-9]{64}",str(source_hash or "")) or candidate.get("source_bundle_id") != identity["data_version"]
            or "mdbv3-sha256-"+source_hash != identity["data_version"] or report.get("result_hash") not in canonical.get("result_hashes",[])):
            _fail("source_identity_invalid", "Native cash request/result/source identity differs")
        for body in (performance,valuation,valuation_manifest):
            if (body.get("candidate_id") != candidate_id or body.get("request_hash") != request_hash
                or body.get("source_content_hash") != source_hash or body.get("source_bundle_id") != identity["data_version"]):
                _fail("source_identity_invalid", "Native cash control identity differs")
        summary = projection.get("trade_summary")
        if (projection.get("candidate_id") != candidate_id or projection.get("input_key") != source_hash
            or projection.get("artifact_file_sha256") != digest("cash_execution_projection")
            or projection.get("financial_artifact_sha256") != digest("cash_financial_events")
            or projection.get("row_count") != records["cash_execution_projection"]["row_count"]
            or not isinstance(summary,dict) or summary.get("available") is not True
            or summary.get("net_source") != "original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1"
            or valuation.get("nav_status") != "available" or valuation.get("series_complete") is not True
            or valuation_manifest.get("series_complete") is not True
            or valuation_manifest.get("request_id") != request_id or valuation_manifest.get("artifact_file_sha256") != digest("cash_valuation_series")
            or valuation_manifest.get("row_count") != records["cash_valuation_series"]["row_count"]
            or performance.get("result_hash") != identity["result_hash"] or performance.get("currency") != currency
            or performance.get("dividend_withholding_tax") != "not_modeled"):
            _fail("source_not_validated", "Native cash report or evidence binding differs")
        opening = performance.get("opening_cash_atoms")
        final = valuation.get("final_nav_atoms")
        money_scale = performance.get("money_scale")
        if not isinstance(opening,str) or not opening.isdigit() or int(opening)<=0 or not isinstance(final,str) or not final.isdigit() or type(money_scale) is not int or not 0<=money_scale<=9:
            _fail("source_not_validated", "Native cash opening/final amount or scale is unavailable")
        tables = {role:self._table(run_id,row["relative_path"],row["row_count"]) for role,row in records.items()}
        curve_path = candidate.get("table_paths",{}).get("equity_curve")
        curve_record = self.packages.require_artifact_path(run_id, self._path(run_id,curve_path))
        tables["cash_equity_curve"] = self._table(run_id,curve_path,curve_record["row_count"])
        for role,ref in (("execution_rows",manifest["tables"][stream["table"]]),
                         ("session_windows",manifest["tables"]["session_windows"][stream["session_window_table"]])):
            tables[role] = self._table(run_id,manifest_path.parent/ref["path"],ref["row_count"])
        single_spec = None
        valuation_path = self._path(run_id, records["cash_valuation_series"]["relative_path"])
        valuation_columns = set(pq.ParquetFile(io_path(valuation_path)).schema_arrow.names)
        if len(stream["symbols"]) == 1 and "positions_json" not in valuation_columns:
            request_records = [r for r in package["artifacts"] if r.get("artifact_type") == "engine_request_collection.v2"]
            if len(request_records) != 1:
                _fail("source_provenance_missing", "Single-asset source requires its committed request collection")
            request_record = request_records[0]
            request_path = self._path(run_id, request_record["relative_path"])
            if request_record["size_bytes"] > MAX_CONTROL_BYTES:
                _fail("source_metadata_budget", "Request collection exceeds the read budget")
            with open(io_path(request_path), "rb") as handle:
                raw = handle.read(MAX_CONTROL_BYTES + 1)
            if len(raw) != request_record["size_bytes"] or hashlib.sha256(raw).hexdigest() != _digest(request_record["content_hash"]):
                _fail("source_hash_mismatch", "Saved request collection changed after publication")
            collection = json.loads(raw)
            if not isinstance(collection, list):
                _fail("source_schema_invalid", "Saved request collection is not a list")
            matches = [r for r in collection if isinstance(r, dict) and r.get("request_id") == request_id and r.get("request_hash") == request_hash]
            if len(matches) != 1:
                _fail("source_identity_invalid", "Single-asset request is missing or ambiguous")
            from backtester.EngineRequest_backtester import validate_engine_request
            validate_engine_request(matches[0])
            cap = matches[0].get("simulation", {}).get("cash_quantity_capability", {})
            if cap.get("model") != "cash_spot_quantity" or cap.get("position_scope") != "long_only_netting":
                _fail("source_nav_unsupported", "Single-asset native position contract is not supported")
            names = ("money_scale", "price_scale", "quantity_scale", "money_increment", "price_increment", "quantity_increment")
            single_spec = {k: cap.get(k) for k in names}
            if any(type(single_spec[k]) is not int or single_spec[k] < (0 if k.endswith("scale") else 1) for k in names):
                _fail("source_schema_invalid", "Single-asset scale contract is invalid")
            if single_spec["money_scale"] != money_scale:
                _fail("source_identity_invalid", "Single-asset money scale differs")
            tables["cash_single_request"] = self._table(run_id, request_record["relative_path"], request_record["row_count"])
        return {"identity":identity,"weight_bps":weight_bps,"valuation_currency":currency,
            "period_seconds":86400,"daily":True,"calendar_id":stream["calendar_id"],"execution_stream_id":stream["stream_id"],
            "symbols":stream["symbols"],"tables":tables,"cash":{"request_id":request_id,"request_hash":request_hash,
            "source_content_hash":source_hash,"money_scale":money_scale,"opening_cash_atoms":opening,"final_nav_atoms":final,
            "tax_policy":"not_modeled","trade_summary":summary, **({"single_spec": single_spec} if single_spec is not None else {})}}
