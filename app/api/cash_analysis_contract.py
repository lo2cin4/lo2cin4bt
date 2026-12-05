"""Exact saved cash report inputs. Financial formulas belong to Rust only."""

import json
import re
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from app.runtime.result_package import ResultPackageError
from runtime_contracts.windows_path_io import io_path, read_text
from utils.filename_utils import artifact_run_id_from_canonical_id
from .cash_financial_detail_contract import CashFinancialDetailError
from .perpetual_detail_contract import validate_maximum_drawdown_segment


class CashAnalysisContract:
    MAX_BYTES = 2 * 1024 * 1024
    MAX_INPUT_BYTES = 64 * 1024 * 1024

    @staticmethod
    def _mark_matches_request(mark_id, request_id):
        return isinstance(request_id, str) and bool(request_id) and isinstance(mark_id, str) and mark_id.startswith(request_id + "::")

    def __init__(self, service):
        self.service = service

    @staticmethod
    def exact(value):
        if not isinstance(value, str) or not re.fullmatch(r"-?\d+", value):
            raise ValueError("expected exact native integer string")
        return int(value)

    @staticmethod
    def ns(value):
        stamp = pd.Timestamp(value)
        if stamp.tzinfo is None:
            raise ValueError("formal curve time must declare timezone")
        return str(stamp.value)

    def load(self, run_id, candidate_id, *, trade_only=False):
        try:
            return self._load(run_id, candidate_id, trade_only=trade_only)
        except CashFinancialDetailError:
            raise
        except Exception as exc:
            raise CashFinancialDetailError("cash_analysis_invalid", str(exc)) from exc

    def _load(self, run_id, candidate_id, *, trade_only=False):
        from runtime_transport.rust_core_bridge import run_cash_analysis_via_cli

        self.run, self.candidate = run_id, candidate_id
        self.package = self.service.registry.result_packages
        self.snapshot = self.service.registry.resolve_run_paths(run_id)[
            "snapshot_dir"
        ].resolve()
        self.package.require_candidate(run_id, candidate_id)
        self.cash = self.service._cash_ledger_projection(run_id, candidate_id)
        if self.cash is None:
            raise ValueError("one validated cash ledger candidate required")
        self.sources = {"equity": [], "trade": []}
        self.refs = {"equity": [], "trade": []}
        canonical_path = self.snapshot / "canonical_result_bundle.json"
        canonical_record = self.verify(canonical_path, "trade")
        self.sources["equity"].append(canonical_record["content_hash"])
        self.refs["equity"].append(canonical_path.relative_to(self.snapshot).as_posix())
        canonical = self.json(canonical_path)
        self.native, report = self.validated_native(canonical, self.cash, run_id, candidate_id)
        equity, equity_reason = (None, "trade_only_view") if trade_only else self.equity()
        self.percentage_evidence = None
        self.position_intervals = None
        trade, trade_reason = self.trade()
        if equity is not None:
            rows = equity["valuations"]
            equity["score_window"] = dict(
                start_time_ns=rows[0]["observation_time_ns"],
                end_time_ns=rows[-1]["observation_time_ns"],
            )
            equity["position_intervals"] = self.position_intervals or dict(
                source_hash=None,
                intervals=None,
                unavailable_reason=trade_reason
                or "complete_verified_position_intervals_not_generated",
            )
            for digest, reference in zip(self.sources["trade"], self.refs["trade"]):
                if reference not in self.refs["equity"]:
                    self.sources["equity"].append(digest)
                    self.refs["equity"].append(reference)
        payload = dict(
            equity=equity, trade=trade, percentage_evidence=self.percentage_evidence
        )
        if len(json.dumps(payload).encode()) > self.MAX_INPUT_BYTES:
            raise ValueError("cash analysis input budget exceeded")
        projected = run_cash_analysis_via_cli(payload, timeout=30)
        for name, inp, reason in (
            ("equity", equity, equity_reason),
            ("trade", trade, trade_reason),
        ):
            result = projected.get(name)
            if inp is None:
                if result is not None:
                    raise ValueError("Rust projected an absent population")
                projected[name] = dict(
                    schema_version="cash_" + name + "_report.v1",
                    available=False,
                    reason=reason,
                )
            else:
                expected = dict(
                    schema_version="cash_" + name + "_report.v1",
                    run_id=run_id,
                    candidate_id=candidate_id,
                    source_hash=inp["source_hash"],
                    currency=inp["currency"],
                    money_scale=inp["money_scale"],
                )
                if not isinstance(result, dict) or any(
                    result.get(k) != v for k, v in expected.items()
                ):
                    raise ValueError("Rust cash report identity differs")
                if name == "equity" and (
                    result["valuation_row_count"] != len(inp["valuations"])
                    or len(result["display_points"]) > 2000
                    or len(result["recovery_segments"]) > 20
                ):
                    raise ValueError("Rust equity report count/budget differs")
                if name == "equity":
                    if result.get("available"):
                        validate_maximum_drawdown_segment(
                            result.get("maximum_drawdown_segment"),
                            result["statistics"],
                            inp["valuations"],
                        )
                    elif result.get("maximum_drawdown_segment") is not None:
                        raise ValueError("Rust unavailable equity report carries maximum drawdown segment")
                if name == "trade" and (
                    result["cycle_row_count"] != len(inp["cycles"])
                    or result.get("positive_lorenz")
                    and len(result["positive_lorenz"]["display_points"]) > 201
                ):
                    raise ValueError("Rust trade report count/budget differs")
                if (
                    name == "trade"
                    and result.get("available")
                    and result["statistics"]["open_count"] != self.expected_open
                ):
                    raise ValueError("native open-cycle summary differs")
        response = dict(
            schema_version="cash_analysis.v1",
            run_id=run_id,
            candidate_id=candidate_id,
            request_hash=self.native["request_hash"],
            native_result_hash=report["result_hash"],
            source_bundle_id=self.native["source_bundle_id"],
            source_content_hash=self.native["source_content_hash"],
            result_type="cash_ledger_only",
            performance_claims=False,
            **projected,
            source_hashes=self.sources,
            artifact_source_refs=self.refs,
        )
        if len(json.dumps(response, allow_nan=False).encode()) > self.MAX_BYTES:
            raise ValueError("cash analysis output budget exceeded")
        return response

    @staticmethod
    def validated_native(canonical, cash, run_id, candidate_id):
        matches = [
            n
            for n in canonical.get("candidates", [])
            if n.get("strategy_id") == candidate_id
        ]
        if (
            canonical.get("artifact_type") != "cash_spot_bundle"
            or canonical.get("validation", {}).get("status") != "valid"
            or len(matches) != 1
        ):
            raise ValueError("cash canonical identity/validation differs")
        native = matches[0]
        report = native["run_validation"]["result_validation"]
        if (
            native.get("result_type") != "cash_spot"
            or report.get("status") != "valid"
            or report.get("result_hash") not in canonical["result_hashes"]
            or not re.fullmatch("[a-f0-9]{64}", str(report.get("result_hash", "")))
            or any(
                not re.fullmatch("[a-f0-9]{64}", str(native.get(k, "")))
                for k in ("request_hash", "source_content_hash")
            )
            or native["source_bundle_id"]
            != "mdbv3-sha256-" + native["source_content_hash"]
            or cash["validation"].get("run_id") != run_id
            or cash["validation"].get("candidate_id") != candidate_id
            or any(
                native[k] != cash["validation"][k]
                for k in ("source_bundle_id", "source_content_hash")
            )
        ):
            raise ValueError("native/ledger result/source identity differs")
        header = cash["candidate"].get("cash_valuation") or {}
        if header and any(
            header.get(k) != native[k]
            for k in ("request_hash", "source_bundle_id", "source_content_hash")
        ):
            raise ValueError("candidate request/source differs")
        return native, report

    @staticmethod
    def summary(response):
        """Project a validated full Rust report without altering its statistics."""
        result = {key: value for key, value in response.items() if key not in ("equity", "trade")}
        for name in ("equity", "trade"):
            report = response[name]
            keys = ("schema_version", "available", "reason", "run_id", "candidate_id", "scope",
                    "source_hash", "currency", "money_scale", "valuation_row_count", "cycle_row_count",
                    "statistics", "exposure", "cycle_metrics", "percentage_analysis")
            result[name] = {key: report[key] for key in keys if key in report}
        result["delivery_view"] = "summary"
        return result

    def verify(self, path, population):
        path = Path(path)
        path.resolve().relative_to(self.snapshot)
        record = self.package.verify_artifact_path(self.run, path)
        reference = path.relative_to(self.snapshot).as_posix()
        if reference not in self.refs[population]:
            self.sources[population].append(record["content_hash"])
            self.refs[population].append(reference)
        return record

    def require(self, kind, population):
        record, path = self.package.require_candidate_artifact(
            self.run, self.candidate, (kind,)
        )
        verified = self.verify(path, population)
        return record, path, verified

    def json(self, path, *, max_bytes=512 * 1024):
        if Path(io_path(path)).stat().st_size > max_bytes:
            budget = "metadata" if max_bytes == 512 * 1024 else "input"
            raise ValueError(f"cash report {budget} budget exceeded")
        return json.loads(read_text(path, encoding="utf-8"))

    def by_hash(self, digest, population, native_locator):
        # A metrics copy may have identical bytes. Bind BOTH the canonical
        # run-local locator and formal hash, then resolve the committed record.
        locator = Path(native_locator).resolve()
        locator.relative_to(self.snapshot)
        relative = locator.relative_to(self.package.app_root.resolve()).as_posix()
        records = [
            r
            for r in self.package.load_committed(self.run)["artifacts"]
            if r["content_hash"] == digest and r["relative_path"] == relative
        ]
        if len(records) != 1:
            raise ValueError("formal source hash is not uniquely published")
        path = self.package.app_root / records[0]["relative_path"]
        self.verify(path, population)
        return path

    def equity(self):
        locator = self.native.get("table_paths", {}).get("equity_curve")
        if not locator:
            return None, "formal_performance_not_generated"
        curve_locator = Path(locator)
        curve_locator.resolve().relative_to(self.snapshot)
        try:
            self.package.require_artifact_path(self.run, curve_locator)
            self.package.require_artifact_path(
                self.run, curve_locator.parent / "cash_performance.v1.json"
            )
        except ResultPackageError as exc:
            if exc.code == "artifact_locator":
                return None, "formal_performance_not_generated"
            raise
        performance_probe = curve_locator.parent / "cash_performance.v1.json"
        self.verify(performance_probe, "equity")
        formal = self.json(performance_probe, max_bytes=self.MAX_INPUT_BYTES)
        if (
            formal.get("candidate_id") != self.candidate
            or formal.get("result_hash")
            != self.native["run_validation"]["result_validation"]["result_hash"]
            or any(
                formal.get(k) != self.native[k]
                for k in ("request_hash", "source_bundle_id", "source_content_hash")
            )
        ):
            raise ValueError("formal cash performance native identity differs")
        header = self.cash["candidate"].get("cash_valuation") or {}
        if (
            formal.get("currency") != header.get("currency", formal.get("currency"))
            or type(formal.get("money_scale")) is not int
        ):
            raise ValueError("formal cash performance currency/scale differs")
        if formal.get("opening_cash_atoms") is None:
            return None, "formal_opening_anchor_not_generated"
        # Existing C1 reader verifies formal result/request/source/curve hashes.
        _, link = self.service._cash_verified_performance_link(
            self.run, self.candidate, self.cash
        )
        if not link["available"]:
            if link["status"] == "error":
                raise ValueError("formal cash performance identity is invalid")
            return None, "formal_performance_not_generated"
        performance_path = self.by_hash(
            link["performance_source_hash"], "equity", performance_probe
        )
        curve_path = self.by_hash(link["curve_source_hash"], "equity", curve_locator)
        # by_hash reverified the same run-local artifact; reuse its parsed content.
        if performance_path.resolve() != performance_probe.resolve():
            raise ValueError("formal cash performance locator differs")
        performance = formal
        if (
            performance.get("projection_policy")
            != "opening_cash_then_exact_raw_close_nav.v1"
        ):
            return None, "unsupported_formal_anchor_policy"
        if performance.get("opening_cash_atoms") is None:
            return None, "formal_opening_anchor_not_generated"
        anchor = performance["opening_cash_atoms"]
        if not -(2**63) <= self.exact(anchor) < 2**63:
            return None, "opening_anchor_exceeds_report_i64_basis"
        valuation = self.service.cash_valuation_detail_contract
        sr, sp, sv = self.require(valuation.SUMMARY_ARTIFACT, "equity")
        _, smp, _ = self.require(valuation.SUMMARY_MANIFEST_ARTIFACT, "equity")
        vr, vp, vv = self.require(valuation.SERIES_ARTIFACT, "equity")
        _, vmp, vmv = self.require(valuation.SERIES_MANIFEST_ARTIFACT, "equity")
        summary = self.json(sp)
        count = valuation._validate_provenance(
            summary=summary,
            summary_manifest=self.json(smp),
            series_manifest=self.json(vmp),
            run_id=self.run,
            candidate_id=self.candidate,
            summary_hash=sv["content_hash"],
            summary_record=sr,
            series_record=vr,
            series_hash=vv["content_hash"],
            series_manifest_hash=vmv["content_hash"],
        )
        if performance["nav_source_sha256"] != vv["content_hash"].removeprefix(
            "sha256:"
        ) or any(
            summary[k] != link[k]
            for k in (
                "candidate_id",
                "request_hash",
                "source_bundle_id",
                "source_content_hash",
                "currency",
            )
        ):
            raise ValueError("formal performance/valuation binding differs")
        if count + 1 > 200000:
            return None, "valuation_budget_exceeded"
        curve, nav = pq.ParquetFile(io_path(curve_path)), pq.ParquetFile(io_path(vp))
        if (
            curve.metadata.num_rows != count + 1
            or count + 1 != link["curve_row_count"]
            or nav.metadata.num_rows != count
        ):
            raise ValueError("formal anchor/curve/NAV counts differ")
        labels = (
            r
            for b in curve.iter_batches(
                batch_size=200, columns=["Time", "Session_label", "Backtest_id"]
            )
            for r in b.to_pylist()
        )

        def time_label(row):
            if row["Backtest_id"] != self.candidate or not re.fullmatch(
                r"\d{4}-\d{2}-\d{2}", row["Session_label"]
            ):
                raise ValueError("formal curve candidate/session differs")
            return self.ns(row["Time"]), row["Session_label"]

        first_time, first_label = time_label(next(labels))
        rows = [
            dict(
                observation_time_ns=first_time,
                session_label=first_label,
                opening_equity_anchor=True,
                equity_atoms=anchor,
            )
        ]
        seen, prior_time, prior_sequence = set(), int(first_time), None
        for batch in nav.iter_batches(
            batch_size=200,
            columns=[
                "stable_mark_event_id",
                "source_row_id",
                "sequence_decimal",
                "event_time_ns",
                "available_time_ns",
                "nav_atoms",
                "currency",
            ],
        ):
            for raw in batch.to_pylist():
                time, label = time_label(next(labels))
                ns, seq, atoms = (
                    self.exact(raw[k])
                    for k in ("event_time_ns", "sequence_decimal", "nav_atoms")
                )
                if (
                    time != raw["event_time_ns"]
                    or raw["currency"] != link["currency"]
                    or ns < prior_time
                    or self.exact(raw["available_time_ns"]) < ns
                    or prior_sequence is not None
                    and seq <= prior_sequence
                    or raw["source_row_id"] in seen
                    or not raw["source_row_id"]
                    or not self._mark_matches_request(raw["stable_mark_event_id"], self.native["request_id"])
                ):
                    raise ValueError("native valuation identity/order differs")
                if not -(2**63) <= atoms < 2**63:
                    return None, "nav_atoms_exceed_report_i64_basis"
                seen.add(raw["source_row_id"])
                prior_time, prior_sequence = ns, seq
                rows.append(
                    dict(
                        observation_time_ns=time,
                        session_label=label,
                        opening_equity_anchor=False,
                        equity_atoms=raw["nav_atoms"],
                    )
                )
        if (
            len(rows) != count + 1
            or next(labels, None) is not None
            or rows[-1]["equity_atoms"] != summary["final_nav_atoms"]
            or count > 0
            and (
                rows[1]["session_label"] != summary["window_start"]
                or rows[-1]["session_label"] != summary["window_end"]
            )
        ):
            raise ValueError("complete native valuation population differs")
        return dict(
            run_id=self.run,
            candidate_id=self.candidate,
            source_hash=vv["content_hash"],
            currency=link["currency"],
            money_scale=link["money_scale"],
            valuations=rows,
        ), None

    def financial_evidence(self, path, fills):
        """Losslessly bind verified financial event order to the fill projection."""
        table = pq.ParquetFile(io_path(path))
        if (
            table.metadata.num_rows > 250000
            or Path(io_path(path)).stat().st_size > self.MAX_INPUT_BYTES
        ):
            raise OverflowError("financial evidence scan budget exceeded")
        required = {
            "stable_event_id",
            "event_order",
            "fill_id",
            "event_kind",
            "effective_time_decimal",
            "sequence_decimal",
            "canonical_payload",
        }
        if set(table.schema_arrow.names) != required:
            raise ValueError("financial event schema differs")
        by_id = {f["fill_id"]: f for f in fills}
        if len(by_id) != len(fills):
            raise ValueError("financial fill identity duplicated")
        seen, bound, splits = set(), set(), []
        previous_order, previous_key, previous_fill_order, retained, scanned = (
            0,
            None,
            0,
            0,
            0,
        )
        for batch in table.iter_batches(batch_size=200):
            columns = batch.to_pydict()
            for event, event_order, fill_id, event_kind, effective_time, sequence, canonical_payload in zip(
                *(columns[name] for name in (
                    "stable_event_id", "event_order", "fill_id", "event_kind",
                    "effective_time_decimal", "sequence_decimal", "canonical_payload",
                ))
            ):
                size = len(canonical_payload.encode())
                scanned += size
                if size > 1024 * 1024 or scanned > 256 * 1024 * 1024:
                    raise OverflowError("financial event payload budget exceeded")
                value = json.loads(canonical_payload)
                key = (
                    self.exact(effective_time),
                    self.exact(sequence),
                )
                if (
                    not isinstance(event, str)
                    or not event
                    or event in seen
                    or event_order != previous_order + 1
                    or previous_key is not None
                    and key <= previous_key
                    or value.get("schema") != "cash_financial_event.v1"
                    or value.get("event_id") != event
                    or value.get("event_kind") != event_kind
                    or value.get("fill_id") != fill_id
                    or value.get("effective_time_decimal")
                    != effective_time
                    or value.get("sequence_decimal") != sequence
                    or not value.get("scope_key")
                    or value.get("domain_key") != value["scope_key"] + ":event:" + event
                ):
                    raise ValueError("financial event identity/order differs")
                seen.add(event)
                previous_order, previous_key = event_order, key
                if event_kind == "fill":
                    fill = by_id.get(fill_id)
                    mapping = {
                        "event_id": "event_id",
                        "instrument": "instrument",
                        "order_id": "order_id",
                        "event_time_ns": "effective_time_decimal",
                        "sequence_decimal": "sequence_decimal",
                        "side": "side",
                        "price_atoms": "price_decimal",
                        "quantity_atoms": "quantity_decimal",
                        "fee_atoms": "fee_decimal",
                    }
                    if (
                        fill is None
                        or event != fill_id
                        or event in bound
                        or any(fill.get(a) != value.get(b) for a, b in mapping.items())
                        or fill.get("record_order", previous_fill_order + 1)
                        <= previous_fill_order
                    ):
                        raise ValueError("financial fill exact-set/order differs")
                    bound.add(event)
                    previous_fill_order = fill.get(
                        "record_order", previous_fill_order + 1
                    )
                    fill["financial_order"] = event_order
                elif fill_id is not None:
                    raise ValueError("financial fill kind differs")
                action = value.get("corporate_action") or {}
                if (
                    event_kind == "corporate_action"
                    and action.get("kind") == "split"
                ):
                    split = {
                        k: action.get(k)
                        for k in (
                            "source_action_id",
                            "source_row_id",
                            "eligible_quantity_atoms",
                            "split_numerator",
                            "split_denominator",
                        )
                    }
                    split.update(
                        event_id=event,
                        instrument=value.get("instrument"),
                        event_time_ns=effective_time,
                        financial_order=event_order,
                    )
                    retained += len(json.dumps(split).encode())
                    if len(splits) >= 80000 or retained > 32 * 1024 * 1024:
                        raise OverflowError("financial split evidence budget exceeded")
                    splits.append(split)
        if bound != set(by_id):
            raise ValueError("financial fill population differs")
        return splits

    def trade(self):
        try:
            record, path, verified = self.require(
                "cash_execution_projection.v1", "trade"
            )
        except ResultPackageError as exc:
            if exc.code == "artifact_locator":
                return None, "native_cycle_projection_not_generated"
            raise
        _, mp, _ = self.require("cash_execution_projection_manifest.v1", "trade")
        _, fp, fv = self.require("cash_financial_events.v1", "trade")
        manifest = self.json(mp)
        table = pq.ParquetFile(io_path(path))
        if set(table.schema_arrow.names) != {
            "Backtest_id",
            "record_order",
            "record_kind",
            "event_id",
            "order_id",
            "fill_id",
            "cycle_id",
            "projection_json",
        }:
            raise ValueError("native projection schema differs")
        if (
            manifest.get("schema_version") != "cash_execution_projection.v1"
            or manifest.get("candidate_id") != self.candidate
            or manifest.get("run_id")
            != artifact_run_id_from_canonical_id(self.candidate)
            or manifest.get("artifact_file_sha256")
            != verified["content_hash"].removeprefix("sha256:")
            or manifest.get("financial_artifact_sha256")
            != fv["content_hash"].removeprefix("sha256:")
            or manifest.get("input_key") != self.native["source_content_hash"]
            or manifest.get("row_count") != table.metadata.num_rows
            or record.get("row_count") != table.metadata.num_rows
        ):
            raise ValueError("native cycle projection binding differs")
        if (
            table.metadata.num_rows > 250000
            or Path(io_path(path)).stat().st_size > self.MAX_INPUT_BYTES
        ):
            return None, "projection_scan_budget_exceeded"
        declared = {
            a["artifact_type"]: a["sha256"]
            for a in self.cash["validation"]["artifacts"]
        }
        if (
            verified["content_hash"].removeprefix("sha256:")
            != declared["cash_execution_projection.v1"]
            or fv["content_hash"].removeprefix("sha256:")
            != declared["cash_financial_events.v1"]
        ):
            raise ValueError("projection/financial hashes differ from ledger proof")
        cycles, ids, currencies, scales = [], set(), set(), set()
        intervals = []
        evidence_cycles, evidence_fills, fill_ids = [], [], set()
        evidence_bytes, evidence_fill_count, percentage_budget_exceeded = 0, 0, False
        previous = 0
        for batch in table.iter_batches(batch_size=200):
            for row in batch.to_pylist():
                if (
                    row["Backtest_id"] != self.candidate
                    or row["record_order"] != previous + 1
                ):
                    raise ValueError("native projection identity/order differs")
                previous += 1
                value = json.loads(row["projection_json"])
                if row["record_kind"] == "fill":
                    if (
                        not isinstance(row["fill_id"], str)
                        or not row["fill_id"]
                        or row["fill_id"] in fill_ids
                        or value.get("fill_id") != row["fill_id"]
                        or value.get("event_id") != row["event_id"]
                        or row["event_id"] != row["fill_id"]
                        or value.get("order_id") != row["order_id"]
                        or value.get("cycle_id") != row["cycle_id"]
                    ):
                        raise ValueError("native fill exact-set differs")
                    fill_ids.add(row["fill_id"])
                    evidence_fill_count += 1
                    evidence_bytes += len(row["projection_json"].encode())
                    if (
                        not percentage_budget_exceeded
                        and evidence_fill_count <= 80000
                        and evidence_bytes <= 32 * 1024 * 1024
                    ):
                        evidence_fills.append(
                            {**value, "record_order": row["record_order"]}
                        )
                    else:
                        percentage_budget_exceeded = True
                        evidence_fills.clear()
                        evidence_cycles.clear()
                if row["record_kind"] not in ("completed_cycle", "open_cycle"):
                    continue
                completed = row["record_kind"] == "completed_cycle"
                if (
                    type(value["completed"]) is not bool
                    or value["completed"] != completed
                    or value["cycle_id"] != row["cycle_id"]
                    or (value.get("instrument"), value["cycle_id"]) in ids
                    or value.get("event_id") != row["event_id"]
                    or value.get("fill_id") != row["fill_id"]
                    or value.get("order_id") != row["order_id"]
                ):
                    raise ValueError("native cycle exact-set differs")
                ids.add((value.get("instrument"), value["cycle_id"]))
                currencies.add(value["currency"])
                scales.add(value["money_scale"])
                evidence_bytes += len(row["projection_json"].encode())
                if (
                    not percentage_budget_exceeded
                    and evidence_bytes <= 32 * 1024 * 1024
                ):
                    evidence_cycles.append(value)
                else:
                    percentage_budget_exceeded = True
                    evidence_fills.clear()
                    evidence_cycles.clear()
                entered = self.exact(value["entry_time_ns"])
                if (
                    completed
                    and self.exact(value["exit_time_ns"]) < entered
                    or not completed
                    and value.get("exit_time_ns") is not None
                ):
                    raise ValueError("native cycle completion time differs")
                atoms = self.exact(value["net_realized_atoms"])
                if not -(2**63) <= atoms < 2**63:
                    return None, "cycle_atoms_exceed_report_i64_basis"
                intervals.append(
                    {
                        key: value.get(key)
                        for key in (
                            "instrument",
                            "cycle_id",
                            "entry_time_ns",
                            "exit_time_ns",
                            "completed",
                        )
                    }
                )
                cycles.append(
                    dict(
                        completed=completed,
                        net_realized_atoms=value["net_realized_atoms"],
                    )
                )
                if len(cycles) > 20000:
                    return None, "cycle_budget_exceeded"
        if not cycles:
            declared = manifest.get("trade_summary", {})
            if (
                evidence_fill_count == 0
                and self.native["run_validation"]["result_validation"][
                    "table_row_counts"
                ].get("fill_lineage")
                == 0
                and declared.get("available") is True
                and all(
                    type(declared.get(k)) is int and declared[k] == 0
                    for k in ("completed_count", "open_count")
                )
            ):
                self.position_intervals = dict(
                    source_hash=verified["content_hash"],
                    intervals=[],
                    unavailable_reason=None,
                )
            return None, "empty_cycle_population_not_attested"
        if len(currencies) != 1 or len(scales) != 1:
            raise ValueError("cycle currencies/scales differ")
        currency, scale = next(iter(currencies)), next(iter(scales))
        header = self.cash["candidate"].get("cash_valuation") or {}
        if header.get("currency", currency) != currency:
            raise ValueError("native cycle currency differs from candidate")
        summary = manifest["trade_summary"]
        if (
            summary.get("net_source")
            != "original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1"
        ):
            return None, "unsupported_native_cycle_net_basis"
        if (
            summary.get("available") is not True
            or type(scale) is not int
            or not 0 <= scale <= 18
            or any(
                type(summary.get(k)) is not int or summary[k] < 0
                for k in ("completed_count", "winning_count", "open_count")
            )
        ):
            raise ValueError("native trade summary/scale unavailable")
        lineage = [
            a
            for a in self.cash["validation"]["artifacts"]
            if a["artifact_type"] == "cash_fill_lineage.v1"
        ]
        if lineage and (
            len(lineage) != 1 or lineage[0].get("row_count") != evidence_fill_count
        ):
            raise ValueError("native fill count differs from validated lineage")
        self.percentage_evidence = dict(
            source_hashes=dict(
                cycles=verified["content_hash"],
                fills=verified["content_hash"],
                financial=fv["content_hash"],
            ),
            cycles=evidence_cycles,
            fills=evidence_fills,
            fill_row_count=len(evidence_fills),
        )
        if not percentage_budget_exceeded:
            try:
                self.percentage_evidence["splits"] = self.financial_evidence(
                    fp, evidence_fills
                )
            except OverflowError:
                percentage_budget_exceeded = True
        if (
            percentage_budget_exceeded
            or len(json.dumps(self.percentage_evidence).encode()) > 32 * 1024 * 1024
        ):
            self.percentage_evidence = dict(
                unavailable_reason="percentage_input_budget_exceeded"
            )
        if (
            sum(value["completed"] for value in intervals) != summary["completed_count"]
            or sum(not value["completed"] for value in intervals)
            != summary["open_count"]
        ):
            raise ValueError("native exposure cycle population differs")
        self.position_intervals = dict(
            source_hash=verified["content_hash"],
            intervals=intervals,
            unavailable_reason=None,
        )
        self.expected_open = summary["open_count"]
        return dict(
            run_id=self.run,
            candidate_id=self.candidate,
            source_hash=verified["content_hash"],
            currency=currency,
            money_scale=scale,
            expected_summary={
                k: summary[k]
                for k in (
                    "completed_count",
                    "winning_count",
                    "completed_net_realized_atoms",
                )
            },
            cycles=cycles,
        ), None
