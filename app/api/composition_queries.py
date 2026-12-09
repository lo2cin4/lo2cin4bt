"""Committed composition views: verified I/O only, never financial calculations.

Catalogs enumerate every committed candidate, not the overview top-N. Tables
are scanned in bounded Arrow batches; browser projections never feed metrics.
"""

from __future__ import annotations

import hashlib
import json
import threading
from contextlib import contextmanager
from tempfile import SpooledTemporaryFile
from typing import Any

import pyarrow as pa
import pyarrow.csv as arrow_csv
import pyarrow.parquet as pq

from app.runtime.composition_service import OUTPUT_ROLES
from app.runtime.composition_saved_results import SavedCompositionResults, ANALYSIS_OUTPUT_ROLES
from app.runtime.composition_sources import (
    CompositionSources,
    validate_composition_run_id,
)
from app.runtime.registry import AppRegistry
from app.runtime.file_generation import FileGenerations
from app.runtime.strategy_series import load_strategy_series_identity
from .candidate_parameter_catalog import (
    candidate_parameter_rows,
    matches_candidate_query,
    matches_text_query,
)
from .read_side_projection import ReadEvidence


def page_result(rows, page: int, page_size: int) -> dict[str, Any]:
    if type(page) is not int or page < 1 or page_size not in {10, 20, 50}:
        raise ValueError("Invalid pagination")
    start = (page - 1) * page_size
    result = {
        "rows": rows[start : start + page_size],
        "page": page,
        "page_size": page_size,
        "total_rows": len(rows),
    }
    if len(json.dumps(result, allow_nan=False).encode()) > 512 * 1024:
        raise ValueError("Composition catalog page exceeds response budget")
    return result


class CompositionQueries:
    def __init__(self, registry: AppRegistry):
        self.registry = registry
        self.packages = registry.result_packages
        self.sources = CompositionSources(self.packages)
        self._projection_cache = {}
        self._projection_lock = threading.Lock()
        self._projection_key_locks: dict[Any, threading.Lock] = {}

    @staticmethod
    def _run_order(row: dict[str, Any]) -> tuple[str, str]:
        return (str(row.get("created_at") or ""), str(row.get("run_id") or ""))

    def _source_run_projection(
        self,
        rows: list[dict[str, Any]],
        query: str,
        include_history: bool,
    ) -> list[dict[str, Any]]:
        grouped: dict[str, list[dict[str, Any]]] = {}
        for row in rows:
            grouped.setdefault(str(row["series_id"]), []).append(row)
        groups = []
        for members in grouped.values():
            members.sort(key=self._run_order, reverse=True)
            count = len(members)
            projected = [
                {
                    **member,
                    "history_count": count,
                    "is_latest": index == 0,
                    "series_rank": index + 1,
                    "latest_run_id": members[0]["run_id"],
                }
                for index, member in enumerate(members)
            ]
            groups.append(projected)
        groups.sort(key=lambda group: self._run_order(group[0]), reverse=True)

        if include_history:
            return [
                row
                for group in groups
                for row in group
                if matches_text_query((row["label"], row["run_id"]), query)
            ]
        return [
            group[0]
            for group in groups
            if any(
                matches_text_query((row["label"], row["run_id"]), query)
                for row in group
            )
        ]

    def runs(
        self,
        kind: str,
        query: str,
        page: int,
        page_size: int,
        include_history: bool = False,
    ):
        if kind not in {"sources", "results"}:
            raise ValueError("Unknown composition catalog")
        if type(include_history) is not bool:
            raise ValueError("Invalid history selection")
        allowed = (
            {"single_backtest", "parameter_matrix"}
            if kind == "sources"
            else {"strategy_composition", "strategy_composition_analysis"}
        )
        rows = []
        # The ordinary registry's recent-100 cache must not restrict this catalog.
        for path in self.packages.package_root.glob("*.json"):
            validate_composition_run_id(path.stem)
            package = self.packages.load_committed(path.stem)
            if package["workflow"] not in allowed:
                continue
            entry = self.registry.load_registry_entry(path.stem)
            label = str(
                entry.get("display_label") or entry.get("semantic_label") or path.stem
            )
            if kind == "results" and not matches_text_query((label, path.stem), query):
                continue
            series = load_strategy_series_identity(self.registry, path.stem)
            series_id = series.series_id
            series_status = series.status
            if kind == "sources" and (
                series.status != "verified" or series.workflow != package["workflow"]
            ):
                # A mismatched snapshot is never allowed to merge two runs.
                series_id = "isolated-package-sha256:" + hashlib.sha256(
                    path.stem.encode("utf-8")
                ).hexdigest()
                series_status = "isolated"
            rows.append(
                {
                    "run_id": path.stem,
                    "label": label,
                    "created_at": entry.get("created_at", ""),
                    "candidate_count": len(package["candidates"]),
                    "workflow": package["workflow"],
                    "series_id": series_id,
                    "series_status": series_status,
                }
            )
        if kind == "sources":
            rows = self._source_run_projection(rows, query, include_history)
        else:
            rows.sort(key=self._run_order, reverse=True)
            rows = [
                {
                    **row,
                    "history_count": 1,
                    "is_latest": True,
                    "series_rank": 1,
                    "latest_run_id": row["run_id"],
                }
                for row in rows
            ]
        return page_result(rows, page, page_size)

    def candidates(self, run_id: str, query: str, page: int, page_size: int):
        validate_composition_run_id(run_id)
        page_result([], page, page_size)
        package = self.packages.load_committed(run_id)
        if package["workflow"] not in {"single_backtest", "parameter_matrix"}:
            raise ValueError("Only saved backtest candidates can be selected")
        entry = self.registry.load_registry_entry(run_id)
        rows = candidate_parameter_rows(
            package,
            lambda record: self.sources._json(run_id, record),
            str(entry.get("display_label") or entry.get("semantic_label") or ""),
        )
        return page_result(
            [row for row in rows if matches_candidate_query(row, query)],
            page,
            page_size,
        )

    def selection(self, run_id: str, candidate_id: str, *, publish_read_side: bool = False):
        evidence = (
            self._selection_evidence(run_id, candidate_id)
            if publish_read_side else None
        )
        source = self.sources.describe(run_id, candidate_id, 10000)
        output = {
            key: source[key]
            for key in (
                "identity",
                "valuation_currency",
                "period_seconds",
                "daily",
                "calendar_id",
                "symbols",
            )
        }
        if evidence is not None:
            key = hashlib.sha256(
                json.dumps([run_id, candidate_id], ensure_ascii=False, separators=(",", ":")).encode()
            ).hexdigest()
            evidence.publish(FileGenerations(), "composition_source", key, output)
        return output

    def _selection_evidence(self, run_id: str, candidate_id: str) -> ReadEvidence | None:
        # Capture candidate checks, optional index lookups and all committed
        # paths before admission. Only a stable, successful read is published.
        if not candidate_id.isascii():
            return None
        try:
            validate_composition_run_id(run_id)
            before = FileGenerations()
            repo = self.registry.repo_root
            commit = self.packages.commit_path(run_id)
            if ReadEvidence.capture(repo, {commit}, before) is None or before.file(commit) is None:
                return None
            package = self.packages.load_committed(run_id)
            if len(package["artifacts"]) > 2048:
                return None
            managed = self.packages.app_root
            paths = {managed / record["relative_path"] for record in package["artifacts"]}
            evidence = ReadEvidence.capture(repo, paths | {commit}, before)
            if evidence is None or any(entry is None for entry in evidence.generation[1]):
                return None
            return evidence
        except (ValueError, OSError):
            return None

    def analysis_selection(self, run_id: str):
        return SavedCompositionResults(self.registry).selection(run_id)

    def manifest(self, run_id: str):
        validate_composition_run_id(run_id)
        package = self.packages.load_committed(run_id)
        analysis = package["workflow"] == "strategy_composition_analysis"
        if package["workflow"] not in {"strategy_composition", "strategy_composition_analysis"}:
            raise ValueError("Not a committed composition")
        record, _ = self.packages.require_candidate_artifact(
            run_id, "composition", {"composition_analysis_manifest" if analysis else "composition_manifest"}
        )
        if record["size_bytes"] > (256 if analysis else 128) * 1024:
            raise ValueError("Composition metadata exceeds budget")
        manifest = self.sources._json(run_id, record)
        schema = manifest.get("schema_version")
        expected_roles = ANALYSIS_OUTPUT_ROLES if analysis else (
            OUTPUT_ROLES | {"composition_period_cash_attribution"}
            if schema == "strategy_composition_bundle.v2" else OUTPUT_ROLES
        )
        if (
            isinstance(manifest.get("benchmark"), dict)
            and (analysis or schema == "strategy_composition_bundle.v2")
            and "composition_benchmark_alignment" in manifest.get("artifacts", {})
        ):
            expected_roles = expected_roles | {"composition_benchmark_alignment"}
        allowed_schemas = {"strategy_composition_analysis_bundle.v2"} if analysis else {
            "strategy_composition_bundle.v1", "strategy_composition_bundle.v2"
        }
        if (
            schema not in allowed_schemas
            or manifest.get("run_id") != run_id
            or manifest.get("validation", {}).get("status") != "valid"
            or set(manifest.get("artifacts", {})) != expected_roles
            or (analysis and manifest.get("execution_mode") != "analyze_saved")
            or (schema == "strategy_composition_bundle.v2" and manifest.get("execution_mode") != "reconfigure_new")
        ):
            raise ValueError("Invalid composition result manifest")
        return manifest

    def overview(self, run_id: str):
        manifest = self.manifest(run_id)
        # Do not send filesystem paths or source-file hash lists to the browser.
        output = {
            key: value
            for key, value in manifest.items()
            if key not in {"artifacts", "source_file_hashes", "status", "parent_package", "parent_manifest", "consumed_parent_roles"}
        }
        if isinstance(output.get("benchmark"), dict):
            output["benchmark"] = {k: v for k, v in output["benchmark"].items() if k != "consumed_hashes"}
        output["status"] = "completed"
        output["tables"] = {
            role: {"row_count": record["row_count"]}
            for role, record in manifest["artifacts"].items()
        }
        output["sources"] = [
            dict(
                identity=identity,
                label=str(
                    self.registry.load_registry_entry(identity["run_id"]).get(
                        "display_label"
                    )
                    or identity["candidate_id"]
                ),
            )
            for identity in manifest.get("identities", [])
        ]
        output["name"] = self.registry.load_registry_entry(run_id).get(
            "semantic_label", run_id
        )
        return output

    def _record(self, run_id: str, role: str):
        manifest = self.manifest(run_id)
        if role not in manifest["artifacts"]:
            raise ValueError("Unknown composition table")
        record, path = self.packages.require_candidate_artifact(
            run_id, "composition", {role}
        )
        declared = manifest["artifacts"][role]
        if any(
            record[key] != declared[key]
            for key in ("row_count", "size_bytes", "content_hash")
        ):
            raise ValueError("Composition table and commit disagree")
        if path.name != declared["file"] or record["size_bytes"] > 2 * 1024**3:
            raise ValueError("Composition table exceeds read contract")
        path = self.sources._path(run_id, path)
        return record, path

    @contextmanager
    def _table(self, run_id: str, role: str):
        record, path = self._record(run_id, role)
        with path.open("rb") as handle:
            # Hash the same descriptor used for Arrow reads, not another path.
            digest = hashlib.file_digest(handle, "sha256").hexdigest()
            if (
                "sha256:" + digest != record["content_hash"]
                or handle.tell() != record["size_bytes"]
            ):
                raise ValueError("Composition table integrity check failed")
            handle.seek(0)
            table = pq.ParquetFile(handle)
            meta = table.metadata
            if meta.num_rows != record["row_count"] or meta.num_rows > 10_000_000:
                raise ValueError("Composition table row count is invalid")
            if any(
                meta.row_group(i).total_byte_size > 64 * 1024**2
                for i in range(meta.num_row_groups)
            ):
                raise ValueError("Composition row group exceeds browser read budget")
            if any(pa.types.is_nested(field.type) for field in table.schema_arrow):
                raise ValueError("Composition tables must be flat")
            yield table, record

    def table_page(self, run_id: str, role: str, page: int, page_size: int):
        page_result([], page, page_size)
        start, end = (page - 1) * page_size, page * page_size
        rows, offset = [], 0
        with self._table(run_id, role) as (table, record):
            groups = []
            for group in range(table.metadata.num_row_groups):
                next_offset = offset + table.metadata.row_group(group).num_rows
                if next_offset > start and offset < end:
                    groups.append(group)
                if next_offset >= end:
                    break
                offset = next_offset
            offset = (
                sum(table.metadata.row_group(i).num_rows for i in range(groups[0]))
                if groups
                else 0
            )
            for batch in table.iter_batches(batch_size=512, row_groups=groups):
                next_offset = offset + batch.num_rows
                if next_offset > start and offset < end:
                    left = max(0, start - offset)
                    rows.extend(
                        batch.slice(
                            left, min(batch.num_rows, end - offset) - left
                        ).to_pylist()
                    )
                offset = next_offset
                if offset >= end:
                    break
            result = {
                "role": role,
                "columns": table.schema_arrow.names,
                "rows": rows,
                "page": page,
                "page_size": page_size,
                "total_rows": record["row_count"],
            }
        if len(json.dumps(result, allow_nan=False).encode()) > 512 * 1024:
            raise ValueError("Composition page exceeds response budget")
        return result

    def _benchmark_chart(self, run_id, times, manifest):
        if "composition_benchmark_alignment" not in manifest["artifacts"]:
            return []
        rows = []
        with self._table(run_id, "composition_benchmark_alignment") as (table, _):
            for batch in table.iter_batches(batch_size=512):
                rows.extend(row for row in batch.to_pylist() if row["time_ms"] in times)
                if len(rows) > 1500:
                    raise ValueError("Benchmark chart exceeds display budget")
        return rows

    def saved_projection(self, run_id: str):
        from runtime_transport.rust_core_bridge import project_saved_composition
        from runtime_contracts.windows_path_io import io_path

        overview = self.overview(run_id)
        analysis = overview.get("schema_version") == "strategy_composition_analysis_bundle.v2"
        periods = (overview.get("metrics", {}).get("periods_per_year") or {}).get("value")
        config = (overview.get("calculation") if analysis else overview.get("config")) or {}
        if not isinstance(periods, (int, float)) or periods <= 0 or "risk_free_rate_annual" not in config:
            raise ValueError("Saved projection unavailable: aligned period or calculation basis missing")
        equity_role = "composition_analysis_equity" if analysis else "composition_equity"
        attribution_role = "composition_analysis_trade_attribution" if analysis else "composition_trade_attribution"
        def reference(owner, role):
            record, path = self._record(owner, role)
            return self.sources._table(owner, path, record["row_count"])

        equity = reference(run_id, equity_role)
        attribution = reference(run_id, attribution_role)
        trade_owner = overview["parent"]["run_id"] if analysis else run_id
        trades = reference(trade_owner, "composition_trades")
        window = None
        if analysis:
            manifest = self.manifest(run_id)
            if trades != manifest["consumed_parent_roles"]["composition_trades"]:
                raise ValueError("Parent trades differ from the saved analysis input")
            window = tuple(overview["effective_window"][k] for k in ("start_time_ms", "end_time_ms"))
        expected_closed = (overview.get("analysis_cash_attribution") or overview.get("cash_attribution") or {}).get("closed_count")
        if type(expected_closed) is not int or expected_closed < 0:
            raise ValueError("Saved projection unavailable: closed count missing")
        trade_summary = overview.get("analysis_trade_statistics") or overview.get("trade_statistics") or {}
        key = (run_id, equity["content_hash"], trades["content_hash"], attribution["content_hash"], window,
               periods, config["risk_free_rate_annual"], expected_closed, trade_summary.get("included_count"))
        with self._projection_lock:
            cached = self._projection_cache.get(key)
            if cached is not None:
                return cached
            key_lock = self._projection_key_locks.get(key)
            if key_lock is None:
                key_lock = threading.Lock()
                self._projection_key_locks[key] = key_lock

        with key_lock:
            with self._projection_lock:
                cached = self._projection_cache.get(key)
                if cached is not None:
                    return cached
            payload = {
                "root": str(io_path(self.packages.app_root)),
                "equity": equity,
                "trades": trades,
                "attribution": attribution,
                "expected_closed_count": expected_closed,
                "periods_per_year": periods,
                "risk_free_rate": config["risk_free_rate_annual"],
            }
            if window:
                payload["trade_window"] = window
            result = project_saved_composition(payload)
            saved_metrics = overview.get("metrics") or {}
            for name in ("total_return", "max_drawdown"):
                expected = (saved_metrics.get(name) or {}).get("value")
                if (analysis and expected is None) or (
                    expected is not None and abs(result[name] - expected) > 1e-9
                ):
                    raise ValueError("Saved projection does not match " + name)
            if analysis:
                effective_window = overview.get("effective_window") or {}
                points = result.get("drawdown") or []
                if (
                    not points
                    or points[0]["time_ms"] != effective_window.get("start_time_ms")
                    or points[-1]["time_ms"] != effective_window.get("end_time_ms")
                ):
                    raise ValueError("Saved projection does not match effective window")
            if result["trade_count"] != trade_summary.get("included_count"):
                raise ValueError("Saved projection trade count differs from summary")
            with self._projection_lock:
                if len(self._projection_cache) >= 8:
                    self._projection_cache.pop(next(iter(self._projection_cache)))
                self._projection_cache[key] = result
                if len(self._projection_key_locks) > 64:
                    for stale_key in list(self._projection_key_locks):
                        if (
                            stale_key != key
                            and stale_key not in self._projection_cache
                            and not self._projection_key_locks[stale_key].locked()
                        ):
                            self._projection_key_locks.pop(stale_key, None)
                return result

    def charts(self, run_id: str):
        manifest = self.manifest(run_id)
        if manifest["schema_version"] == "strategy_composition_analysis_bundle.v2":
            count = manifest["artifacts"]["composition_analysis_equity"]["row_count"]
            if type(count) is not int or not 1 <= count <= 250000:
                raise ValueError("Invalid analysis observation count")
            display_count = min(count, 1500)
            indices = {0} if count == 1 else {i * (count - 1) // (display_count - 1) for i in range(display_count)}
            equity, offset = [], 0
            with self._table(run_id, "composition_analysis_equity") as (table, _):
                for batch in table.iter_batches(batch_size=512):
                    equity.extend(row for i, row in enumerate(batch.to_pylist(), offset) if i in indices)
                    offset += batch.num_rows
            return {"equity": equity, "sleeves": [],
                    **({"benchmark": self._benchmark_chart(run_id, {r["time_ms"] for r in equity}, manifest)} if "benchmark" in manifest else {}),
                    "correlations": manifest.get("correlations", []),
                    "rolling": manifest.get("rolling_correlations", []),
                    "source_observations": count, "display_observations": len(equity), "sampled": len(equity) < count}
        # Complete timestamp groups, bounded across all selected strategies.
        limit = min(1500, 6000 // (len(manifest["identities"]) + 1))
        count = manifest["observation_count"]
        if type(count) is not int or not 1 <= count <= 250000:
            raise ValueError("Invalid composition observation count")
        indices = {0} if count == 1 else {
            i * (count - 1) // (min(count, limit) - 1) for i in range(min(count, limit))
        }
        equity, offset = [], 0
        with self._table(run_id, "composition_equity") as (table, _):
            for batch in table.iter_batches(batch_size=512):
                equity.extend(
                    row
                    for i, row in enumerate(batch.to_pylist(), offset)
                    if i in indices
                )
                offset += batch.num_rows
        times = {row["time_ms"] for row in equity}
        sleeves = []
        with self._table(run_id, "composition_sleeves") as (table, _):
            for batch in table.iter_batches(batch_size=512):
                sleeves.extend(
                    row for row in batch.to_pylist() if row["time_ms"] in times
                )
                if len(sleeves) > 6000:
                    raise ValueError("Composition chart exceeds point budget")
        correlations, rolling = [], []
        with self._table(run_id, "composition_correlations") as (table, record):
            if record["row_count"] > 528:
                raise ValueError("Correlation matrix exceeds source limit")
            for batch in table.iter_batches(batch_size=512):
                correlations.extend(batch.to_pylist())
        with self._table(run_id, "composition_rolling") as (table, _):
            for batch in table.iter_batches(batch_size=512):
                rolling.extend(
                    row for row in batch.to_pylist() if row["time_ms"] in times
                )
                if len(rolling) > 6000:
                    raise ValueError("Rolling chart exceeds point budget")
        return {
            "equity": equity,
            **({"benchmark": self._benchmark_chart(run_id, times, manifest)} if "benchmark" in manifest else {}),
            "sleeves": sleeves,
            "correlations": correlations,
            "rolling": rolling,
            "source_observations": count,
            "display_observations": len(equity),
            "sampled": len(equity) < count,
        }

    def download(self, run_id: str, role: str):
        record, path = self._record(run_id, role)
        self.packages.verify_artifact_path(run_id, path)
        return path

    def download_equity_csv(self, run_id: str, role: str):
        if role not in {"composition_equity", "composition_analysis_equity"}:
            raise ValueError("CSV download requires a composition equity table")
        output = SpooledTemporaryFile(max_size=1024 * 1024, mode="w+b")
        try:
            with self._table(run_id, role) as (table, _):
                with arrow_csv.CSVWriter(output, table.schema_arrow) as writer:
                    for batch in table.iter_batches(batch_size=4096):
                        writer.write_batch(batch)
            output.seek(0)
            return output
        except BaseException:
            output.close()
            raise
