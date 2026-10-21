"""Composition control plane: reserve -> Rust files -> verify -> commit -> pin.

This service has no queue, worker pool, market fetches or financial calculations.
AppBatchScheduler owns the single execution lane. All failures before commit
release reservations; a committed result keeps its pins even after an I/O error.
"""

from __future__ import annotations

import hashlib
import json
import math
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

import pyarrow.parquet as pq

from runtime_transport.rust_core_bridge import run_strategy_composition_files
from .composition_saved_results import (
    ANALYSIS_JOB_SCHEMA,
    SavedCompositionResults,
    validate_analysis_job,
)
from .composition_sources import CompositionSources, validate_composition_run_id
from .registry import AppRegistry

JOB_SCHEMA = "strategy_composition_job.v1"
OUTPUT_ROLES = frozenset(
    {
        "composition_equity",
        "composition_sleeves",
        "composition_assets",
        "composition_transfers",
        "composition_calendar",
        "composition_correlations",
        "composition_rolling",
        "composition_trades",
        "composition_trade_attribution",
    }
)


def read_composition_job(path: Path) -> dict[str, Any]:
    with Path(path).open("rb") as handle:
        data = handle.read(128 * 1024 + 1)
    if len(data) > 128 * 1024:
        raise ValueError("Composition config exceeds metadata budget")
    job = json.loads(data)
    validate_composition_job(job)
    return job


def validate_composition_job(job: dict[str, Any]) -> None:
    if isinstance(job, dict) and job.get("schema_version") == ANALYSIS_JOB_SCHEMA:
        validate_analysis_job(job)
        return
    if (
        not isinstance(job, dict)
        or set(job) != {"schema_version", "name", "config", "sources"}
        or job["schema_version"] != JOB_SCHEMA
        or not isinstance(job["name"], str)
        or not 1 <= len(job["name"].strip()) <= 120
        or not isinstance(job["config"], dict)
        or not isinstance(job["sources"], list)
        or not 1 <= len(job["sources"]) <= 32
    ):
        raise ValueError("Invalid composition job config")
    if set(job["config"]) != {
        "schema_version",
        "mode",
        "rebalance_schedule",
        "rebalance_fee_bps",
        "risk_free_rate_annual",
        "rolling_window",
        "rolling_pairs",
        "valuation_mode",
    }:
        raise ValueError(
            "Composition requires the complete versioned calculation config"
        )
    seen = set()
    weight = 0
    for source in job["sources"]:
        if (
            not isinstance(source, dict)
            or set(source) != {"identity", "weight_bps"}
            or type(source["weight_bps"]) is not int
            or not 1 <= source["weight_bps"] <= 10000
        ):
            raise ValueError("Invalid composition source selection")
        identity = source["identity"]
        if (
            not isinstance(identity, dict)
            or set(identity)
            != {
                "run_id",
                "candidate_id",
                "result_hash",
                "parameter_hash",
                "data_version",
            }
            or any(
                not isinstance(v, str) or not v or len(v) > 512
                for v in identity.values()
            )
        ):
            raise ValueError("Invalid composition source identity")
        validate_composition_run_id(identity["run_id"])
        key = (identity["run_id"], identity["candidate_id"])
        if key in seen:
            raise ValueError("Duplicate composition source")
        seen.add(key)
        weight += source["weight_bps"]
    if weight != 10000:
        raise ValueError("Composition allocations must sum to 10000 bps")
    config = job["config"]
    mode, schedule = config["mode"], config["rebalance_schedule"]
    fee, rate, window = (
        config["rebalance_fee_bps"],
        config["risk_free_rate_annual"],
        config["rolling_window"],
    )
    if (
        config["schema_version"] != "strategy_composition.v1"
        or config["valuation_mode"] != "unconverted_return_index"
        or not isinstance(mode, str)
        or mode not in {"initial_only", "periodic"}
        or (schedule is not None and not isinstance(schedule, str))
        or type(fee) is not int
        or not 0 <= fee < 10000
        or type(rate) not in {int, float}
        or not math.isfinite(rate)
        or rate <= -1
        or type(window) is not int
        or not 3 <= window <= 10000
        or (mode == "initial_only" and (schedule is not None or fee != 0))
        or (
            mode == "periodic"
            and schedule
            not in {"every_observation", "daily", "monthly", "quarterly", "yearly"}
        )
    ):
        raise ValueError("Invalid composition mode, schedule, fee or metrics settings")
    pairs = config["rolling_pairs"]
    if not isinstance(pairs, list) or len(pairs) > 4:
        raise ValueError("Select at most four rolling correlation pairs")
    seen_pairs = set()
    for pair in pairs:
        if (
            not isinstance(pair, list)
            or len(pair) != 2
            or any(type(i) is not int for i in pair)
            or not 0 <= pair[0] < pair[1] < len(job["sources"])
            or tuple(pair) in seen_pairs
        ):
            raise ValueError("Invalid or duplicate rolling correlation pair")
        seen_pairs.add(tuple(pair))


class CompositionService:
    def __init__(self, registry: AppRegistry):
        self.registry = registry
        self.sources = CompositionSources(registry.result_packages)

    def run(
        self, job: dict[str, Any], emit: Callable[[str, str], None]
    ) -> dict[str, Any]:
        validate_composition_job(job)
        if job["schema_version"] == ANALYSIS_JOB_SCHEMA:
            return self._run_saved_analysis(job, emit)
        run_id = datetime.now(timezone.utc).strftime("%Y%m%d_") + uuid.uuid4().hex[:12]
        entry = {
            "run_id": run_id,
            "module": "composition",
            "workflow": "strategy_composition",
            "semantic_label": job["name"],
            "status": "running",
            "created_at": datetime.now(timezone.utc).isoformat(),
        }
        reserved = False
        committed = False
        descriptors = []
        try:
            emit("composition_preflight", "正在核對已儲存策略及來源版本")
            refs = [
                {
                    "run_id": source["identity"]["run_id"],
                    "candidate_id": source["identity"]["candidate_id"],
                    "content_hash": source["identity"]["result_hash"],
                }
                for source in job["sources"]
            ]
            selections = {
                (s["identity"]["run_id"], s["identity"]["candidate_id"]): s
                for s in job["sources"]
            }

            def verify(ref: dict[str, str]) -> None:
                emit("composition_preflight", "正在驗證來源身份、完整帳本與時間資料")
                selected = selections[(ref["run_id"], ref["candidate_id"])]
                descriptors.append(
                    self.sources.describe(
                        ref["run_id"],
                        ref["candidate_id"],
                        selected["weight_bps"],
                        expected_identity=selected["identity"],
                    )
                )

            self.registry.result_dependencies.reserve(
                run_id, refs, verify_source=verify
            )
            reserved = True
            self.registry.write_registry_entry(entry)
            response = run_strategy_composition_files(
                {
                    "schema_version": "strategy_composition_files.v1",
                    "app_root": str(self.sources.root),
                    "run_id": run_id,
                    "config": job["config"],
                    "sources": descriptors,
                },
                progress_callback=lambda event: emit(
                    "composition", str(event.get("message") or "正在計算策略組合")[:240]
                ),
            )
            emit("composition_publish", "正在驗證並儲存完整策略組合結果")
            artifacts = self._ready_artifacts(run_id, response, job, emit)
            # Last cancellation checkpoint. Publication is the commit point.
            emit("composition_publish", "完整資料已驗證，正在提交結果")
            self.registry.publish_result_package(
                run_id=run_id,
                workflow="strategy_composition",
                candidates=[{"candidate_id": "composition"}],
                artifacts=artifacts,
            )
            committed = True
            self.registry.result_dependencies.retain(run_id)
            entry["status"] = "completed"
            entry["completed_at"] = datetime.now(timezone.utc).isoformat()
            self.registry.write_registry_entry(entry)
            return {"run_id": run_id, "status": "completed", "module": "composition"}
        except BaseException as exc:
            # A published package is authoritative, even if a later registry
            # write fails. Reserved pins also survive a crash and block deletion.
            if reserved and not committed:
                self.registry.result_dependencies.release_reservation(run_id)
            if reserved:
                self.registry.write_registry_entry(
                    entry | {"status": "recovery_required" if committed else "failed"}
                )
            if hasattr(exc, "run_id"):
                exc.run_id = run_id
            raise

    def _ready_artifacts(
        self,
        run_id: str,
        response: dict[str, Any],
        job: dict[str, Any],
        emit: Callable[[str, str], None],
    ) -> list[dict[str, Any]]:
        is_v2 = job.get("execution_mode") == "reconfigure_new"
        directory = (
            self.sources.root
            / "run_snapshots"
            / run_id
            / "managed_artifacts"
            / "composition"
        )
        path = directory / "manifest.json"
        if (
            response.get("schema_version") != ("strategy_composition_bundle_ref.v2" if is_v2 else "strategy_composition_bundle_ref.v1")
            or response.get("status") != "artifacts_ready"
            or response.get("run_id") != run_id
            or self.registry.result_packages._filesystem_path(
                response.get("manifest_path", "")
            ).resolve()
            != path.resolve()
        ):
            raise ValueError(
                "Rust composition returned an invalid publication reference"
            )
        path = self.sources._path(run_id, path, require_committed=False)
        with path.open("rb") as handle:
            data = handle.read(128 * 1024 + 1)
        if len(data) > 128 * 1024 or "sha256:" + hashlib.sha256(
            data
        ).hexdigest() != response.get("content_hash"):
            raise ValueError("Composition manifest integrity check failed")
        manifest = json.loads(data)
        if job.get("schema_version") == ANALYSIS_JOB_SCHEMA:
            from .composition_benchmarks import verify_benchmark_publication
            verify_benchmark_publication(manifest, job)
        if (
            manifest.get("schema_version") != ("strategy_composition_bundle.v2" if is_v2 else "strategy_composition_bundle.v1")
            or manifest.get("status") != "artifacts_ready"
            or manifest.get("run_id") != run_id
            or manifest.get("validation", {}).get("status") != "valid"
            or manifest.get("config") != job["config"]
            or manifest.get("identities") != [s["identity"] for s in job["sources"]]
            or manifest.get("weights_bps") != [s["weight_bps"] for s in job["sources"]]
            or set(manifest.get("artifacts", {})) != ((OUTPUT_ROLES | {"composition_period_cash_attribution"} | ({"composition_benchmark_alignment"} if "benchmark" in job else set())) if is_v2 else OUTPUT_ROLES)
            or (is_v2 and (manifest.get("execution_mode") != "reconfigure_new"
                          or manifest.get("requested_window") != job["analysis_window"]
                          or manifest.get("calculation") != job["calculation"]
                          or manifest.get("initial_allocation_fee_policy") != "no_initial_allocation_fee"))
        ):
            raise ValueError(
                "Composition manifest identity or completeness check failed"
            )
        artifacts = [
            {
                "path": path,
                "artifact_type": "composition_manifest",
                "expected_content_hash": response["content_hash"],
                "expected_size_bytes": len(data),
                "schema_version": manifest["schema_version"],
                "row_count": 1,
                "candidate_id": "composition",
            }
        ]
        for role, record in manifest["artifacts"].items():
            emit("composition_publish", "正在核對完整資料表：" + role)
            table = directory / (role + ".parquet")
            if (
                record.get("file") != table.name
                or table.is_symlink()
                or not table.is_file()
            ):
                raise ValueError("Composition table path is invalid")
            table = self.sources._path(run_id, table, require_committed=False)
            digest = hashlib.sha256()
            size = 0
            with table.open("rb") as handle:
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    digest.update(chunk)
                    size += len(chunk)
                    if size % (16 * 1024 * 1024) == 0:
                        emit("composition_publish", "正在核對完整資料表：" + role)
            if (
                record.get("size_bytes") != size
                or record.get("content_hash") != "sha256:" + digest.hexdigest()
                or pq.ParquetFile(table).metadata.num_rows != record.get("row_count")
            ):
                raise ValueError("Composition table integrity check failed")
            artifacts.append(
                {
                    "path": table,
                    "artifact_type": role,
                    "expected_content_hash": record["content_hash"],
                    "expected_size_bytes": record["size_bytes"],
                    "schema_version": "strategy_composition_tables.v2" if is_v2 else "strategy_composition_tables.v1",
                    "row_count": record["row_count"],
                    "candidate_id": "composition",
                }
            )
        return artifacts

    def _run_saved_analysis(
        self, job: dict[str, Any], emit: Callable[[str, str], None]
    ) -> dict[str, Any]:
        run_id = datetime.now(timezone.utc).strftime("%Y%m%d_") + uuid.uuid4().hex[:12]
        entry = {
            "run_id": run_id,
            "module": "composition",
            "workflow": "strategy_composition" if job["execution_mode"] == "reconfigure_new" else "strategy_composition_analysis",
            "semantic_label": job["name"],
            "status": "running",
            "created_at": datetime.now(timezone.utc).isoformat(),
            "parent_run_id": job.get("saved_composition_identity", {}).get("run_id"),
        }
        saved = SavedCompositionResults(self.registry)
        reserved = False
        committed = False
        try:
            emit("composition_analysis_preflight", "正在核對已儲存組合、完整資料表與來源帳本")
            descriptor = saved.reserve_parent(run_id, job)
            reserved = True
            self.registry.write_registry_entry(entry)
            # The v2 symbol is loaded only for v2 jobs.  The v1 RPC and request
            # remain byte-for-byte on their existing path.
            from runtime_transport import rust_core_bridge

            response = rust_core_bridge.run_strategy_composition_analysis_files(
                descriptor | {"app_root": str(saved.root), "run_id": run_id},
                progress_callback=lambda event: emit(
                    "composition_analysis",
                    str(event.get("message") or "正在分析已儲存組合")[:240],
                ),
            )
            if (
                not isinstance(response, dict)
                or response.get("schema_version") != ("strategy_composition_bundle_ref.v2" if job["execution_mode"] == "reconfigure_new" else "strategy_composition_analysis_bundle_ref.v2")
                or response.get("run_id") != run_id
                or response.get("status") != "artifacts_ready"
            ):
                raise ValueError("Rust returned an invalid composition analysis reference")
            artifacts = (self._ready_artifacts(run_id, response, job, emit) if job["execution_mode"] == "reconfigure_new"
                         else saved.ready_analysis_artifacts(run_id, response, job, descriptor))
            emit("composition_analysis_publish", "正在提交已驗證分析結果")
            self.registry.publish_result_package(
                run_id=run_id, workflow=entry["workflow"],
                candidates=[{"candidate_id": "composition"}], artifacts=artifacts,
            )
            committed = True
            self.registry.result_dependencies.retain(run_id)
            self.registry.write_registry_entry(entry | {
                "status": "completed", "completed_at": datetime.now(timezone.utc).isoformat(),
            })
            return {"run_id": run_id, "status": "completed", "module": "composition"}
        except BaseException as exc:
            if reserved and not committed:
                self.registry.result_dependencies.release_reservation(run_id)
            if reserved:
                self.registry.write_registry_entry(entry | {"status": "recovery_required" if committed else "failed"})
            if hasattr(exc, "run_id"):
                exc.run_id = run_id
            raise
