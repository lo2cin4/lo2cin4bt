"""Bounded, verified ingress for saved-composition analysis jobs.

This module performs identity, artifact and dependency checks only.  It never
calculates returns, costs, holdings, attribution or portfolio metrics.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import re
import sqlite3
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from .composition_sources import CompositionSources, validate_composition_run_id

ANALYSIS_JOB_SCHEMA = "strategy_composition_job.v2"
ANALYSIS_CONFIG_SCHEMA = "strategy_composition_analysis.v2"
ANALYSIS_OUTPUT_ROLES = frozenset(
    {"composition_analysis_equity", "composition_analysis_trade_attribution"}
)
PARENT_REQUIRED_ROLES = frozenset(
    {
        "composition_equity",
        "composition_sleeves",
        "composition_assets",
        "composition_transfers",
        "composition_trades",
        "composition_trade_attribution",
    }
)
HASH = re.compile(r"sha256:[0-9a-f]{64}")
MAX_JOB_BYTES = 128 * 1024
MAX_PACKAGE_BYTES = 16 * 1024 * 1024
MAX_PARENT_ROWS = 250_000
INT64_MIN = -(1 << 63)
INT64_MAX = (1 << 63) - 1
COMPOSITION_OUTPUT_IDENTITY_ALGORITHM = "strategy_composition_output_identity.v1"


class SavedCompositionError(ValueError):
    def __init__(self, code: str, message: str, status: int = 409):
        super().__init__(message)
        self.code = code
        self.status = status


def _fail(code: str, message: str) -> None:
    raise SavedCompositionError(code, message)


def _finite_rate(value: Any) -> bool:
    if type(value) not in {int, float}:
        return False
    try:
        return math.isfinite(value) and value > -1
    except OverflowError:
        return False


def validate_analysis_job(job: dict[str, Any]) -> None:
    if isinstance(job, dict) and "benchmark" in job:
        from .composition_benchmarks import validate_benchmark_request
        validate_benchmark_request(job["benchmark"])
        validate_analysis_job({key: value for key, value in job.items() if key != "benchmark"})
        return
    if isinstance(job, dict) and job.get("execution_mode") == "reconfigure_new":
        if set(job) != {"schema_version", "name", "execution_mode", "sources", "config", "analysis_window", "calculation"}:
            raise ValueError("Invalid reconfiguration job fields")
        from .composition_service import validate_composition_job
        config = job["config"]
        if not isinstance(config, dict) or not _finite_rate(config.get("risk_free_rate_annual")):
            raise SavedCompositionError("composition_analysis_calculation_invalid", "Invalid reconfiguration rate", 400)
        validate_composition_job({"schema_version": "strategy_composition_job.v1", "name": job["name"],
                                  "sources": job["sources"], "config": config})
        validate_analysis_job({"schema_version": job["schema_version"], "name": job["name"],
            "execution_mode": "analyze_saved", "analysis_window": job["analysis_window"], "calculation": job["calculation"],
            "saved_composition_identity": {"run_id": "validation-only", "composition_output_hash": "sha256:" + "0"*64,
                "manifest_content_hash": "sha256:" + "0"*64, "result_package_hash": "sha256:" + "0"*64,
                "metric_contract_version": "validation-only"}})
        if config["risk_free_rate_annual"] != job["calculation"]["risk_free_rate_annual"]:
            raise SavedCompositionError("composition_analysis_calculation_invalid", "Reconfiguration risk-free rates must match", 400)
        return
    if (
        not isinstance(job, dict)
        or set(job)
        != {
            "schema_version",
            "name",
            "execution_mode",
            "saved_composition_identity",
            "analysis_window",
            "calculation",
        }
        or job.get("schema_version") != ANALYSIS_JOB_SCHEMA
        or job.get("execution_mode") != "analyze_saved"
        or not isinstance(job.get("name"), str)
        or not 1 <= len(job["name"].strip()) <= 120
    ):
        raise ValueError("Invalid saved composition analysis job")
    identity = job["saved_composition_identity"]
    if (
        not isinstance(identity, dict)
        or set(identity)
        != {
            "run_id",
            "composition_output_hash",
            "manifest_content_hash",
            "result_package_hash",
            "metric_contract_version",
        }
        or any(
            not isinstance(identity.get(key), str) or not HASH.fullmatch(identity[key])
            for key in (
                "composition_output_hash",
                "manifest_content_hash",
                "result_package_hash",
            )
        )
        or not isinstance(identity.get("metric_contract_version"), str)
        or not identity["metric_contract_version"]
        or len(identity["metric_contract_version"]) > 128
    ):
        raise ValueError("Invalid saved composition identity")
    validate_composition_run_id(identity.get("run_id"))
    window = job["analysis_window"]
    if (
        not isinstance(window, dict)
        or set(window) != {"start_time_ms", "end_time_ms"}
        or type(window.get("start_time_ms")) is not int
        or type(window.get("end_time_ms")) is not int
        or not INT64_MIN <= window["start_time_ms"] <= INT64_MAX
        or not INT64_MIN <= window["end_time_ms"] <= INT64_MAX
        or window["start_time_ms"] > window["end_time_ms"]
    ):
        raise SavedCompositionError(
            "composition_analysis_window_invalid",
            "Invalid inclusive UTC int64 analysis window",
            400,
        )
    calculation = job["calculation"]
    if (
        not isinstance(calculation, dict)
        or set(calculation)
        != {
            "schema_version",
            "risk_free_rate_annual",
            "minimum_acceptable_return_annual",
            "interval_boundary",
            "initial_allocation_fee_policy",
        }
        or calculation.get("schema_version") != ANALYSIS_CONFIG_SCHEMA
        or not _finite_rate(calculation.get("risk_free_rate_annual"))
        or not _finite_rate(calculation.get("minimum_acceptable_return_annual"))
        or calculation.get("interval_boundary") != "left_open_right_closed"
        or calculation.get("initial_allocation_fee_policy")
        != "no_initial_allocation_fee"
    ):
        raise SavedCompositionError(
            "composition_analysis_calculation_invalid",
            "Invalid saved analysis calculation contract",
            400,
        )


class SavedCompositionResults:
    def __init__(self, registry):
        self.registry = registry
        self.packages = registry.result_packages
        self.sources = CompositionSources(self.packages)
        self.root = self.packages.app_root.resolve()

    @staticmethod
    def _hash_bytes(data: bytes) -> str:
        return "sha256:" + hashlib.sha256(data).hexdigest()

    @staticmethod
    def _output_hash(manifest: dict[str, Any]) -> str:
        """Hash a versioned identity projection of an already verified manifest.

        This is an admission identity derived from fields governed by the existing
        composition manifest.  It is deliberately distinct from the byte hash of
        that manifest, which remains ``manifest_content_hash``.
        """
        body = {"identity_algorithm": COMPOSITION_OUTPUT_IDENTITY_ALGORITHM}
        body.update(
            {
                key: manifest.get(key)
                for key in (
                "schema_version",
                "run_id",
                "config",
                "identities",
                "weights_bps",
                "start_time_ms",
                "end_time_ms",
                "observation_count",
                "metric_contract_version",
                "artifacts",
                )
            }
        )
        data = json.dumps(
            body, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
        return SavedCompositionResults._hash_bytes(data)

    def _package_snapshot(self, run_id: str) -> tuple[dict[str, Any], str]:
        before = self._package_bytes(run_id)
        digest = self._hash_bytes(before)
        try:
            parsed = json.loads(before)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise SavedCompositionError(
                "saved_composition_parent_changed",
                "Parent result package is not a stable committed snapshot",
            ) from exc
        package = self.packages.load_committed(run_id)
        after = self._package_bytes(run_id)
        if self._hash_bytes(after) != digest or parsed != package:
            _fail(
                "saved_composition_parent_changed",
                "Parent result package changed during admission",
            )
        return package, digest

    @staticmethod
    def _snapshot_role(
        package: dict[str, Any], artifact_type: str
    ) -> dict[str, Any]:
        candidates = [
            row
            for row in package["candidates"]
            if row.get("candidate_id") == "composition"
        ]
        if len(candidates) != 1:
            _fail(
                "saved_composition_parent_changed",
                "Parent composition candidate is not unique in its package snapshot",
            )
        refs = set(candidates[0].get("artifact_refs") or [])
        matches = [
            row
            for row in package["artifacts"]
            if row.get("candidate_id") == "composition"
            and row.get("artifact_type") == artifact_type
            and row.get("relative_path") in refs
        ]
        if len(matches) != 1:
            _fail(
                "saved_composition_parent_changed",
                f"Parent role is not unique in its package snapshot: {artifact_type}",
            )
        return matches[0]

    def _assert_parent_snapshot(
        self, run_id: str, package_hash: str, manifest_hash: str
    ) -> None:
        package, current_hash = self._package_snapshot(run_id)
        if current_hash != package_hash:
            _fail(
                "saved_composition_parent_changed",
                "Parent result package changed during admission",
            )
        record, path = self.packages.require_candidate_artifact(
            run_id, "composition", {"composition_manifest"}
        )
        if record != self._snapshot_role(package, "composition_manifest"):
            _fail(
                "saved_composition_parent_changed",
                "Parent manifest lookup did not use the admitted package snapshot",
            )
        if record.get("content_hash") != manifest_hash:
            _fail(
                "saved_composition_parent_changed",
                "Parent manifest reference changed during admission",
            )
        self.packages.verify_artifact_path(run_id, path)
        if self._hash_bytes(self._package_bytes(run_id)) != package_hash:
            _fail(
                "saved_composition_parent_changed",
                "Parent result package changed during admission",
            )

    def _package_bytes(self, run_id: str) -> bytes:
        path = self.packages.package_root / f"{run_id}.json"
        if path.is_symlink() or path.resolve().parent != self.packages.package_root.resolve():
            _fail("saved_composition_identity_invalid", "Parent package path is invalid")
        with path.open("rb") as handle:
            data = handle.read(MAX_PACKAGE_BYTES + 1)
        if len(data) > MAX_PACKAGE_BYTES:
            _fail("saved_composition_budget", "Parent package exceeds metadata budget")
        return data

    def _parent(self, run_id: str) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
        validate_composition_run_id(run_id)
        package, package_hash = self._package_snapshot(run_id)
        if package.get("workflow") != "strategy_composition":
            _fail("saved_composition_parent_required", "Analysis requires a saved composition")
        record, path = self.packages.require_candidate_artifact(
            run_id, "composition", {"composition_manifest"}
        )
        if record != self._snapshot_role(package, "composition_manifest"):
            _fail(
                "saved_composition_parent_changed",
                "Parent manifest lookup did not use the admitted package snapshot",
            )
        if record.get("size_bytes", MAX_PACKAGE_BYTES + 1) > MAX_JOB_BYTES:
            _fail("saved_composition_budget", "Parent manifest exceeds metadata budget")
        self.packages.verify_artifact_path(run_id, path)
        with path.open("rb") as handle:
            manifest_bytes = handle.read(MAX_JOB_BYTES + 1)
        if len(manifest_bytes) > MAX_JOB_BYTES or self._hash_bytes(manifest_bytes) != record.get("content_hash"):
            _fail("saved_composition_manifest_tampered", "Parent manifest hash changed")
        manifest = json.loads(manifest_bytes)
        roles = manifest.get("artifacts")
        if (
            manifest.get("schema_version") not in {"strategy_composition_bundle.v1", "strategy_composition_bundle.v2"}
            or manifest.get("run_id") != run_id
            or manifest.get("validation", {}).get("status") != "valid"
            or not isinstance(roles, dict)
            or not PARENT_REQUIRED_ROLES.issubset(roles)
        ):
            _fail("saved_composition_manifest_invalid", "Parent composition manifest is incomplete")
        self._assert_parent_snapshot(run_id, package_hash, record["content_hash"])
        return package | {"_content_hash": package_hash}, manifest, record

    def selection(self, run_id: str) -> dict[str, Any]:
        package, manifest, record = self._parent(run_id)
        return {
            "schema_version": "strategy_composition_analysis_selection.v2",
            "saved_composition_identity": {
                "run_id": run_id,
                "composition_output_hash": self._output_hash(manifest),
                "manifest_content_hash": record["content_hash"],
                "result_package_hash": package["_content_hash"],
                "metric_contract_version": manifest["metric_contract_version"],
            },
            "available_window": {
                "start_time_ms": manifest["start_time_ms"],
                "end_time_ms": manifest["end_time_ms"],
            },
            "interval_boundary": "left_open_right_closed",
            "initial_allocation_fee_policy": "no_initial_allocation_fee",
        }

    def _verified_role(
        self,
        run_id: str,
        package: dict[str, Any],
        manifest: dict[str, Any],
        role: str,
    ) -> dict[str, Any]:
        record, path = self.packages.require_candidate_artifact(run_id, "composition", {role})
        if record != self._snapshot_role(package, role):
            _fail(
                "saved_composition_parent_changed",
                f"Parent role lookup did not use the admitted package snapshot: {role}",
            )
        declared = manifest["artifacts"].get(role)
        if not isinstance(declared, dict) or any(
            record.get(key) != declared.get(key)
            for key in ("content_hash", "size_bytes", "row_count")
        ):
            _fail("saved_composition_role_tampered", f"Parent role mismatch: {role}")
        self.packages.verify_artifact_path(run_id, path)
        if record.get("size_bytes", 2 * 1024**3 + 1) > 2 * 1024**3:
            _fail("saved_composition_budget", f"Parent role exceeds read budget: {role}")
        return {

            "relative_path": path.relative_to(self.root).as_posix(),
            "content_hash": record["content_hash"],
            "size_bytes": record["size_bytes"],
            "row_count": record["row_count"],
            "selected_rows": record["row_count"],
        }

    def _verify_parent_source_pins(self, manifest: dict[str, Any], connection) -> None:
        expected = {
            (identity["run_id"], identity["candidate_id"], identity["result_hash"])
            for identity in manifest["identities"]
        }
        benchmark = manifest.get("benchmark", {}).get("selection")
        if benchmark:
            if benchmark["kind"] == "saved_strategy_nav":
                identity = benchmark["identity"]
                expected.add((identity["run_id"], identity["candidate_id"], identity["result_hash"]))
            else:
                expected.add((benchmark["benchmark_id"], "benchmark", benchmark["attestation_content_hash"]))
        actual = {
            (row[0], row[1], row[2])
            for row in connection.execute(
                "SELECT source_run_id, candidate_id, content_hash FROM result_dependencies "
                "WHERE dependent_run_id=? AND state='retained'",
                (manifest["run_id"],),
            )
        }
        if actual != expected:
            _fail(
                "saved_composition_boundary_evidence_insufficient",
                "Parent composition does not retain its exact source ledgers",
            )

    def admit(self, job: dict[str, Any], *, dependency_connection=None) -> dict[str, Any]:
        if isinstance(job, dict) and "benchmark" in job:
            from .composition_benchmarks import CompositionBenchmarks
            validate_analysis_job(job)
            descriptor = self.admit({k: v for k, v in job.items() if k != "benchmark"}, dependency_connection=dependency_connection)
            descriptor["benchmark"] = CompositionBenchmarks(self.registry).admit(job["benchmark"], descriptor["sources"])
            return descriptor
        validate_analysis_job(job)
        if job["execution_mode"] == "reconfigure_new":
            sources = [self.sources.describe(s["identity"]["run_id"], s["identity"]["candidate_id"],
                       s["weight_bps"], expected_identity=s["identity"]) for s in job["sources"]]
            return {"schema_version": "strategy_composition_analysis_files.v2", "execution_mode": "reconfigure_new",
                    "requested_window": dict(job["analysis_window"]), "calculation": dict(job["calculation"]),
                    "config": dict(job["config"]), "sources": sources}
        expected = job["saved_composition_identity"]
        package, manifest, record = self._parent(expected["run_id"])
        actual = {
            "composition_output_hash": self._output_hash(manifest),
            "manifest_content_hash": record["content_hash"],
            "result_package_hash": package["_content_hash"],
            "metric_contract_version": manifest["metric_contract_version"],
        }
        if any(expected[key] != value for key, value in actual.items()):
            _fail("saved_composition_changed", "Saved composition identity changed")
        required_roles = set(PARENT_REQUIRED_ROLES)
        if manifest["schema_version"] == "strategy_composition_bundle.v2":
            required_roles.add("composition_period_cash_attribution")
        roles = {
            role: self._verified_role(expected["run_id"], package, manifest, role)
            for role in sorted(required_roles)
        }
        equity = roles["composition_equity"]
        if type(equity["row_count"]) is not int or not 2 <= equity["row_count"] <= MAX_PARENT_ROWS:
            _fail("saved_composition_budget", "Parent equity row count is invalid")
        table = pq.ParquetFile(self.root / equity["relative_path"])
        if "time_ms" not in table.schema_arrow.names or not pa.types.is_int64(
            table.schema_arrow.field("time_ms").type
        ):
            _fail("saved_composition_boundary_evidence_insufficient", "Parent equity clock is unavailable")
        times = table.read(columns=["time_ms"])["time_ms"].to_pylist()
        if any(a >= b for a, b in zip(times, times[1:])):
            _fail("saved_composition_boundary_evidence_insufficient", "Parent equity clock is not strictly ordered")
        start = next((value for value in times if value >= job["analysis_window"]["start_time_ms"]), None)
        end = next((value for value in reversed(times) if value <= job["analysis_window"]["end_time_ms"]), None)
        if start is None or end is None or start > end:
            _fail("analysis_window_insufficient", "Analysis window has no saved rows")
        source_descriptors = []
        identities, weights = manifest.get("identities"), manifest.get("weights_bps")
        if not isinstance(identities, list) or not isinstance(weights, list) or len(identities) != len(weights):
            _fail("saved_composition_boundary_evidence_insufficient", "Parent source identity mapping is unavailable")
        if dependency_connection is None:
            with self.registry.result_dependencies._transaction() as connection:
                self._verify_parent_source_pins(manifest, connection)
        else:
            self._verify_parent_source_pins(manifest, dependency_connection)
        for identity, weight in zip(identities, weights):
            try:
                source_descriptors.append(
                    self.sources.describe(
                        identity["run_id"], identity["candidate_id"], weight, expected_identity=identity
                    )
                )
            except (ValueError, OSError, KeyError) as exc:
                _fail("saved_composition_boundary_evidence_insufficient", f"Pinned source ledger unavailable: {exc}")
        self._assert_parent_snapshot(
            expected["run_id"], package["_content_hash"], record["content_hash"]
        )
        return {
            "schema_version": "strategy_composition_analysis_files.v2",
            "execution_mode": "analyze_saved",
            "parent": expected,
            "parent_package": {
                "relative_path": self.packages.commit_path(expected["run_id"])
                .relative_to(self.root)
                .as_posix(),
                "content_hash": package["_content_hash"],
                "size_bytes": self.packages.commit_path(expected["run_id"]).stat().st_size,
                "row_count": 1,
                "selected_rows": 1,
            },
            "parent_manifest": {
                "relative_path": self.packages._resolve_record_path(record)
                .relative_to(self.root)
                .as_posix(),
                "content_hash": record["content_hash"],
                "size_bytes": record["size_bytes"],
                "row_count": record["row_count"],
                "selected_rows": 1,
            },
            "requested_window": dict(job["analysis_window"]),
            "effective_window": {"start_time_ms": start, "end_time_ms": end},
            "calculation": dict(job["calculation"]),
            "parent_roles": roles,
            "sources": source_descriptors,
        }

    def ready_analysis_artifacts(self, run_id, response, job, descriptor):
        """Verify Rust publication references and bytes; no financial recomputation."""
        directory = self.root / "run_snapshots" / run_id / "managed_artifacts" / "composition_analysis"
        path = directory / "manifest.json"
        if (
            response.get("schema_version") != "strategy_composition_analysis_bundle_ref.v2"
            or response.get("status") != "artifacts_ready"
            or response.get("run_id") != run_id
            or self.packages._filesystem_path(response.get("manifest_path", "")).resolve() != path.resolve()
        ):
            _fail("composition_analysis_publication_invalid", "Invalid analysis publication reference")
        path = self.sources._path(run_id, path, require_committed=False)
        with path.open("rb") as handle:
            data = handle.read(256 * 1024 + 1)
        if len(data) > 256 * 1024 or self._hash_bytes(data) != response.get("content_hash"):
            _fail("composition_analysis_publication_invalid", "Analysis manifest hash mismatch")
        manifest = json.loads(data)
        from .composition_benchmarks import verify_benchmark_publication
        verify_benchmark_publication(manifest, job, descriptor)
        if (
            manifest.get("schema_version") != "strategy_composition_analysis_bundle.v2"
            or manifest.get("status") != "artifacts_ready"
            or manifest.get("run_id") != run_id
            or manifest.get("execution_mode") != "analyze_saved"
            or manifest.get("parent") != job["saved_composition_identity"]
            or manifest.get("requested_window") != job["analysis_window"]
            or manifest.get("effective_window") != descriptor["effective_window"]
            or manifest.get("calculation") != job["calculation"]
            or manifest.get("consumed_parent_roles") != descriptor["parent_roles"]
            or manifest.get("parent_package") != descriptor["parent_package"]
            or manifest.get("parent_manifest") != descriptor["parent_manifest"]
            or manifest.get("validation", {}).get("status") != "valid"
            or set(manifest.get("artifacts", {})) != (ANALYSIS_OUTPUT_ROLES | {"composition_benchmark_alignment"} if "benchmark" in job else ANALYSIS_OUTPUT_ROLES)
        ):
            _fail("composition_analysis_publication_invalid", "Analysis manifest identity mismatch")
        artifacts = [{"path": path, "artifact_type": "composition_analysis_manifest",
                      "schema_version": manifest["schema_version"], "row_count": 1,
                      "candidate_id": "composition", "expected_content_hash": response["content_hash"],
                      "expected_size_bytes": len(data)}]
        for role, record in manifest["artifacts"].items():
            table = directory / (role + ".parquet")
            if record.get("file") != table.name:
                _fail("composition_analysis_publication_invalid", "Invalid analysis role filename")
            table = self.sources._path(run_id, table, require_committed=False)
            digest = hashlib.sha256()
            size = 0
            with table.open("rb") as handle:
                for chunk in iter(lambda: handle.read(1024 * 1024), b""):
                    digest.update(chunk)
                    size += len(chunk)
                    if size > 2 * 1024**3:
                        _fail("saved_composition_budget", "Analysis table exceeds budget")
            if (size != record.get("size_bytes")
                    or "sha256:" + digest.hexdigest() != record.get("content_hash")
                    or pq.ParquetFile(table).metadata.num_rows != record.get("row_count")):
                _fail("composition_analysis_publication_invalid", "Analysis table hash/count mismatch")
            artifacts.append({"path": table, "artifact_type": role,
                              "schema_version": "strategy_composition_analysis_tables.v2",
                              "row_count": record["row_count"], "candidate_id": "composition",
                              "expected_content_hash": record["content_hash"],
                              "expected_size_bytes": size})
        self._assert_parent_snapshot(job["saved_composition_identity"]["run_id"],
                                     job["saved_composition_identity"]["result_package_hash"],
                                     job["saved_composition_identity"]["manifest_content_hash"])
        return artifacts

    def reserve_parent(self, dependent_run_id: str, job: dict[str, Any]) -> dict[str, Any]:
        if "benchmark" in job:
            dependencies = self.registry.result_dependencies
            dependent = dependencies._id(dependent_run_id)
            with dependencies._transaction() as connection:
                if connection.execute("SELECT 1 FROM result_dependencies WHERE dependent_run_id=? LIMIT 1", (dependent,)).fetchone():
                    _fail("analysis_reservation_exists", "Analysis dependency already exists")
                descriptor = self.admit(job, dependency_connection=connection)
                pins = {}
                if job["execution_mode"] == "analyze_saved":
                    parent = job["saved_composition_identity"]
                    pins[(parent["run_id"], "composition")] = parent["composition_output_hash"]
                else:
                    for item in job["sources"]:
                        identity = item["identity"]
                        pins[(identity["run_id"], identity["candidate_id"])] = identity["result_hash"]
                benchmark = job["benchmark"]
                if benchmark["kind"] == "saved_strategy_nav":
                    identity = benchmark["identity"]
                    key, digest = (identity["run_id"], identity["candidate_id"]), identity["result_hash"]
                else:
                    key, digest = (benchmark["benchmark_id"], "benchmark"), benchmark["attestation_content_hash"]
                if key in pins and pins[key] != digest:
                    _fail("composition_benchmark_source_changed", "Conflicting benchmark/source dependency")
                pins[key] = digest
                for (source_run, candidate), digest in pins.items():
                    if dependencies._id(source_run) == dependent:
                        _fail("composition_benchmark_source_changed", "Self-referencing benchmark dependency")
                    connection.execute("INSERT INTO result_dependencies VALUES (?, ?, ?, ?, 'reserved')", (dependent, source_run, candidate, digest))
            return descriptor
        if job["execution_mode"] == "reconfigure_new":
            descriptors = []
            selections = {(s["identity"]["run_id"], s["identity"]["candidate_id"]): s for s in job["sources"]}
            def verify(ref):
                selected = selections[(ref["run_id"], ref["candidate_id"])]
                descriptors.append(self.sources.describe(ref["run_id"], ref["candidate_id"], selected["weight_bps"],
                                                         expected_identity=selected["identity"]))
            self.registry.result_dependencies.reserve(dependent_run_id,
                [{"run_id": s["identity"]["run_id"], "candidate_id": s["identity"]["candidate_id"],
                  "content_hash": s["identity"]["result_hash"]} for s in job["sources"]], verify_source=verify)
            by_id = {(d["identity"]["run_id"], d["identity"]["candidate_id"]): d for d in descriptors}
            return {"schema_version": "strategy_composition_analysis_files.v2", "execution_mode": "reconfigure_new",
                    "requested_window": dict(job["analysis_window"]), "calculation": dict(job["calculation"]),
                    "config": dict(job["config"]), "sources": [by_id[(s["identity"]["run_id"], s["identity"]["candidate_id"])] for s in job["sources"]]}
        parent = job["saved_composition_identity"]
        dependencies = self.registry.result_dependencies
        dependent = dependencies._id(dependent_run_id)
        source = dependencies._id(parent["run_id"])
        with dependencies._transaction() as connection:
            if connection.execute(
                "SELECT 1 FROM result_dependencies WHERE dependent_run_id=? LIMIT 1", (dependent,)
            ).fetchone():
                _fail("analysis_reservation_exists", "Analysis dependency already exists")
            descriptor = self.admit(job, dependency_connection=connection)
            connection.execute(
                "INSERT INTO result_dependencies VALUES (?, ?, ?, ?, 'reserved')",
                (dependent, source, "composition", parent["composition_output_hash"]),
            )
        return descriptor

    def write_job(self, repo_root: Path, job: dict[str, Any]) -> Path:
        validate_analysis_job(job)
        self.admit(job)
        data = json.dumps(job, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
        if len(data) > MAX_JOB_BYTES:
            raise ValueError("Composition analysis request exceeds metadata budget")
        target = Path(repo_root).resolve() / "workspace" / "composition_analysis"
        target.mkdir(parents=True, exist_ok=True)
        if target.is_symlink() or target.resolve() != target:
            raise ValueError("Composition analysis config directory is invalid")
        path = target / f"analysis-{uuid.uuid4().hex}.json"
        with path.open("xb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        return path


class CompositionAnalysisSubmissions:
    """Idempotent v2 claims kept separate from the unchanged v1 receipt table."""

    def __init__(self, service):
        self.service = service
        self.saved = SavedCompositionResults(service.registry)
        self.root = self.saved.root
        self.path = self.root / "composition_analysis_submissions.sqlite3"

    @contextmanager
    def _transaction(self):
        self.root.mkdir(parents=True, exist_ok=True)
        if self.path.is_symlink() or self.path.resolve().parent != self.root:
            _fail("composition_analysis_submission_storage", "Analysis receipt path is invalid")
        connection = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        try:
            connection.execute("PRAGMA synchronous=FULL")
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """CREATE TABLE IF NOT EXISTS submissions (
                    key TEXT PRIMARY KEY, request_hash TEXT NOT NULL,
                    session_id TEXT NOT NULL, batch_id TEXT
                )"""
            )
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def submit(self, job: dict[str, Any], key: str | None) -> dict[str, Any]:
        validate_analysis_job(job)
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", key):
            raise SavedCompositionError(
                "composition_analysis_submission_key",
                "A valid composition analysis submission key is required",
                422,
            )
        data = json.dumps(
            job, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")
        ).encode("utf-8")
        digest = hashlib.sha256(data).hexdigest()
        scheduler = self.service.scheduler
        with self._transaction() as connection:
            previous = connection.execute(
                "SELECT request_hash, session_id, batch_id FROM submissions WHERE key=?", (key,)
            ).fetchone()
            if previous:
                if previous[0] != digest:
                    _fail("composition_analysis_submission_conflict", "Submission key has another request")
                if previous[2] is None or previous[1] != scheduler.server_session_id:
                    _fail("composition_analysis_submission_unavailable", "Saved analysis submission is not available")
                try:
                    return scheduler.get_batch(previous[2])
                except KeyError:
                    _fail(
                        "composition_analysis_submission_unavailable",
                        "Saved analysis submission is no longer available",
                    )
            path = self.saved.write_job(self.service.repo_root, job)
            connection.execute(
                "INSERT INTO submissions VALUES (?, ?, ?, NULL)",
                (key, digest, scheduler.server_session_id),
            )
        response = scheduler.submit_batch("composition", [str(path)])
        with self._transaction() as connection:
            connection.execute(
                "UPDATE submissions SET batch_id=? WHERE key=?", (response["batch_id"], key)
            )
        return response
