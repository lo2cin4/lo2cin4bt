"""Benchmark identity and provenance admission. No financial calculations."""
from __future__ import annotations

import re
from typing import Any

from .composition_sources import validate_composition_run_id


class CompositionBenchmarkError(ValueError):
    def __init__(self, code: str, message: str, status: int = 409):
        super().__init__(message)
        self.code = code
        self.status = status


def validate_benchmark_request(value: Any) -> None:
    def invalid():
        raise CompositionBenchmarkError("composition_benchmark_request_invalid", "Invalid immutable benchmark selection", 400)

    if not isinstance(value, dict):
        invalid()
    kind = value.get("kind")
    if kind == "saved_strategy_nav":
        if set(value) != {"kind", "identity"}:
            invalid()
        identity = value["identity"]
        if not isinstance(identity, dict) or set(identity) != {
            "run_id", "candidate_id", "result_hash", "parameter_hash", "data_version"
        } or any(not isinstance(v, str) or not v or len(v) > 512 for v in identity.values()):
            invalid()
        try:
            validate_composition_run_id(identity["run_id"])
        except ValueError:
            invalid()
        if any(not re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", identity[key])
               for key in ("result_hash", "parameter_hash")):
            invalid()
        if not re.fullmatch(r"mdbv3-sha256-[0-9a-f]{64}", identity["data_version"]):
            invalid()
    elif kind == "passive_total_return_price":
        if set(value) != {"kind", "benchmark_id", "attestation_content_hash"}:
            invalid()
        try:
            validate_composition_run_id(value["benchmark_id"])
        except ValueError:
            invalid()
        digest = value["attestation_content_hash"]
        if not isinstance(digest, str) or not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
            invalid()
    else:
        invalid()


def require_comparable_currency(sources: list[dict[str, Any]], benchmark_currency: Any) -> str:
    if (not isinstance(benchmark_currency, str) or not benchmark_currency.strip()
            or not sources or any(source.get("valuation_currency") != benchmark_currency for source in sources)):
        raise CompositionBenchmarkError(
            "composition_currency_not_comparable",
            "Portfolio and benchmark require one identical explicitly evidenced valuation currency",
        )
    return benchmark_currency


class CompositionBenchmarks:
    def __init__(self, registry):
        from .composition_sources import CompositionSources
        from .composition_benchmark_import import BenchmarkImportStore
        self.registry = registry
        self.packages = registry.result_packages
        self.root = self.packages.app_root.resolve()
        self.sources = CompositionSources(self.packages)
        self.imports = BenchmarkImportStore(self.root, allow_synthetic_test_vectors=getattr(registry, "_benchmark_test_vectors_enabled", False))

    def saved_selection(self, run_id, candidate_id):
        return self.saved_selection_payload(self.sources.describe(run_id, candidate_id, 10000))

    @staticmethod
    def saved_selection_payload(source):
        return {"schema_version": "composition_benchmark_selection.v1", "benchmark": {"kind": "saved_strategy_nav", "identity": source["identity"]},
                "label": "Saved strategy NAV comparator", "valuation_currency": source["valuation_currency"], "calendar_id": source["calendar_id"],
                "availability_policy": "saved_verified_observation_time_and_valid_until"}

    def admit(self, selection, portfolio_sources):
        import hashlib
        from .composition_benchmark_import import digest
        validate_benchmark_request(selection)
        if selection["kind"] == "saved_strategy_nav":
            identity = selection["identity"]
            path = self.packages.commit_path(identity["run_id"])
            if path.stat().st_size > 16 * 1024 * 1024:
                raise CompositionBenchmarkError("composition_benchmark_request_invalid", "Benchmark package exceeds metadata budget", 400)
            before = path.read_bytes()
            source = self.sources.describe(identity["run_id"], identity["candidate_id"], 10000, expected_identity=identity)
            if path.read_bytes() != before:
                raise CompositionBenchmarkError("composition_benchmark_source_changed", "Benchmark committed snapshot changed during admission")
            require_comparable_currency(portfolio_sources, source["valuation_currency"])
            return {"kind": "saved_strategy_nav", "selection": selection, "source": source,
                    "package": {"relative_path": path.relative_to(self.root).as_posix(), "content_hash": "sha256:" + hashlib.sha256(before).hexdigest(),
                                "size_bytes": len(before), "row_count": 1, "selected_rows": 1}}
        receipt, receipt_hash, evidence = self.imports._read(selection["benchmark_id"])
        if receipt_hash != selection["attestation_content_hash"]:
            raise CompositionBenchmarkError("composition_benchmark_source_changed", "Benchmark attestation identity changed")
        require_comparable_currency(portfolio_sources, evidence["valuation_currency"])
        path = self.imports.directory / selection["benchmark_id"] / "attestation.json"
        raw = path.read_bytes()
        if digest(raw) != receipt_hash:
            raise CompositionBenchmarkError("composition_benchmark_source_changed", "Benchmark attestation changed during admission")
        return {"kind": "passive_total_return_price", "selection": selection,
                "attestation": {"relative_path": path.relative_to(self.root).as_posix(), "content_hash": receipt_hash,
                                "size_bytes": len(raw), "row_count": 1, "selected_rows": 1}}


def verify_benchmark_publication(manifest, job, descriptor=None):
    selection = job.get("benchmark")
    published = manifest.get("benchmark")
    if selection is None:
        if published is not None:
            raise CompositionBenchmarkError("composition_benchmark_publication_invalid", "Unrequested benchmark publication")
        return
    if (not isinstance(published, dict) or published.get("selection") != selection
            or manifest.get("benchmark_contract_version") != "composition_benchmark_comparison.v1"
            or published.get("comparison", {}).get("schema_version") != "composition_benchmark_comparison.v1"):
        raise CompositionBenchmarkError("composition_benchmark_publication_invalid", "Benchmark publication does not echo admitted selection/contract")
    if descriptor is not None:
        source = descriptor["benchmark"]
        if source["kind"] == "saved_strategy_nav":
            refs = list(source["source"]["tables"].values()) + [source["package"]]
        else:
            refs = [source["attestation"]]
        proofs = published.get("consumed_hashes", {})
        if any(proofs.get(ref["relative_path"]) != ref["content_hash"] for ref in refs):
            raise CompositionBenchmarkError("composition_benchmark_publication_invalid", "Benchmark consumed hashes disagree with admission")
