"""Immutable local benchmark imports through canonical Rust CSV ingress.

Production imports resolve only to server-managed retained certificates. Synthetic
certificates remain available solely through an isolated test constructor flag.
"""
from __future__ import annotations

import hashlib
import json
import os
import re
import uuid
from pathlib import Path

from .composition_benchmarks import CompositionBenchmarkError, validate_benchmark_request
from .artifact_coordination import coordinate, CoordinationError

MAX_SOURCE_BYTES = 8 * 1024 * 1024
MAX_EVIDENCE_BYTES = 128 * 1024
MAX_RECEIPT_BYTES = 128 * 1024
MAX_PROVENANCE_FILES = 64
MAX_PROVENANCE_BYTES = 8 * 1024 * 1024
MAX_ROWS = 4096
HASH_PATTERN = re.compile(r"sha256:[0-9a-f]{64}\Z")
CERTIFICATE_ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,96}\Z")


def canonical(value):
    return json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def fail(code, message, status=409):
    raise CompositionBenchmarkError(code, message, status)


def write_new(path, data):
    with path.open("xb") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())


def parse_json(raw):
    def reject_constant(value):
        raise ValueError(f"non-finite JSON constant: {value}")

    def reject_duplicate(pairs):
        value = {}
        for key, item in pairs:
            if key in value:
                raise ValueError("duplicate JSON key")
            value[key] = item
        return value

    return json.loads(raw, parse_constant=reject_constant, object_pairs_hook=reject_duplicate)


def is_hash(value):
    return isinstance(value, str) and HASH_PATTERN.fullmatch(value) is not None


class BenchmarkImportStore:
    def __init__(self, app_root, *, allow_synthetic_test_vectors=False):
        self.root = Path(app_root).resolve()
        self.directory = self.root / "benchmark_imports"
        self.registry_directory = self.root / "benchmark_evidence_registry"
        self.allow_synthetic = allow_synthetic_test_vectors

    def _confined(self, path):
        path = Path(path)
        try:
            relative = path.relative_to(self.root)
            current = self.root
            for part in relative.parts:
                current /= part
                if current.is_symlink() or (current.exists() and current.resolve() != current):
                    raise ValueError("redirect")
            if ".." in relative.parts:
                raise ValueError("traversal")
        except (OSError, ValueError):
            fail("composition_benchmark_path_invalid", "Benchmark storage must remain inside its managed root")
        return path

    def _validate_evidence(self, source, evidence, *, expected_kind, malformed_code):
        if not isinstance(evidence, dict):
            fail(malformed_code, "Benchmark evidence must be an object")
        fields = {"schema_version", "provenance_kind", "series_semantics", "valuation_currency", "calendar_id", "coverage_start_ms", "coverage_end_ms", "valid_until_by_row_id", "source_content_hash"}
        if expected_kind == "synthetic_test_vector":
            fields.add("fixture_id")
        if set(evidence) != fields:
            fail(malformed_code, "Benchmark evidence schema is not exact")
        schema = "benchmark_synthetic_evidence.v1" if expected_kind == "synthetic_test_vector" else "benchmark_certified_evidence.v1"
        if evidence["schema_version"] != schema or evidence["provenance_kind"] != expected_kind:
            fail("composition_benchmark_attestation_unavailable", "Benchmark evidence provenance is not qualified")
        if evidence["series_semantics"] != "passive_total_return":
            fail("composition_benchmark_attestation_unavailable", "Only passive total-return evidence is admissible")
        string_fields = ("valuation_currency", "calendar_id")
        if expected_kind == "synthetic_test_vector":
            string_fields += ("fixture_id",)
        if any(not isinstance(evidence[key], str) or not evidence[key].strip() or len(evidence[key]) > 128 for key in string_fields):
            fail("composition_benchmark_attestation_unavailable", "Benchmark semantics, currency and calendar must be explicit")
        if not is_hash(evidence["source_content_hash"]):
            fail(malformed_code, "Benchmark source hash is invalid")
        clocks = [evidence["coverage_start_ms"], evidence["coverage_end_ms"]]
        validity = evidence["valid_until_by_row_id"]
        if (not isinstance(validity, dict) or not 1 <= len(validity) <= MAX_ROWS
                or any(not isinstance(key, str) or not key or len(key) > 128 for key in validity)):
            fail(malformed_code, "Invalid per-row validity evidence")
        values = clocks + list(validity.values())
        if (any(type(value) is not int or not -(1 << 63) <= value < (1 << 63) for value in values)
                or clocks[0] > clocks[1]
                or any(value < clocks[0] for value in validity.values())):
            fail(malformed_code, "Invalid signed int64 UTC coverage or validity")
        if digest(source) != evidence["source_content_hash"]:
            fail("composition_benchmark_source_changed", "Imported source hash does not match retained evidence")
        encoded = canonical(evidence)
        if len(encoded) > MAX_EVIDENCE_BYTES:
            fail(malformed_code, "Benchmark evidence exceeds byte budget")
        return encoded

    def _validate_relative_reference(self, value):
        if (not isinstance(value, str) or not value or "\\" in value
                or value.startswith("/") or value.startswith(".")
                or any(part in {"", ".", ".."} for part in value.split("/"))):
            fail("composition_benchmark_source_changed", "Retained provenance path is not a confined relative path")
        return value

    def _lookup_certificate(self, source, certificate):
        if (not isinstance(certificate, dict) or set(certificate) != {"receipt_id", "content_hash"}
                or not isinstance(certificate["receipt_id"], str)
                or CERTIFICATE_ID_PATTERN.fullmatch(certificate["receipt_id"]) is None
                or not is_hash(certificate["content_hash"])
                or certificate["receipt_id"] in {".", ".."}):
            fail("composition_benchmark_request_invalid", "Certified evidence identity is invalid", 400)
        receipt_id = certificate["receipt_id"]
        directory = self._confined(self.registry_directory / receipt_id)
        path = self._confined(directory / "receipt.json")
        if not path.is_file() or path.stat().st_size > MAX_RECEIPT_BYTES:
            fail("composition_benchmark_attestation_unavailable", "Certified benchmark receipt is unavailable")
        raw = path.read_bytes()
        if digest(raw) != certificate["content_hash"]:
            fail("composition_benchmark_source_changed", "Certified benchmark receipt changed")
        try:
            receipt = parse_json(raw)
        except (TypeError, ValueError, json.JSONDecodeError):
            fail("composition_benchmark_source_changed", "Certified benchmark receipt is malformed")
        fields = {"schema_version", "receipt_id", "provenance_kind", "label", "source_content_hash", "evidence", "provenance_files"}
        if not isinstance(receipt, dict) or set(receipt) != fields or receipt["schema_version"] != "benchmark_certified_evidence.v1" or receipt["receipt_id"] != receipt_id:
            fail("composition_benchmark_source_changed", "Certified benchmark receipt schema is not exact")
        provenance_kind = receipt["provenance_kind"]
        if provenance_kind not in {"certified_local_evidence", "synthetic_test_vector"}:
            fail("composition_benchmark_attestation_unavailable", "Certified benchmark provenance is unknown")
        if provenance_kind == "synthetic_test_vector" and not self.allow_synthetic:
            fail("composition_benchmark_attestation_unavailable", "Synthetic benchmark requires isolated test admission")
        if (not isinstance(receipt["label"], str) or not receipt["label"].strip()
                or len(receipt["label"] ) > 128 or not is_hash(receipt["source_content_hash"])):
            fail("composition_benchmark_source_changed", "Certified benchmark receipt metadata is invalid")
        if digest(source) != receipt["source_content_hash"]:
            fail("composition_benchmark_source_changed", "Certified benchmark source hash does not match upload")
        evidence = receipt["evidence"]
        evidence_raw = self._validate_evidence(source, evidence, expected_kind=provenance_kind, malformed_code="composition_benchmark_source_changed")
        if not isinstance(receipt["provenance_files"], list) or not 1 <= len(receipt["provenance_files"]) <= MAX_PROVENANCE_FILES:
            fail("composition_benchmark_source_changed", "Certified provenance references are not bounded")
        seen, total = set(), 0
        for reference in receipt["provenance_files"]:
            if (not isinstance(reference, dict)
                    or set(reference) != {"relative_path", "content_hash", "size_bytes"}):
                fail("composition_benchmark_source_changed", "Certified provenance reference role is unknown")
            relative = self._validate_relative_reference(reference["relative_path"])
            if relative == "receipt.json" or relative in seen or not is_hash(reference["content_hash"]):
                fail("composition_benchmark_source_changed", "Certified provenance reference is invalid")
            if type(reference["size_bytes"]) is not int or not 0 <= reference["size_bytes"] <= MAX_PROVENANCE_BYTES:
                fail("composition_benchmark_source_changed", "Certified provenance reference size is invalid")
            total += reference["size_bytes"]
            if total > MAX_PROVENANCE_BYTES:
                fail("composition_benchmark_source_changed", "Certified provenance exceeds byte budget")
            ref_path = self._confined(directory / relative)
            if not ref_path.is_file() or ref_path.stat().st_size != reference["size_bytes"] or digest(ref_path.read_bytes()) != reference["content_hash"]:
                fail("composition_benchmark_source_changed", "Certified provenance reference changed")
            seen.add(relative)
        return {"evidence": evidence, "evidence_raw": evidence_raw, "label": receipt["label"],
                "provenance_kind": provenance_kind, "certificate": {"receipt_id": receipt_id, "content_hash": certificate["content_hash"]}}

    def _validate(self, package):
        if not isinstance(package, dict) or not isinstance(package.get("schema_version"), str):
            fail("composition_benchmark_request_invalid", "Invalid benchmark import envelope", 400)
        if package["schema_version"] == "composition_benchmark_import.v1":
            fields = {"schema_version", "format", "source_csv_utf8", "evidence", "evidence_content_hash"}
            if set(package) != fields or package["format"] != "csv" or not isinstance(package["source_csv_utf8"], str):
                fail("composition_benchmark_request_invalid", "Invalid versioned CSV import envelope", 400)
            source = package["source_csv_utf8"].encode("utf-8")
            if not source or len(source) > MAX_SOURCE_BYTES or not is_hash(package["evidence_content_hash"]):
                fail("composition_benchmark_request_invalid", "Missing benchmark evidence or exceeded byte budget", 400)
            evidence = package["evidence"]
            encoded = self._validate_evidence(source, evidence, expected_kind="synthetic_test_vector", malformed_code="composition_benchmark_request_invalid")
            if digest(encoded) != package["evidence_content_hash"]:
                fail("composition_benchmark_source_changed", "Imported evidence hash does not match envelope")
            if not self.allow_synthetic:
                fail("composition_benchmark_attestation_unavailable", "Synthetic vectors require isolated test admission")
            return source, evidence, encoded, "Synthetic passive total-return test vector", None
        if package["schema_version"] == "composition_benchmark_import.v2":
            fields = {"schema_version", "format", "source_csv_utf8", "certified_evidence"}
            if set(package) != fields or package["format"] != "csv" or not isinstance(package["source_csv_utf8"], str):
                fail("composition_benchmark_request_invalid", "Invalid certified CSV import envelope", 400)
            source = package["source_csv_utf8"].encode("utf-8")
            if not source or len(source) > MAX_SOURCE_BYTES:
                fail("composition_benchmark_request_invalid", "Source exceeds the bounded upload budget", 400)
            certificate = self._lookup_certificate(source, package["certified_evidence"])
            return source, certificate["evidence"], certificate["evidence_raw"], certificate["label"], certificate["certificate"]
        fail("composition_benchmark_request_invalid", "Unsupported benchmark import schema", 400)

    def _read(self, benchmark_id):
        try:
            return self._read_checked(benchmark_id)
        except CompositionBenchmarkError:
            raise
        except FileNotFoundError:
            fail("composition_benchmark_attestation_unavailable", "Retained benchmark receipt is unavailable")
        except (OSError, ValueError, TypeError, KeyError, AttributeError):
            fail("composition_benchmark_source_changed", "Invalid retained benchmark receipt or evidence")

    def _read_checked(self, benchmark_id):
        validate_benchmark_request({"kind": "passive_total_return_price", "benchmark_id": benchmark_id, "attestation_content_hash": "sha256:" + "0" * 64})
        directory = self._confined(self.directory / benchmark_id)
        path = self._confined(directory / "attestation.json")
        if not path.is_file() or path.stat().st_size > MAX_RECEIPT_BYTES:
            fail("composition_benchmark_attestation_unavailable", "Benchmark import has no complete admission receipt")
        raw = path.read_bytes()
        try:
            receipt = parse_json(raw)
        except (TypeError, ValueError, json.JSONDecodeError):
            fail("composition_benchmark_source_changed", "Invalid retained benchmark receipt JSON")
        roles = {"source": "source.csv", "evidence": "evidence.json",
                 "canonical": "canonical.parquet", "ingress_receipt": "ingress-receipt.json"}
        allowed_receipt_fields = {"schema_version", "benchmark_id", "evidence_content_hash", "provenance_kind", "files", "label", "certificate"}
        if (not isinstance(receipt, dict)
                or not set(receipt).issubset(allowed_receipt_fields)
                or receipt["schema_version"] != "benchmark_source_attestation.v1"
                or receipt["provenance_kind"] not in {"synthetic_test_vector", "certified_local_evidence"}
                or not isinstance(receipt["files"], dict) or set(receipt["files"]) != set(roles)):
            fail("composition_benchmark_source_changed", "Invalid benchmark receipt schema or roles")
        if receipt["provenance_kind"] == "synthetic_test_vector" and not self.allow_synthetic:
            fail("composition_benchmark_attestation_unavailable", "Synthetic benchmark is not a production source")
        if "label" in receipt and (not isinstance(receipt["label"], str) or not receipt["label"].strip() or len(receipt["label"]) > 128):
            fail("composition_benchmark_source_changed", "Invalid retained benchmark label")
        if "certificate" in receipt and (not isinstance(receipt["certificate"], dict)
                                          or set(receipt["certificate"]) != {"receipt_id", "content_hash"}):
            fail("composition_benchmark_source_changed", "Invalid retained certified binding")
        if receipt["provenance_kind"] == "certified_local_evidence":
            if (not isinstance(receipt.get("certificate"), dict)
                    or set(receipt["certificate"]) != {"receipt_id", "content_hash"}):
                fail("composition_benchmark_source_changed", "Certified benchmark receipt binding is missing")
        if not is_hash(receipt["evidence_content_hash"]):
            fail("composition_benchmark_source_changed", "Invalid retained evidence hash")
        for role, record in receipt["files"].items():
            if (not isinstance(record, dict)
                    or set(record) != {"relative_path", "content_hash", "size_bytes", "row_count", "selected_rows"}
                    or record["relative_path"] != (directory / roles[role]).relative_to(self.root).as_posix()
                    or not is_hash(record["content_hash"])
                    or any(type(record[k]) is not int or record[k] < 0 for k in ("size_bytes", "row_count", "selected_rows"))):
                fail("composition_benchmark_source_changed", "Invalid benchmark file reference")
        evidence_path = self._confined(directory / "evidence.json")
        if evidence_path.stat().st_size > MAX_EVIDENCE_BYTES:
            fail("composition_benchmark_source_changed", "Retained evidence exceeds byte budget")
        evidence_raw = evidence_path.read_bytes()
        try:
            evidence = parse_json(evidence_raw)
        except (TypeError, ValueError, json.JSONDecodeError):
            fail("composition_benchmark_source_changed", "Invalid retained benchmark evidence JSON")
        canonical_evidence = self._validate_evidence(self._confined(directory / "source.csv").read_bytes(), evidence,
                                                     expected_kind=receipt["provenance_kind"],
                                                     malformed_code="composition_benchmark_source_changed")
        if canonical_evidence != evidence_raw:
            fail("composition_benchmark_source_changed", "Retained benchmark evidence is not canonical")
        if digest(evidence_raw) != receipt["evidence_content_hash"]:
            fail("composition_benchmark_source_changed", "Retained benchmark evidence changed")
        expected_identity = {"source_content_hash": evidence["source_content_hash"], "evidence_content_hash": digest(evidence_raw)}
        if "certificate" in receipt:
            certificate = receipt["certificate"]
            if (not isinstance(certificate["receipt_id"], str)
                    or CERTIFICATE_ID_PATTERN.fullmatch(certificate["receipt_id"]) is None
                    or not is_hash(certificate["content_hash"])):
                fail("composition_benchmark_source_changed", "Certified benchmark binding is invalid")
            expected_identity["certificate_content_hash"] = certificate["content_hash"]
        expected_id = "benchmark-" + hashlib.sha256(canonical(expected_identity)).hexdigest()
        if benchmark_id != expected_id or receipt["benchmark_id"] != benchmark_id:
            fail("composition_benchmark_source_changed", "Retained benchmark identity changed")
        for record in receipt["files"].values():
            file_path = self._confined(self.root / record["relative_path"])
            if file_path.parent != directory or file_path.stat().st_size != record["size_bytes"] or digest(file_path.read_bytes()) != record["content_hash"]:
                fail("composition_benchmark_source_changed", "Retained benchmark artifact changed")
        if "certificate" in receipt:
            certificate = self._lookup_certificate(self._confined(directory / "source.csv").read_bytes(), receipt["certificate"])
            if (certificate["evidence"] != evidence or certificate["label"] != receipt.get("label")
                    or certificate["provenance_kind"] != receipt["provenance_kind"]):
                fail("composition_benchmark_source_changed", "Certified benchmark binding changed")
        return receipt, digest(raw), evidence

    def selection(self, benchmark_id):
        receipt, receipt_hash, evidence = self._read(benchmark_id)
        return {"schema_version": "composition_benchmark_selection.v1", "benchmark": {
            "kind": "passive_total_return_price", "benchmark_id": benchmark_id, "attestation_content_hash": receipt_hash},
            "label": receipt.get("label", "Synthetic passive total-return test vector"), "provenance_kind": evidence["provenance_kind"],
            "valuation_currency": evidence["valuation_currency"], "calendar_id": evidence["calendar_id"],
            "coverage_start_ms": evidence["coverage_start_ms"], "coverage_end_ms": evidence["coverage_end_ms"]}

    def catalog(self):
        items, unavailable = [], []
        if self.directory.exists():
            self._confined(self.directory)
            for directory in sorted(self.directory.iterdir()):
                if len(items) + len(unavailable) >= 100:
                    break
                if directory.name.startswith("benchmark-"):
                    if not directory.is_dir() or not (directory / "attestation.json").is_file():
                        continue
                    try:
                        items.append(self.selection(directory.name))
                    except (ValueError, OSError, KeyError) as exc:
                        unavailable.append({"benchmark_id": directory.name, "reason": getattr(exc, "code", "composition_benchmark_source_changed")})
        return {"schema_version": "composition_benchmark_catalog.v1", "items": items, "unavailable": unavailable,
                "unavailable_reason": None if items else "benchmark_attested_source_unavailable", "limit": 100}

    def _recover_partial(self, directory):
        # Company policy uses its ancestor recovery root; standalone checkouts
        # retain failed bytes in an app-local .trash without permanent deletion.
        base = self.root
        for ancestor in (self.root, *self.root.parents):
            if (ancestor / "AGENTS.md").is_file() and (ancestor / ".agent" / "AGENT.md").is_file():
                base = ancestor
                break
        source = self._confined(directory).resolve(strict=True)
        relative = source.relative_to(base)
        if not relative.parts or ".trash" in relative.parts:
            fail("composition_benchmark_path_invalid", "Invalid partial recovery target")
        from datetime import datetime
        token = datetime.now().strftime("%Y%m%d-%H%M%S%f") + "-" + uuid.uuid4().hex
        destination = base / ".trash" / token / relative
        destination.resolve().relative_to(base.resolve() / ".trash")
        destination.parent.mkdir(parents=True, exist_ok=True)
        source.rename(destination)
        write_new(self.directory / ("recovery-" + token + ".json"), canonical({
            "source": str(source), "recovery": str(destination),
            "reason": "uncommitted benchmark import retry", "benchmark_id": directory.name}))

    def import_package(self, package):
        source, evidence, evidence_raw, _label, certificate = self._validate(package)
        identity = {"source_content_hash": digest(source), "evidence_content_hash": digest(evidence_raw)}
        if certificate is not None:
            identity["certificate_content_hash"] = certificate["content_hash"]
        benchmark_id = "benchmark-" + hashlib.sha256(canonical(identity)).hexdigest()
        try:
            with coordinate(self.root, benchmark_id, "package", timeout=150):
                return self._import_package_locked(package)
        except CompositionBenchmarkError:
            raise
        except (TimeoutError, CoordinationError):
            fail("composition_benchmark_import_busy", "Benchmark import coordination unavailable", 503)
        except (OSError, ValueError, TypeError, KeyError, RuntimeError):
            fail("composition_benchmark_import_failed", "Benchmark import failed; retained partial is retryable", 503)

    def _import_package_locked(self, package):
        source, evidence, evidence_raw, label, certificate = self._validate(package)
        identity = {"source_content_hash": digest(source), "evidence_content_hash": digest(evidence_raw)}
        if certificate is not None:
            identity["certificate_content_hash"] = certificate["content_hash"]
        benchmark_id = "benchmark-" + hashlib.sha256(canonical(identity)).hexdigest()
        directory = self._confined(self.directory / benchmark_id)
        if (directory / "attestation.json").exists():
            return self.selection(benchmark_id)
        # Fail before creating storage or dispatching when the prebuilt engine is unavailable.
        from runtime_transport import rust_core_bridge as bridge
        if not bridge._ENGINE_SERVICE_BIN.is_file() or bridge._rust_source_newer_than(bridge._ENGINE_SERVICE_BIN):
            fail("composition_benchmark_engine_unavailable", "Benchmark import requires a current prebuilt Rust engine", 503)
        self.directory.mkdir(parents=True, exist_ok=True)
        if directory.exists():
            self._recover_partial(directory)
        directory.mkdir(parents=True, exist_ok=False)
        source_path = directory / "source.csv"
        write_new(source_path, source)
        write_new(directory / "evidence.json", evidence_raw)
        columns = {key: key for key in ("event_timestamp", "available_timestamp", "symbol", "value", "source_session_label", "source_row_id")}
        availability = {"model": "explicit_column", "lag": "PT0S", "lag_semantics": "not_applicable_explicit_column",
            "identity_component": "explicit_available_time", "event_time_field": "event_timestamp", "available_time_field": "available_timestamp", "max_age": "P1D"}
        feature_id = benchmark_id
        request = {"schema_version": "csv_market_data_ingress_request.v1", "connector_id": "csv_rust_v1",
            "stream_role": "reference", "mode": "reference_table", "source_identity": {"source_id": feature_id, "provider_id": "csv", "connector_id": "csv_rust_v1"},
            "source_path": str(source_path), "reference": {"feature_id": feature_id, "source_calendar_id": evidence["calendar_id"], "timezone": "UTC", "columns": columns, "availability_identity": availability},
            "ingress_path": str(directory / "canonical.parquet"), "batch_rows": MAX_ROWS, "max_decoded_batch_bytes": 64 * 1024 * 1024,
            "cancellation": {"token_id": "benchmark-import-" + benchmark_id[10:42], "checkpoint": "between_batches"}}
        result = bridge.run_csv_market_data_ingress_via_cli(request, timeout=60)
        validation = bridge.run_reference_ingress_validate_via_cli({"schema_version": "reference_ingress_validation_request.v1", "connector_id": "csv_rust_v1",
            "expected_stream_role": "reference", "expected_feature_id": feature_id, "expected_source_path": str(source_path),
            "expected_source_calendar_id": evidence["calendar_id"], "expected_timezone": "UTC", "expected_columns": columns,
            "expected_availability_identity": availability, "result": result, "batch_rows": MAX_ROWS}, timeout=60)
        write_new(directory / "ingress-receipt.json", canonical({"result": result, "validation": validation}))
        import pyarrow.parquet as pq
        table = pq.ParquetFile(directory / "canonical.parquet")
        count = table.metadata.num_rows
        if not 1 <= count <= MAX_ROWS:
            fail("composition_benchmark_request_invalid", "Canonical benchmark exceeds row budget", 400)
        row_ids = table.read(columns=["source_row_id"])["source_row_id"].to_pylist()
        if set(row_ids) != set(evidence["valid_until_by_row_id"]) or len(set(row_ids)) != count:
            fail("composition_benchmark_attestation_unavailable", "Per-row validity evidence does not match canonical rows")
        files = {}
        for key, filename in {"source": "source.csv", "evidence": "evidence.json", "canonical": "canonical.parquet", "ingress_receipt": "ingress-receipt.json"}.items():
            path = directory / filename
            files[key] = {"relative_path": path.relative_to(self.root).as_posix(), "content_hash": digest(path.read_bytes()), "size_bytes": path.stat().st_size,
                          "row_count": count if key == "canonical" else 1, "selected_rows": count if key == "canonical" else 1}
        receipt = {"schema_version": "benchmark_source_attestation.v1", "benchmark_id": benchmark_id,
            "evidence_content_hash": identity["evidence_content_hash"], "provenance_kind": evidence["provenance_kind"],
            "files": files}
        if label != "Synthetic passive total-return test vector":
            receipt["label"] = label
        if certificate is not None:
            receipt["certificate"] = certificate
        write_new(directory / "attestation.json", canonical(receipt))
        return self.selection(benchmark_id)
