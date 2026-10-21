"""No engine launch: negative import admission precedes decoding."""
import hashlib
from pathlib import Path
import json
import pytest
from app.runtime.composition_benchmark_import import BenchmarkImportStore, canonical, digest


def package():
    csv = "event_timestamp,available_timestamp,symbol,value,source_session_label,source_row_id\n2024-01-01T00:00:00Z,2024-01-01T00:00:00Z,SYNTH,100,2024-01-01,r1\n"
    evidence = {"schema_version": "benchmark_synthetic_evidence.v1", "provenance_kind": "synthetic_test_vector",
        "fixture_id": "one-point", "series_semantics": "passive_total_return", "valuation_currency": "USD",
        "calendar_id": "SYNTHETIC_24_7", "coverage_start_ms": 1704067200000, "coverage_end_ms": 1704067200000,
        "valid_until_by_row_id": {"r1": 1704067200000}, "source_content_hash": "sha256:" + hashlib.sha256(csv.encode()).hexdigest()}
    encoded = json.dumps(evidence, sort_keys=True, separators=(",", ":")).encode()
    return {"schema_version": "composition_benchmark_import.v1", "format": "csv", "source_csv_utf8": csv,
        "evidence": evidence, "evidence_content_hash": "sha256:" + hashlib.sha256(encoded).hexdigest()}


def retained_certificate(tmp_path, provenance_kind="certified_local_evidence"):
    source = package()["source_csv_utf8"]
    evidence = {
        "schema_version": "benchmark_certified_evidence.v1" if provenance_kind == "certified_local_evidence" else "benchmark_synthetic_evidence.v1",
        "provenance_kind": provenance_kind,
        "series_semantics": "passive_total_return",
        "valuation_currency": "USD",
        "calendar_id": "SYNTHETIC_24_7",
        "coverage_start_ms": 1704067200000,
        "coverage_end_ms": 1704067200000,
        "valid_until_by_row_id": {"r1": 1704067200000},
        "source_content_hash": digest(source.encode()),
    }
    if provenance_kind == "synthetic_test_vector":
        evidence["fixture_id"] = "retained-one-point"
    evidence_bytes = canonical(evidence)
    lineage_bytes = b'{"review":"retained-server-evidence"}'
    receipt_id = "retained_fixture_01"
    directory = tmp_path / "benchmark_evidence_registry" / receipt_id
    directory.mkdir(parents=True)
    (directory / "evidence.json").write_bytes(evidence_bytes)
    (directory / "lineage.json").write_bytes(lineage_bytes)
    receipt = {
        "schema_version": "benchmark_certified_evidence.v1",
        "receipt_id": receipt_id,
        "provenance_kind": provenance_kind,
        "label": "Server retained passive total-return fixture",
        "source_content_hash": digest(source.encode()),
        "evidence": evidence,
        "provenance_files": [
            {"relative_path": "evidence.json", "content_hash": digest(evidence_bytes), "size_bytes": len(evidence_bytes)},
            {"relative_path": "lineage.json", "content_hash": digest(lineage_bytes), "size_bytes": len(lineage_bytes)},
        ],
    }
    receipt_bytes = canonical(receipt)
    (directory / "receipt.json").write_bytes(receipt_bytes)
    return {
        "schema_version": "composition_benchmark_import.v2",
        "format": "csv",
        "source_csv_utf8": source,
        "certified_evidence": {"receipt_id": receipt_id, "content_hash": digest(receipt_bytes)},
    }, directory


def test_production_catalog_has_specific_empty_reason(tmp_path):
    store = BenchmarkImportStore(tmp_path)
    assert store.catalog()["unavailable_reason"] == "benchmark_attested_source_unavailable"
    assert not list(tmp_path.iterdir())


def test_unpublished_partial_import_is_hidden_from_catalog(tmp_path):
    partial = tmp_path / "benchmark_imports" / ("benchmark-" + "a" * 64)
    partial.mkdir(parents=True)
    (partial / "source.csv").write_text("incomplete")
    catalog = BenchmarkImportStore(tmp_path).catalog()
    assert catalog["items"] == []
    assert catalog["unavailable"] == []
    assert (partial / "source.csv").read_text() == "incomplete"


def test_synthetic_not_admitted_as_production(tmp_path):
    with pytest.raises(ValueError) as exc:
        BenchmarkImportStore(tmp_path).import_package(package())
    assert exc.value.code == "composition_benchmark_attestation_unavailable"
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("mutation", ["tamper", "missing", "path", "real_market", "bad_clock"])
def test_import_rejects_before_decode_or_storage(tmp_path, mutation):
    value = package()
    if mutation == "tamper":
        value["source_csv_utf8"] += "bad"
    elif mutation == "missing":
        value["evidence"].pop("series_semantics")
    elif mutation == "path":
        value["source_path"] = "D:/arbitrary.csv"
    elif mutation == "real_market":
        value["evidence"]["provenance_kind"] = "real_market"
    else:
        value["evidence"]["coverage_start_ms"] = 2**63
    with pytest.raises(ValueError):
        BenchmarkImportStore(tmp_path, allow_synthetic_test_vectors=True).import_package(value)
    assert not list(tmp_path.iterdir())


@pytest.fixture
def mock_ingress(tmp_path, monkeypatch):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from runtime_transport import rust_core_bridge as bridge
    binary = tmp_path / "mock-prebuilt"
    binary.write_bytes(b"not-executed")
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_BIN", binary)
    monkeypatch.setattr(bridge, "_rust_source_newer_than", lambda _: False)
    calls = []
    def ingress(request, **kwargs):
        calls.append(request)
        pq.write_table(pa.table({"source_row_id": ["r1"]}), request["ingress_path"])
        return {"mock_storage_only": True}
    monkeypatch.setattr(bridge, "run_csv_market_data_ingress_via_cli", ingress)
    monkeypatch.setattr(bridge, "run_reference_ingress_validate_via_cli", lambda *a, **k: {"mock_storage_only": True})
    return bridge, ingress, calls


@pytest.mark.parametrize("error", [RuntimeError, KeyboardInterrupt])
def test_failed_import_retry_preserves_partial(tmp_path, mock_ingress, monkeypatch, error):
    bridge, ingress, calls = mock_ingress
    store = BenchmarkImportStore(tmp_path, allow_synthetic_test_vectors=True)
    def failed(*a, **k):
        raise error("mock RPC failure")
    monkeypatch.setattr(bridge, "run_csv_market_data_ingress_via_cli", failed)
    with pytest.raises((ValueError, KeyboardInterrupt)):
        store.import_package(package())
    monkeypatch.setattr(bridge, "run_csv_market_data_ingress_via_cli", ingress)
    selection = store.import_package(package())
    assert store.import_package(package()) == selection
    assert len(calls) == 1
    receipts = list((tmp_path / "benchmark_imports").glob("recovery-*.json"))
    assert len(receipts) == 1
    receipt = json.loads(receipts[0].read_text())
    assert Path(receipt["recovery"]).is_dir()
    assert (Path(receipt["recovery"]) / "source.csv").read_text() == package()["source_csv_utf8"]


def test_identical_concurrent_import_decodes_once(tmp_path, mock_ingress):
    from concurrent.futures import ThreadPoolExecutor
    import threading
    store = BenchmarkImportStore(tmp_path, allow_synthetic_test_vectors=True)
    start = threading.Barrier(2)
    def call():
        start.wait()
        return store.import_package(package())
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _: call(), range(2)))
    assert results[0] == results[1]
    assert len(mock_ingress[2]) == 1


@pytest.mark.parametrize("damage", ["json", "roles", "shape", "source_tamper"])
def test_corrupt_attestation_is_typed_and_not_redecoded(tmp_path, mock_ingress, damage):
    from app.runtime.composition_benchmarks import CompositionBenchmarkError
    store = BenchmarkImportStore(tmp_path, allow_synthetic_test_vectors=True)
    selection = store.import_package(package())
    identity = selection["benchmark"]["benchmark_id"]
    path = tmp_path / "benchmark_imports" / identity / "attestation.json"
    original = path.read_text()
    path.rename(path.with_name("attestation-original.saved"))
    value = json.loads(original)
    if damage == "source_tamper":
        source = path.parent / "source.csv"
        source.rename(source.with_name("source-original.saved"))
        source.write_text("tampered")
    if damage == "roles":
        value["files"]["unknown"] = value["files"]["source"]
    if damage == "shape":
        value = []
    path.write_text("{broken" if damage == "json" else json.dumps(value))
    with pytest.raises(CompositionBenchmarkError):
        store.selection(identity)
    assert len(mock_ingress[2]) == 1


def test_v2_certified_receipt_lookup_admits_server_label_and_provenance(tmp_path, mock_ingress):
    value, _ = retained_certificate(tmp_path)
    selection = BenchmarkImportStore(tmp_path).import_package(value)
    assert selection["label"] == "Server retained passive total-return fixture"
    assert selection["provenance_kind"] == "certified_local_evidence"
    _, _, evidence = BenchmarkImportStore(tmp_path)._read(selection["benchmark"]["benchmark_id"])
    assert evidence["valid_until_by_row_id"] == {"r1": 1704067200000}
    assert len(mock_ingress[2]) == 1


def test_synthetic_certificate_requires_isolated_constructor_gate(tmp_path, mock_ingress):
    value, _ = retained_certificate(tmp_path, "synthetic_test_vector")
    with pytest.raises(ValueError) as exc:
        BenchmarkImportStore(tmp_path).import_package(value)
    assert exc.value.code == "composition_benchmark_attestation_unavailable"
    assert not mock_ingress[2]
    selection = BenchmarkImportStore(tmp_path, allow_synthetic_test_vectors=True).import_package(value)
    assert selection["provenance_kind"] == "synthetic_test_vector"


def test_v2_client_cannot_supply_certification_label_or_semantics(tmp_path):
    value, _ = retained_certificate(tmp_path)
    value["certified_evidence"]["label"] = "client-approved"
    with pytest.raises(ValueError) as exc:
        BenchmarkImportStore(tmp_path).import_package(value)
    assert exc.value.code == "composition_benchmark_request_invalid"


def test_retained_unknown_provenance_role_is_typed_fail_closed(tmp_path, mock_ingress):
    value, directory = retained_certificate(tmp_path)
    receipt = json.loads((directory / "receipt.json").read_text())
    receipt["provenance_files"][0]["role"] = "source"
    raw = canonical(receipt)
    (directory / "receipt.json").write_bytes(raw)
    value["certified_evidence"]["content_hash"] = digest(raw)
    with pytest.raises(ValueError) as exc:
        BenchmarkImportStore(tmp_path).import_package(value)
    assert exc.value.code == "composition_benchmark_source_changed"
    assert not mock_ingress[2]


def test_reopen_revalidates_certified_provenance_bytes(tmp_path, mock_ingress):
    value, directory = retained_certificate(tmp_path)
    store = BenchmarkImportStore(tmp_path)
    selection = store.import_package(value)
    (directory / "lineage.json").write_bytes(b'{"review":"tampered"}')
    with pytest.raises(ValueError) as exc:
        store.selection(selection["benchmark"]["benchmark_id"])
    assert exc.value.code == "composition_benchmark_source_changed"
    assert len(mock_ingress[2]) == 1
