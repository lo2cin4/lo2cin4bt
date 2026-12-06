"""Committed-summary enrichment: real package verification, isolated files only."""
import copy
import json
from pathlib import Path

import pytest

from app.api.payloads import AppPayloadService
from app.api.payload_builders.payload_support import PARAMETER_HEATMAP_SCHEMA_VERSION
from app.runtime.registry import AppRegistry
from app.runtime.result_package import ResultPackageError

RID = "metadata-test"
IDS = ["strategy:parameter_matrix:n_1", "strategy:parameter_matrix:n_2"]


def fixture(root, *, summary_change=None, heat_change=None, duplicate=False, candidate_count=2):
    registry = AppRegistry(root)
    paths = registry.resolve_run_paths(RID)
    managed = paths["snapshot_dir"] / "managed_artifacts"
    managed.mkdir(parents=True, exist_ok=True)
    rows = []
    for i, cid in enumerate(IDS[:candidate_count]):
        rows.append({"backtest_id": cid, "semantic_combo": {"n": i + 1},
                     "sharpe": i + 1, "candidate_detail_locator": {"candidate_id": cid},
                     "candidate_detail_artifact": {
                         "schema_version": "candidate_artifact_descriptor.v1",
                         "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                         "artifact_type": "backtest_candidate_detail",
                         "storage_mode": "shared_columnar", "run_id": RID,
                         "storage_run_id": "engine-storage-identity", "candidate_id": cid,
                         "candidate_index": i, "request_id": cid, "request_hash": "fixed",
                         "index_schema": "candidate_detail_index.v1",
                         "index_ref": {"candidate_id": cid, "candidate_index": i}}})
    metadata = {"schema_version": "shared_matrix_artifact_metadata.v2",
                "storage_run_id": "engine-storage-identity", "candidate_count": candidate_count,
                "index_schema": "candidate_detail_index.v1",
                "index_path": str(managed / "index.parquet"),
                "index_content_hash": "sha256:" + "a" * 64, "hash_algorithm": "sha256"}
    summary = {"schema_version": "portfolio_matrix_summary.v1", "run_id": RID,
               "rows": rows, "shared_artifact_metadata": metadata}
    heat = {"schema_version": PARAMETER_HEATMAP_SCHEMA_VERSION, "run_id": RID,
            "rows": copy.deepcopy(rows)}
    if summary_change:
        summary_change(summary)
    if heat_change:
        heat_change(heat)
    artifacts = []
    for name in (["summary.json", "second-summary.json"] if duplicate else ["summary.json"]):
        p = managed / name
        p.write_text(json.dumps(summary), encoding="utf-8")
        artifacts.append({"path": str(p), "artifact_type": "portfolio_matrix_summary_json",
                          "schema_version": summary["schema_version"], "row_count": len(summary["rows"])})
    registry.publish_result_package(run_id=RID, workflow="parameter_matrix",
                                    candidates=[{"candidate_id": x} for x in IDS[:candidate_count]],
                                    artifacts=artifacts)
    hp = paths["chart_payload_dir"] / "parameter_heatmap_payload.json"
    hp.parent.mkdir(parents=True, exist_ok=True)
    hp.write_text(json.dumps(heat), encoding="utf-8")
    return AppPayloadService(root, registry), summary, hp, managed / "summary.json"


def test_cash_postprocessing_does_not_require_shared_candidate_index(tmp_path, monkeypatch):
    registry = AppRegistry(tmp_path)
    paths = registry.build_run_paths(RID)
    canonical = paths["snapshot_dir"] / "canonical_result_bundle.json"
    canonical.write_text(json.dumps({"artifact_type": "cash_spot_bundle"}), encoding="utf-8")
    registry.publish_result_package(run_id=RID, workflow="parameter_matrix",
        candidates=[{"candidate_id": IDS[0]}], artifacts=[{
            "path": canonical, "artifact_type": "canonical_result_bundle_json",
            "schema_version": "canonical_result_bundle.v1", "row_count": 1}])
    registry.write_registry_entry({"run_id": RID, "module": "autorunner", "status": "completed"})
    service = AppPayloadService(tmp_path, registry)
    monkeypatch.setattr(service, "_is_committed_cash_ledger_only_run", lambda _: False)
    def wrong_index(_):
        raise AssertionError("cash must not load the perpetual shared candidate index")
    monkeypatch.setattr(service, "load_committed_candidate_index_metadata", wrong_index)
    from app.api.metrics_contract_payload import MetricsContractPayloadService
    monkeypatch.setattr(MetricsContractPayloadService, "ensure", lambda *_: canonical)
    monkeypatch.setattr(service, "ensure_parameter_matrix_payload", lambda _: canonical)
    monkeypatch.setattr(service, "ensure_ai_readable_output", lambda *_, **__: canonical)
    assert service.ensure_run_payloads(RID)["metrics_overview"] == str(canonical)


def test_missing_metadata_enriched_in_memory_only(tmp_path):
    service, summary, hp, _ = fixture(tmp_path)
    before = (hp.read_bytes(), hp.stat().st_mtime_ns)
    result = service.load_persisted_parameter_matrix_payload(RID)
    assert result["shared_artifact_metadata"] == summary["shared_artifact_metadata"]
    assert (hp.read_bytes(), hp.stat().st_mtime_ns) == before


@pytest.mark.parametrize("axes", [0, 1, 2])
def test_producer_preserves_metadata_on_every_portfolio_branch(tmp_path, axes, monkeypatch):
    service, summary, _, sp = fixture(tmp_path)
    service._infer_param_axes = lambda rows: ["n", "m"][:axes]
    class Builder:
        def build_payload(self, **kw):
            return {"rows": copy.deepcopy(kw["rows"])}
    monkeypatch.setattr(service.heatmap_builder, 'build_payload', Builder().build_payload)
    result = service._build_portfolio_parameter_matrix_payload(
        run_id=RID, overview={"rows": summary["rows"]}, overview_path=sp,
        ranking_config_override=None, acceptance_config_override=None)
    assert result["shared_artifact_metadata"] == summary["shared_artifact_metadata"]
    assert result["shared_artifact_metadata"] is not summary["shared_artifact_metadata"]


def test_corrupt_committed_summary_rejected(tmp_path):
    service, _, _, sp = fixture(tmp_path)
    # Append corruption to this test-owned artifact; preserve original bytes in place as prefix.
    with sp.open("ab") as f:
        f.write(b"!")
    with pytest.raises(ResultPackageError, match="artifact_size|artifact_hash"):
        service.load_persisted_parameter_matrix_payload(RID)


def test_ambiguous_committed_summaries_rejected(tmp_path):
    service, _, _, _ = fixture(tmp_path, duplicate=True)
    with pytest.raises(ValueError, match="exactly one"):
        service.load_persisted_parameter_matrix_payload(RID)


@pytest.mark.parametrize("value", [None, {}, {"schema_version": "wrong"}])
def test_present_conflicting_metadata_rejected(tmp_path, value):
    service, _, _, _ = fixture(tmp_path, heat_change=lambda p: p.update(shared_artifact_metadata=value))
    with pytest.raises(ResultPackageError, match="metadata"):
        service.load_persisted_parameter_matrix_payload(RID)


@pytest.mark.parametrize("field", ["schema_version", "run_id", "candidate", "descriptor", "locator"])
def test_summary_binding_rejected(tmp_path, field):
    def change(p):
        if field in ("schema_version", "run_id"):
            p[field] = "wrong"
        elif field == "candidate":
            p["rows"][0]["backtest_id"] = "other:parameter_matrix:n_1"
        elif field == "descriptor":
            p["rows"][0]["candidate_detail_artifact"]["request_hash"] = "other"
        else:
            p["rows"][0]["candidate_detail_locator"] = {"candidate_id": "other"}
    service, _, _, _ = fixture(tmp_path, summary_change=change)
    with pytest.raises(ValueError, match="summary|binding"):
        service.load_persisted_parameter_matrix_payload(RID)


def test_summary_escape_rejected_by_real_package_verifier(tmp_path, monkeypatch):
    service, _, _, sp = fixture(tmp_path)
    outside = tmp_path / "outside.json"
    outside.write_bytes(sp.read_bytes())
    original = service.registry.load_artifact_manifest
    def manifest(run, **filters):
        value = original(run, **filters)
        value["artifacts"][0]["path"] = str(outside)
        return value
    monkeypatch.setattr(service.registry, "load_artifact_manifest", manifest)
    with pytest.raises(ResultPackageError, match="artifact_path"):
        service.load_persisted_parameter_matrix_payload(RID)


def test_present_matching_metadata_verified(tmp_path):
    service, summary, _, _ = fixture(tmp_path)
    # Read via the same public loader while injecting an already-enriched projection in memory.
    original = service._load_json
    def read(path, default):
        value = original(path, default)
        if Path(path).name == "parameter_heatmap_payload.json":
            value["shared_artifact_metadata"] = copy.deepcopy(summary["shared_artifact_metadata"])
        return value
    service._load_json = read
    assert service.load_persisted_parameter_matrix_payload(RID)["shared_artifact_metadata"] == summary["shared_artifact_metadata"]


@pytest.mark.parametrize("axes", [0, 1])
def test_single_candidate_no_domain_build_persist_load(tmp_path, monkeypatch, axes):
    service, summary, _, sp = fixture(tmp_path, candidate_count=1)
    monkeypatch.setattr(service, "_infer_param_axes", lambda rows: ["n"][:axes])
    payload = service._build_portfolio_parameter_matrix_payload(
        run_id=RID, overview={"rows": summary["rows"]}, overview_path=sp,
        ranking_config_override=None, acceptance_config_override=None)
    assert payload["availability"] == "no_parameter_domain"
    assert payload["rows"] == []
    assert payload["source_row_count"] == 1
    saved = sp.parent / "roundtrip.json"
    service._write_json(saved, payload)
    monkeypatch.setattr(service, "_chart_path", lambda run, name: saved)
    before = (saved.read_bytes(), saved.stat().st_mtime_ns)
    loaded = service.load_persisted_parameter_matrix_payload(RID)
    assert loaded["rows"] == []
    assert loaded["shared_artifact_metadata"] == summary["shared_artifact_metadata"]
    assert (saved.read_bytes(), saved.stat().st_mtime_ns) == before


@pytest.mark.parametrize("change", ["empty_matrix", "wrong_count", "nonempty_no_domain"])
def test_no_domain_exception_does_not_relax_matrix_binding(tmp_path, change):
    service, summary, _, _ = fixture(tmp_path)
    original = service._load_json
    def read(path, default):
        value = original(path, default)
        if Path(path).name == "parameter_heatmap_payload.json":
            value["shared_artifact_metadata"] = copy.deepcopy(summary["shared_artifact_metadata"])
            if change == "empty_matrix":
                value["rows"] = []
            else:
                value["availability"] = "no_parameter_domain"
                value["source_row_count"] = 99 if change == "wrong_count" else 2
                if change == "wrong_count":
                    value["rows"] = []
        return value
    service._load_json = read
    with pytest.raises(ResultPackageError, match="binding|no-domain"):
        service.load_persisted_parameter_matrix_payload(RID)


def test_changed_bytes_after_verification_are_rejected(tmp_path, monkeypatch):
    service, _, _, sp = fixture(tmp_path)
    from app.api.payload_builders import parameter_matrix
    original = parameter_matrix.io_read_bytes
    def read(path):
        raw = original(path)
        if path == sp:
            # Same size, valid JSON, changed semantic value after verifier returns.
            return raw.replace(b'"sharpe": 1', b'"sharpe": 9', 1)
        return raw
    monkeypatch.setattr(parameter_matrix, "io_read_bytes", read)
    with pytest.raises(ResultPackageError, match="artifact_hash"):
        service.load_persisted_parameter_matrix_payload(RID)


def test_empty_real_matrix_without_metadata_rejected(tmp_path):
    service, _, hp, _ = fixture(tmp_path, heat_change=lambda p: p.update(rows=[]))
    before = (hp.read_bytes(), hp.stat().st_mtime_ns)
    with pytest.raises(ResultPackageError, match="candidate binding"):
        service.load_persisted_parameter_matrix_payload(RID)
    assert (hp.read_bytes(), hp.stat().st_mtime_ns) == before


@pytest.mark.parametrize("axes", [0, 1])
def test_missing_no_domain_metadata_uses_attested_summary(tmp_path, axes):
    def summary_change(p):
        p["rows"][0]["semantic_combo"] = {} if axes == 0 else {"n": 1}
    service, summary, hp, _ = fixture(
        tmp_path, candidate_count=1, summary_change=summary_change,
        heat_change=lambda p: p.update(
            rows=[], availability="no_parameter_domain", source_row_count=1))
    before = (hp.read_bytes(), hp.stat().st_mtime_ns)
    result = service.load_persisted_parameter_matrix_payload(RID)
    assert result["rows"] == []
    assert result["shared_artifact_metadata"] == summary["shared_artifact_metadata"]
    assert (hp.read_bytes(), hp.stat().st_mtime_ns) == before


def test_removed_descriptor_cannot_hide_committed_matrix(tmp_path):
    def change(p):
        for row in p["rows"]:
            row.pop("candidate_detail_artifact")
    service, _, _, _ = fixture(tmp_path, heat_change=change)
    with pytest.raises(ResultPackageError, match="descriptor"):
        service.load_persisted_parameter_matrix_payload(RID)


def test_false_no_domain_without_metadata_rejected(tmp_path):
    service, _, _, _ = fixture(
        tmp_path, heat_change=lambda p: p.update(
            rows=[], availability="no_parameter_domain", source_row_count=2))
    with pytest.raises(ResultPackageError, match="no-domain"):
        service.load_persisted_parameter_matrix_payload(RID)


def test_missing_projection_reads_committed_summary_without_writing(tmp_path):
    service, summary, hp, _ = fixture(tmp_path)
    hp.rename(hp.with_suffix(".saved"))
    result = service.load_persisted_parameter_matrix_payload(RID)
    assert result == summary
    assert result["schema_version"] == "portfolio_matrix_summary.v1"
    assert not hp.exists()


def test_missing_projection_rejects_invalid_committed_binding(tmp_path):
    service, _, hp, _ = fixture(
        tmp_path, summary_change=lambda p: p["rows"][0]["candidate_detail_artifact"].update(run_id="other")
    )
    hp.rename(hp.with_suffix(".saved"))
    with pytest.raises(ResultPackageError, match="descriptor binding"):
        service.load_persisted_parameter_matrix_payload(RID)
    assert not hp.exists()


def test_present_stale_projection_does_not_use_committed_summary(tmp_path):
    service, _, _, _ = fixture(tmp_path, heat_change=lambda p: p.update(schema_version="wrong"))
    with pytest.raises(ValueError, match="stale or invalid"):
        service.load_persisted_parameter_matrix_payload(RID)
