"""Behavior contracts for server-owned selected-replay preflight/staging."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from app.runtime.registry import AppRegistry
from app.runtime.selected_replay import (
    SelectedReplayError,
    SelectedReplayRequest,
    SelectedReplayService,
)


PROVENANCE = {
    "model_key": "model-v1",
    "input_key": "input-v1",
    "window_key": "window-v1",
    "seed_key": "seed-v1",
    "build_key": "build-v1",
    "cost_scope": "fees-v1",
    "reservation_scope": "reserve-v1",
}


def fixture_registry(tmp_path: Path) -> tuple[AppRegistry, Path]:
    registry = AppRegistry(tmp_path)
    app_root = registry.app_paths["root"]
    artifact = app_root / "artifacts" / "cash.json"
    artifact.parent.mkdir(parents=True, exist_ok=True)
    artifact.write_text(json.dumps({"schema_version": "cash_financial_events.v1", "rows": [{"amount": "101.00"}]}), encoding="utf-8")
    registry.publish_result_package(
        run_id="source-run",
        workflow="cash",
        candidates=[{"candidate_id": "candidate-1"}],
        artifacts=[{
            "path": artifact,
            "artifact_type": "cash_financial_events.v1",
            "schema_version": "cash_financial_events.v1",
            "candidate_id": "candidate-1",
            "row_count": 1,
        }],
    )
    input_path = app_root / "immutable_inputs" / "market.bin"
    input_path.parent.mkdir(parents=True, exist_ok=True)
    input_bytes = b"sealed-input-v1"
    input_path.write_bytes(input_bytes)
    registry.write_registry_entry({
        "run_id": "source-run",
        "status": "completed",
        "immutable_provenance": PROVENANCE,
        "immutable_inputs": [{
            "relative_path": "immutable_inputs/market.bin",
            "content_hash": "sha256:" + hashlib.sha256(input_bytes).hexdigest(),
        }],
    })
    return registry, artifact


def request(**overrides: object) -> SelectedReplayRequest:
    values = {"source_run_id": "source-run", "source_candidate_id": "candidate-1", "immutable_provenance": dict(PROVENANCE)}
    values.update(overrides)
    return SelectedReplayRequest(**values)


def test_prepare_derives_verified_source_identity_and_stage(tmp_path):
    registry, artifact = fixture_registry(tmp_path)
    plan = SelectedReplayService(registry).prepare(request())
    assert plan.source_run_id == "source-run"
    assert plan.source_candidate_id == "candidate-1"
    assert plan.source_artifact == artifact.resolve()
    assert plan.source_artifact_hash.startswith("sha256:")
    assert plan.stage_dir.is_dir()
    assert (plan.stage_dir / "request.json").is_file()


def test_identical_active_request_deduplicates_to_same_attempt(tmp_path):
    registry, _ = fixture_registry(tmp_path)
    service = SelectedReplayService(registry)
    first = service.prepare(request())
    second = service.prepare(request())
    assert second == first


def test_conflicting_active_provenance_is_typed_and_does_not_mutate_stage(tmp_path):
    registry, _ = fixture_registry(tmp_path)
    service = SelectedReplayService(registry)
    first = service.prepare(request())
    changed = dict(PROVENANCE, build_key="build-v2")
    with pytest.raises(SelectedReplayError, match="active_identity_conflict") as exc:
        service.prepare(request(immutable_provenance=changed))
    assert exc.value.code == "active_identity_conflict"
    assert (first.stage_dir / "request.json").is_file()


def test_cancel_preserves_committed_package_and_records_attempt_diagnostic(tmp_path):
    registry, _ = fixture_registry(tmp_path)
    package_path = registry.result_packages.commit_path("source-run")
    before = package_path.read_bytes()
    service = SelectedReplayService(registry)
    plan = service.prepare(request())
    service.cancel(plan, reason="operator_cancelled")
    assert package_path.read_bytes() == before
    assert json.loads((plan.stage_dir / "status.json").read_text(encoding="utf-8"))["status"] == "cancelled"


def test_mismatch_preserves_committed_package_and_old_artifact(tmp_path):
    registry, artifact = fixture_registry(tmp_path)
    package_path = registry.result_packages.commit_path("source-run")
    before_package = package_path.read_bytes()
    before_artifact = artifact.read_bytes()
    service = SelectedReplayService(registry)
    plan = service.prepare(request())
    service.record_mismatch(plan, code="financial_digest_mismatch", detail="rerun differs")
    assert package_path.read_bytes() == before_package
    assert artifact.read_bytes() == before_artifact
    assert json.loads((plan.stage_dir / "status.json").read_text(encoding="utf-8"))["status"] == "mismatch"


def test_missing_immutable_input_fails_closed_without_execution(tmp_path):
    registry, _ = fixture_registry(tmp_path)
    input_path = registry.app_paths["root"] / "immutable_inputs" / "market.bin"
    input_path.unlink()
    with pytest.raises(SelectedReplayError, match="immutable_input_unavailable") as exc:
        SelectedReplayService(registry).prepare(request())
    assert exc.value.code == "immutable_input_unavailable"


def test_active_retry_revalidates_committed_source_bytes(tmp_path):
    registry, artifact = fixture_registry(tmp_path)
    service = SelectedReplayService(registry)
    service.prepare(request())

    artifact.write_bytes(artifact.read_bytes() + b"\n")

    with pytest.raises(SelectedReplayError, match="source_artifact_invalid") as exc:
        service.prepare(request())
    assert exc.value.code == "source_artifact_invalid"


def test_active_retry_revalidates_immutable_input_bytes(tmp_path):
    registry, _ = fixture_registry(tmp_path)
    service = SelectedReplayService(registry)
    service.prepare(request())
    input_path = registry.app_paths["root"] / "immutable_inputs" / "market.bin"
    input_path.write_bytes(b"mutated-input-v2")

    with pytest.raises(SelectedReplayError, match="immutable_input_mismatch") as exc:
        service.prepare(request())
    assert exc.value.code == "immutable_input_mismatch"


def test_active_retry_rejects_tampered_source_artifact_locator(tmp_path):
    registry, _ = fixture_registry(tmp_path)
    service = SelectedReplayService(registry)
    service.prepare(request())
    app_root = registry.app_paths["root"]
    active_path = next((app_root / "selected_replay_attempts").glob("*.json"))
    active = json.loads(active_path.read_text(encoding="utf-8"))
    active["source_artifact_relative"] = "../outside-artifact"
    active_path.write_text(json.dumps(active), encoding="utf-8")

    with pytest.raises(SelectedReplayError, match="source_artifact_invalid") as exc:
        service.prepare(request())
    assert exc.value.code == "source_artifact_invalid"


def test_active_retry_rejects_tampered_stage_path_outside_app_root(tmp_path):
    registry, _ = fixture_registry(tmp_path)
    service = SelectedReplayService(registry)
    service.prepare(request())
    app_root = registry.app_paths["root"]
    active_path = next((app_root / "selected_replay_attempts").glob("*.json"))
    outside = app_root.parent / "outside-stage"
    outside.mkdir(parents=True, exist_ok=True)
    (outside / "request.json").write_text("{}", encoding="utf-8")
    active = json.loads(active_path.read_text(encoding="utf-8"))
    active["stage_relative"] = "../outside-stage"
    active_path.write_text(json.dumps(active), encoding="utf-8")

    with pytest.raises(SelectedReplayError, match="stage_path_invalid") as exc:
        service.prepare(request())
    assert exc.value.code == "stage_path_invalid"
