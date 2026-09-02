from concurrent.futures import ThreadPoolExecutor
import threading

import pytest

from app.runtime.registry import AppRegistry
from app.runtime.result_dependencies import ResultDependencies, ResultDependencyError


def refs(run_id="source"):
    return [
        {
            "run_id": run_id,
            "candidate_id": "example:single_backtest:fixed",
            "content_hash": "a" * 64,
        }
    ]


def test_reserved_and_saved_results_block_deletion(tmp_path):
    store = ResultDependencies(tmp_path)
    store.reserve("composition", refs(), verify_source=lambda _: None)
    for retain in (False, True):
        if retain:
            store.retain("composition")
        with pytest.raises(ResultDependencyError) as error:
            with store.deletion_guard("source"):
                pytest.fail("must not start deleting")
        assert error.value.code == "result_is_referenced"
        assert error.value.dependents == ["composition"]


def test_failed_verification_leaves_no_reservations(tmp_path):
    store = ResultDependencies(tmp_path)

    def verify(_):
        raise ValueError("artifact hash changed")

    with pytest.raises(ValueError, match="hash changed"):
        store.reserve("composition", refs(), verify_source=verify)
    assert store.dependents("source") == []


def test_reservations_persist_across_service_instances(tmp_path):
    ResultDependencies(tmp_path).reserve(
        "composition", refs(), verify_source=lambda _: None
    )
    assert ResultDependencies(tmp_path).dependents("source") == ["composition"]


def test_cancel_releases_only_unsaved_reservations(tmp_path):
    store = ResultDependencies(tmp_path)
    store.reserve("canceled", refs(), verify_source=lambda _: None)
    store.release_reservation("canceled")
    assert store.dependents("source") == []
    store.reserve("saved", refs(), verify_source=lambda _: None)
    store.retain("saved")
    with pytest.raises(ResultDependencyError, match="explicit result deletion"):
        store.release_reservation("saved")


def test_delete_composition_releases_references_only_on_success(tmp_path):
    store = ResultDependencies(tmp_path)
    store.reserve("composition", refs(), verify_source=lambda _: None)
    store.retain("composition")
    with pytest.raises(OSError):
        with store.deletion_guard("composition"):
            raise OSError("file locked")
    assert store.dependents("source") == ["composition"]
    with store.deletion_guard("composition"):
        pass
    assert store.dependents("source") == []


def test_reject_nested_composition_duplicate_and_path_traversal(tmp_path):
    store = ResultDependencies(tmp_path)
    store.reserve("composition", refs(), verify_source=lambda _: None)
    with pytest.raises(ResultDependencyError, match="Nested"):
        store.reserve("outer", refs("composition"), verify_source=lambda _: None)
    with pytest.raises(ResultDependencyError, match="duplicated"):
        store.reserve("duplicate", refs() * 2, verify_source=lambda _: None)
    with pytest.raises(ResultDependencyError, match="invalid"):
        with store.deletion_guard("../source"):
            pass


def test_registry_deletion_uses_same_dependency_guard_before_touching_files(tmp_path):
    registry = AppRegistry(tmp_path)
    marker = registry.build_run_paths("source")["snapshot_dir"] / "original.txt"
    marker.write_text("preserve me")
    registry.result_dependencies.reserve(
        "composition", refs(), verify_source=lambda _: None
    )
    with pytest.raises(ResultDependencyError):
        registry.delete_run_artifacts("source")
    assert marker.read_text() == "preserve me"
    registry.result_dependencies.release_reservation("composition")
    registry.delete_run_artifacts("source")
    assert not marker.exists()


def test_delete_and_reserve_cannot_race_between_verification_and_pin(tmp_path):
    store = ResultDependencies(tmp_path)
    verified = threading.Event()
    allow_reserve = threading.Event()

    def verify(_):
        verified.set()
        assert allow_reserve.wait(3)

    def reserve():
        store.reserve("composition", refs(), verify_source=verify)

    def delete():
        with ResultDependencies(tmp_path).deletion_guard("source"):
            pytest.fail("source must remain pinned")

    with ThreadPoolExecutor(max_workers=2) as workers:
        reserving = workers.submit(reserve)
        assert verified.wait(3)
        deleting = workers.submit(delete)
        allow_reserve.set()
        reserving.result(timeout=5)
        with pytest.raises(ResultDependencyError):
            deleting.result(timeout=5)
