from __future__ import annotations

from pathlib import Path
import gc
import threading
import time
import weakref

from app.api.service import AppAPIService


def test_selected_replay_cancel_keeps_source_run_and_closes_attempt(tmp_path, monkeypatch):
    from tests.test_cash_selected_replay import fixture_registry, request
    from app.runtime.selected_replay import SelectedReplayService
    registry, artifact = fixture_registry(tmp_path)
    service = AppAPIService(tmp_path)
    service.scheduler.registry = registry
    plan = SelectedReplayService(registry).prepare(request())
    monkeypatch.setattr(SelectedReplayService, "prepare_candidate", lambda *_: plan)
    package_path = registry.result_packages.commit_path("source-run")
    before = package_path.read_bytes(), artifact.read_bytes()
    entered, release = threading.Event(), threading.Event()
    def execute(_plan, emit):
        entered.set()
        release.wait(2)
        emit("replay_inputs", "verified inputs")
        raise AssertionError("cancel should interrupt emit")
    monkeypatch.setattr(service.runtime, "run_selected_replay", execute)
    monkeypatch.setattr(registry, "delete_run_artifacts", lambda *_: (_ for _ in ()).throw(AssertionError("source cleanup forbidden")))
    batch = service.scheduler.submit_selected_replay("source-run", "candidate-1")
    assert entered.wait(2)
    service.scheduler.cancel_batch(batch["batch_id"])
    release.set()
    terminal = _wait_for_terminal(service, batch["batch_id"])
    assert terminal["status"] == "canceled"
    assert terminal["jobs"][0]["run_id"] == "source-run"
    assert before == (package_path.read_bytes(), artifact.read_bytes())


def _wait_for_terminal(service: AppAPIService, batch_id: str, timeout: float = 5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        batch = service.scheduler.get_batch(batch_id)
        if batch["status"] in {"completed", "failed", "partial", "canceled"}:
            return batch
        time.sleep(0.01)
    raise AssertionError("scheduler batch did not reach terminal state")


def test_scheduler_runs_selected_jobs_fifo_with_global_concurrency_one(
    tmp_path: Path,
    monkeypatch,
) -> None:
    repo = tmp_path / "repo"
    config_root = repo / "workspace" / "runs"
    config_root.mkdir(parents=True)
    configs = []
    for name in ("first", "second", "third"):
        path = config_root / f"{name}.json"
        path.write_text("{}", encoding="utf-8")
        configs.append(path)
    service = AppAPIService(repo)
    monkeypatch.setattr(service.payloads, "ensure_run_payloads", lambda *_args, **_kwargs: None)
    lock = threading.Lock()
    active = 0
    maximum_active = 0
    started: list[str] = []

    def run(config_path: str, emit):
        nonlocal active, maximum_active
        name = Path(config_path).stem
        with lock:
            active += 1
            maximum_active = max(maximum_active, active)
            started.append(name)
        emit("backtester", f"{name}-message")
        time.sleep(0.04)
        with lock:
            active -= 1
        if name == "second":
            raise RuntimeError("synthetic failure")
        return {"run_id": None, "status": "completed"}

    monkeypatch.setattr(service.runtime, "run_autorunner_config", run)
    batch = service.scheduler.submit_batch("autorunner", [str(path) for path in configs])
    terminal = _wait_for_terminal(service, batch["batch_id"])

    assert maximum_active == 1
    assert started == ["first", "second", "third"]
    assert [job["status"] for job in terminal["jobs"]] == [
        "completed",
        "failed",
        "completed",
    ]
    for expected_name, job in zip(("first", "second", "third"), terminal["jobs"]):
        assert any(expected_name + "-message" in line for line in job["logs"])
        assert all(
            other_name + "-message" not in line
            for other_name in {"first", "second", "third"} - {expected_name}
            for line in job["logs"]
        )
        assert job["process"]["exit_observed"] is True
        assert job["resources"]["capacity_held"] is False


def test_scheduler_bounds_terminal_batch_memory(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "repo"
    config = repo / "workspace" / "runs" / "case.json"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    service = AppAPIService(repo)
    monkeypatch.setattr(
        service.payloads, "ensure_run_payloads", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        service.runtime,
        "run_autorunner_config",
        lambda *_args, **_kwargs: {"run_id": None, "status": "completed"},
    )
    monkeypatch.setattr(
        "app.api.scheduler._MAX_RETAINED_TERMINAL_BATCHES", 2, raising=False
    )

    batch_ids = []
    for _ in range(4):
        batch = service.scheduler.submit_batch("autorunner", [str(config)])
        batch_ids.append(batch["batch_id"])
        _wait_for_terminal(service, batch["batch_id"])

    with service.scheduler._lock:  # noqa: SLF001 - bounded retention evidence.
        assert len(service.scheduler._batches) <= 2  # noqa: SLF001
        assert batch_ids[-1] in service.scheduler._batches  # noqa: SLF001


def test_scheduler_does_not_retain_runtime_result_objects(
    tmp_path: Path, monkeypatch
) -> None:
    repo = tmp_path / "repo"
    config = repo / "workspace" / "runs" / "case.json"
    config.parent.mkdir(parents=True)
    config.write_text("{}", encoding="utf-8")
    service = AppAPIService(repo)
    monkeypatch.setattr(
        service.payloads, "ensure_run_payloads", lambda *_args, **_kwargs: None
    )
    observed: list[weakref.ReferenceType[dict]] = []

    class RuntimeResult(dict):
        pass

    def run(*_args, **_kwargs):
        result = RuntimeResult(
            run_id=None,
            status="completed",
            transient_payload=bytearray(4 * 1024 * 1024),
        )
        observed.append(weakref.ref(result))
        return result

    monkeypatch.setattr(service.runtime, "run_autorunner_config", run)
    batch = service.scheduler.submit_batch("autorunner", [str(config)])
    _wait_for_terminal(service, batch["batch_id"])
    for _ in range(5):
        gc.collect()
        if observed[0]() is None:
            break
        time.sleep(0.02)

    assert observed[0]() is None
