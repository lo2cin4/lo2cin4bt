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


def test_scheduler_receipt_keeps_primary_and_job_timing_boundaries(tmp_path, monkeypatch):
    import json
    from datetime import datetime, timedelta, timezone
    repo=tmp_path/'repo'
    config=repo/'workspace/runs/case.json'
    config.parent.mkdir(parents=True)
    config.write_text('{}')
    monkeypatch.setattr(AppAPIService, '_prewarm_rust_batch_services', lambda self: {})
    service=AppAPIService(repo)
    started=threading.Event()
    release=threading.Event()
    now=[datetime(2026,1,1,tzinfo=timezone.utc)]
    monkeypatch.setattr(service.scheduler,'_now_iso',lambda: now[0].isoformat())
    primary={'status':'completed','created_at':'2026-01-01T00:00:01+00:00','completed_at':'2026-01-01T00:00:11+00:00'}
    monkeypatch.setattr(service.registry,'load_registry_entry',lambda _: primary)
    def run(_path,emit):
        now[0]+=timedelta(seconds=1)
        emit('dataloader','loading')
        now[0]+=timedelta(seconds=10)
        return {'run_id':'fake-run','status':'completed'}
    def payload(_run,**kwargs):
        kwargs['on_step']({'message':'building payload'})
        started.set()
        assert release.wait(5)
    monkeypatch.setattr(service.runtime,'run_autorunner_config',run)
    monkeypatch.setattr(service.payloads,'ensure_run_payloads',payload)
    batch=service.scheduler.submit_batch('autorunner',[str(config)])
    assert started.wait(5)
    running=service.scheduler.get_batch(batch['batch_id'])['jobs'][0]
    assert running['status']=='running' and running['stage']=='postprocessing'
    now[0]+=timedelta(minutes=9)
    release.set()
    terminal=_wait_for_terminal(service,batch['batch_id'])
    path=service.registry.build_run_paths('fake-run')['snapshot_dir']/'run_stage_timing.json'
    deadline=time.monotonic()+5
    while not path.exists() and time.monotonic()<deadline:
        time.sleep(.01)
    receipt=json.loads(path.read_text(encoding='utf-8'))
    assert receipt['run_id']=='fake-run' and receipt['batch_id']==batch['batch_id']
    assert receipt['job_id']==terminal['jobs'][0]['job_id'] and receipt['status']=='completed'
    assert receipt['primary_created_at']==primary['created_at'] and receipt['primary_completed_at']==primary['completed_at']
    assert receipt['stage_durations']['dataloader']==10 and receipt['stage_durations']['postprocessing']==540
    assert receipt['completed_at']!=receipt['primary_completed_at']


def test_scheduler_receipt_write_failure_does_not_change_job_status(tmp_path, monkeypatch):
    repo=tmp_path/'repo'
    config=repo/'workspace/runs/case.json'
    config.parent.mkdir(parents=True)
    config.write_text('{}')
    monkeypatch.setattr(AppAPIService, '_prewarm_rust_batch_services', lambda self: {})
    service=AppAPIService(repo)
    monkeypatch.setattr(service.runtime,'run_autorunner_config',lambda *_: {'run_id':'fake-run','status':'failed'})
    monkeypatch.setattr(service.registry,'load_registry_entry',lambda _: {'status':'failed'})
    monkeypatch.setattr(service.registry,'write_snapshot_file',lambda *_: (_ for _ in ()).throw(OSError('receipt denied')))
    batch=service.scheduler.submit_batch('autorunner',[str(config)])
    terminal=_wait_for_terminal(service,batch['batch_id'])
    deadline=time.monotonic()+5
    while time.monotonic()<deadline:
        terminal=service.scheduler.get_batch(batch['batch_id'])
        if any('receipt' in line.lower() for line in terminal['jobs'][0]['logs']):
            break
        time.sleep(.01)
    assert terminal['jobs'][0]['status']=='failed'
    assert any('receipt' in line.lower() for line in terminal['jobs'][0]['logs'])


def test_scheduler_postprocessing_failure_retains_primary_run_receipt(tmp_path, monkeypatch):
    import json
    repo=tmp_path/'repo'
    config=repo/'workspace/runs/case.json'
    config.parent.mkdir(parents=True)
    config.write_text('{}')
    monkeypatch.setattr(AppAPIService,'_prewarm_rust_batch_services',lambda self: {})
    service=AppAPIService(repo)
    monkeypatch.setattr(service.runtime,'run_autorunner_config',lambda *_: {'run_id':'fake-run','status':'completed'})
    monkeypatch.setattr(service.registry,'load_registry_entry',lambda _: {'status':'completed','created_at':'start','completed_at':'primary-end'})
    def broken(_run, **kwargs):
        kwargs['on_step']({'message':'payload'})
        raise ValueError('payload failure')
    monkeypatch.setattr(service.payloads,'ensure_run_payloads',broken)
    batch=service.scheduler.submit_batch('autorunner',[str(config)])
    terminal=_wait_for_terminal(service,batch['batch_id'])
    path=service.registry.build_run_paths('fake-run')['snapshot_dir']/'run_stage_timing.json'
    deadline=time.monotonic()+5
    while not path.exists() and time.monotonic()<deadline:
        time.sleep(.01)
    data=json.loads(path.read_text(encoding='utf-8'))
    assert terminal['jobs'][0]['status']=='failed' and terminal['jobs'][0]['run_id']=='fake-run'
    assert data['status']=='failed' and data['primary_completed_at']=='primary-end' and 'postprocessing' in data['stage_durations']


def test_scheduler_no_run_id_creates_no_timing_receipt(tmp_path, monkeypatch):
    repo=tmp_path/'repo'
    config=repo/'workspace/runs/case.json'
    config.parent.mkdir(parents=True)
    config.write_text('{}')
    monkeypatch.setattr(AppAPIService,'_prewarm_rust_batch_services',lambda self: {})
    service=AppAPIService(repo)
    monkeypatch.setattr(service.runtime,'run_autorunner_config',lambda *_: {'run_id':None,'status':'failed'})
    monkeypatch.setattr(service.registry,'write_snapshot_file',lambda *_: (_ for _ in ()).throw(AssertionError('must not write')))
    batch=service.scheduler.submit_batch('autorunner',[str(config)])
    terminal=_wait_for_terminal(service,batch['batch_id'])
    assert terminal['jobs'][0]['run_id'] is None and terminal['jobs'][0]['status']=='failed'


def _analysis_scheduler_case(tmp_path: Path):
    import json
    from types import SimpleNamespace
    from app.api.scheduler import AppBatchScheduler
    scheduler = object.__new__(AppBatchScheduler)
    scheduler.runtime = SimpleNamespace(repo_root=tmp_path)
    root = tmp_path / "workspace" / "composition_analysis"
    root.mkdir(parents=True)
    job = {
        "schema_version": "strategy_composition_job.v2", "name": "test",
        "execution_mode": "analyze_saved",
        "saved_composition_identity": {
            "run_id": "20261111_abcdef123456", "composition_output_hash": "sha256:" + "1" * 64,
            "manifest_content_hash": "sha256:" + "2" * 64, "result_package_hash": "sha256:" + "3" * 64,
            "metric_contract_version": "composition_metrics.v2",
        },
        "analysis_window": {"start_time_ms": 0, "end_time_ms": 86400000},
        "calculation": {"schema_version": "strategy_composition_analysis.v2", "risk_free_rate_annual": 0.04,
                        "minimum_acceptable_return_annual": 0.0, "interval_boundary": "left_open_right_closed",
                        "initial_allocation_fee_policy": "no_initial_allocation_fee"},
    }
    path = root / "analysis.json"
    path.write_text(json.dumps(job), encoding="utf-8")
    return scheduler, path, job


def test_scheduler_analysis_root_accepts_valid_v2(tmp_path: Path):
    scheduler, path, _ = _analysis_scheduler_case(tmp_path)
    assert scheduler._resolve_job_config("composition", str(path)) == ("composition", path.resolve())


def test_scheduler_analysis_root_rejects_invalid_v2(tmp_path: Path):
    import json
    import pytest
    scheduler, path, job = _analysis_scheduler_case(tmp_path)
    job["schema_version"] = "strategy_composition_job.v1"
    path.write_text(json.dumps(job), encoding="utf-8")
    with pytest.raises(ValueError):
        scheduler._resolve_job_config("composition", str(path))


def test_scheduler_composition_rejects_other_workspace_root(tmp_path: Path):
    import pytest
    scheduler, path, _ = _analysis_scheduler_case(tmp_path)
    other = tmp_path / "workspace" / "other"
    other.mkdir()
    moved = other / path.name
    moved.write_bytes(path.read_bytes())
    with pytest.raises(ValueError, match="batch config must be under"):
        scheduler._resolve_job_config("composition", str(moved))


def test_event_cursor_resync_after_600_events():
    from app.api.scheduler import AppBatchScheduler
    scheduler = object.__new__(AppBatchScheduler)
    scheduler._lock = threading.Lock()
    scheduler.server_session_id = 'session'
    scheduler._batches = {'b': {'batch_id':'b', 'module':'autorunner', 'status':'running',
        'created_at':'start', 'updated_at':'start', 'completed_at':None, 'jobs':[{'job_id':'j', 'module':'autorunner', 'label':'job', 'status':'running', 'stage':'running', 'run_id':None, 'error':None, 'cancel_requested':False}], 'events':[]}}
    with scheduler._lock:
        scheduler._append_event('b', 'start', {'seq':9999})
    initial = scheduler.get_events_since('b', None)
    assert initial['next_cursor'] == 1 and initial['events'] == []
    with scheduler._lock:
        for _ in range(500):
            scheduler._append_event('b', 'progress', {})
    first = scheduler.get_events_since('b', 1)
    assert [e['seq'] for e in first['events']] == list(range(2, 502))
    with scheduler._lock:
        for _ in range(98):
            scheduler._append_event('b', 'progress', {})
        scheduler._batches['b']['status'] = 'canceled'
        scheduler._batches['b']['jobs'][0]['cancel_requested'] = True
        scheduler._batches['b']['jobs'][0]['status'] = 'canceled'
        scheduler._append_event('b', 'canceled', {})
    next_page = scheduler.get_events_since('b', first['next_cursor'])
    assert [e['seq'] for e in next_page['events']] == list(range(502, 601))
    assert len(scheduler._batches['b']['events']) == 500
    gap = scheduler.get_events_since('b', 0)
    assert gap['resync'] and gap['snapshot']['status'] == 'canceled'
    assert gap['snapshot']['jobs'][0]['cancel_requested'] is True
    assert gap['snapshot']['jobs'][0]['status'] == 'canceled'
    assert gap['next_cursor'] == 600 and gap['events'] == []
    with scheduler._lock:
        scheduler._append_event('b', 'after_snapshot', {})
    assert [e['seq'] for e in scheduler.get_events_since('b', gap['next_cursor'])['events']] == [601]
