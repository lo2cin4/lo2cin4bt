"""Real same-result lazy I/O, bounded scheduling, no Rust or formula mocks."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import errno
import hashlib
import json
import os
from pathlib import Path
import threading
import time

import pytest

from app.api.metrics_contract_payload import MetricsContractPayloadService as Service
from tests.test_metrics_contract_payload import _contract_run


def _four_workers(operation):
    start = threading.Barrier(4)

    def worker(index):
        start.wait(timeout=10)
        return operation(index)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(worker, index) for index in range(4)]
        # Join every worker, including when a publication fails.
        outcomes = []
        for future in futures:
            try:
                outcomes.append(future.result(timeout=15))
            except Exception as exc:
                outcomes.append(exc)
    return outcomes


def _no_tmp(root):
    assert list(root.rglob('.s-*.tmp')) == []


def _hashes(root):
    return {str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in root.rglob('*') if p.is_file()}


def _slow_actual_reads(monkeypatch):
    """Hold the real index read handle briefly; never invent an I/O failure."""
    original_open = Path.open
    reader_open = threading.Event()

    @contextmanager
    def held_open(path, *args, **kwargs):
        with original_open(path, *args, **kwargs) as handle:
            reader_open.set()
            time.sleep(0.05)
            yield handle

    def open_file(path, *args, **kwargs):
        mode = args[0] if args else kwargs.get('mode', 'r')
        if path.name == 'metrics_overview_payload.json' and mode == 'r':
            return held_open(path, *args, **kwargs)
        return original_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, 'open', open_file)
    return reader_open


def test_four_workers_cold_same_result_generate_once_then_warm_read_only(tmp_path, monkeypatch):
    initial, run_id, _ = _contract_run(tmp_path)
    services = [Service(initial.registry) for _ in range(4)]
    mutex = threading.Lock()
    all_generating = threading.Event()
    generation_count = 0
    writes = []
    original_validate = Service._validate_plot_bundle
    original_replace = os.replace
    reader_open = _slow_actual_reads(monkeypatch)

    def validate(payload):
        nonlocal generation_count
        original_validate(payload)
        with mutex:
            generation_count += 1
            if generation_count == 4:
                all_generating.set()
        # This exposes the cold check/write race without requiring four generators:
        # after serialization only the first generator takes this bounded wait.
        all_generating.wait(0.25)

    def replace(source, target):
        if Path(target).name == 'metrics_overview_payload.json':
            with mutex:
                ordinal = len(writes)
                writes.append(str(target))
            if ordinal:
                reader_open.wait(0.25)
        return original_replace(source, target)

    monkeypatch.setattr(Service, '_validate_plot_bundle', staticmethod(validate))
    monkeypatch.setattr(os, 'replace', replace)
    cold = _four_workers(lambda i: services[i].load(run_id))
    errors = [item for item in cold if isinstance(item, Exception)]
    print('cold_same_result', json.dumps({'generations':generation_count, 'writes':len(writes),
                                         'winerrors':[getattr(e,'winerror',None) for e in errors]}))
    _no_tmp(tmp_path)
    assert not errors, [repr(e) for e in errors]
    assert generation_count == len(writes) == 1
    assert all(item == cold[0] for item in cold)
    assert cold[0]['rows'][0]['total_return'] == pytest.approx(0.01)
    assert cold[0]['rows'][0]['sharpe'] == pytest.approx(1.2)
    snapshot = _hashes(tmp_path)
    for _ in range(3):
        warm = _four_workers(lambda i: (
            services[i].load(run_id),
            services[i].load_series(run_id, candidate_ids=['candidate_a:single_backtest:fixed']),
        ))
        for item in warm:
            assert not isinstance(item, Exception), repr(item)
            assert item[0] == cold[0]
            assert item[1]['series'][0]['y'] == [100.0, 101.0]
    assert len(writes) == generation_count == 1
    assert _hashes(tmp_path) == snapshot
    _no_tmp(tmp_path)
    print("warm_same_result", json.dumps({"workers":4, "cycles":3, "summary_reads":12, "series_reads":12, "writes":len(writes), "artifact_hash_count":len(snapshot), "artifact_growth":0, "owned_tmp_leftovers":0}))


def test_same_result_forced_write_and_reads_are_safe(tmp_path, monkeypatch):
    initial, run_id, _ = _contract_run(tmp_path)
    expected = initial.load(run_id)
    services = [Service(initial.registry) for _ in range(4)]
    _slow_actual_reads(monkeypatch)
    actual = _four_workers(lambda i: services[i].load(run_id, force=i % 2 == 0))
    _no_tmp(tmp_path)
    assert all(item == expected for item in actual), [repr(item) for item in actual if isinstance(item, Exception)]


def test_failed_publication_reaches_all_waiters_without_false_success(tmp_path, monkeypatch):
    initial, run_id, _ = _contract_run(tmp_path)
    services = [Service(initial.registry) for _ in range(4)]
    output = initial.registry.resolve_run_paths(run_id)['chart_payload_dir']/'metrics_overview_payload.json'
    original_replace = os.replace
    raised = []

    def fail_index(source, target):
        if Path(target).name == output.name:
            error = PermissionError(errno.EACCES, 'injected index publication failure')
            raised.append(error)
            raise error
        return original_replace(source, target)

    with monkeypatch.context() as scoped:
        scoped.setattr(os, 'replace', fail_index)
        actual = _four_workers(lambda i: services[i].load(run_id))
    assert len(raised) == 4
    assert all(isinstance(item, PermissionError) and item in raised for item in actual)
    assert not output.exists()
    _no_tmp(tmp_path)
    # Failure must release synchronization and allow a subsequent real publication.
    assert initial.load(run_id)['rows'][0]['total_return'] == pytest.approx(0.01)
    _no_tmp(tmp_path)


def test_read_failure_preserves_cause_and_releases_lock(tmp_path, monkeypatch):
    service, run_id, _ = _contract_run(tmp_path)
    expected = service.load(run_id)
    from app.api import metrics_contract_payload

    original_read = metrics_contract_payload.io_read_text
    error = PermissionError(errno.EACCES, 'injected index read failure')

    def fail_read(path, *args, **kwargs):
        if path.name == 'metrics_overview_payload.json':
            raise error
        return original_read(path, *args, **kwargs)

    with monkeypatch.context() as scoped:
        scoped.setattr(metrics_contract_payload, 'io_read_text', fail_read)
        with pytest.raises(ValueError, match='Unable to read JSON artifact') as raised:
            service.load(run_id)
    assert raised.value.__cause__ is error
    assert service.load(run_id) == expected
    _no_tmp(tmp_path)


def test_different_result_roots_do_not_serialize_each_other(tmp_path, monkeypatch):
    first, run_id, _ = _contract_run(tmp_path / 'first')
    second, other_id, _ = _contract_run(tmp_path / 'second')
    assert run_id == other_id  # Lock identity includes the root, not only run_id.
    services = [first, second, Service(first.registry), Service(second.registry)]
    both_generating = threading.Barrier(2)
    original_validate = Service._validate_plot_bundle

    def validate(payload):
        original_validate(payload)
        both_generating.wait(timeout=5)

    monkeypatch.setattr(Service, '_validate_plot_bundle', staticmethod(validate))
    results = _four_workers(lambda i: services[i].load(run_id))
    assert all(isinstance(item, dict) for item in results), [repr(item) for item in results]
    assert results[0] == results[2]
    assert results[1] == results[3]
    _no_tmp(tmp_path)


def test_existing_cache_does_not_bypass_shared_content_verification(tmp_path):
    service, run_id, _ = _contract_run(tmp_path)
    service.load(run_id)
    path = next(service.registry.resolve_run_paths(run_id)['shared_series_dir'].glob('*.json'))
    content = path.read_bytes()
    assert b'101.0' in content
    path.write_bytes(content.replace(b'101.0', b'999.0'))
    with pytest.raises(ValueError, match='artifact_hash|content hash'):
        service.load_series(run_id, candidate_ids=['candidate_a:single_backtest:fixed'])
    _no_tmp(tmp_path)
