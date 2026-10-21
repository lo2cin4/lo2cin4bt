"""Real shared-family integrity regressions; no Rust and no process-safety claim."""
from concurrent.futures import ThreadPoolExecutor
import gc
import hashlib
import json
import os
from pathlib import Path
import threading

import pytest

from app.api import shared_chart_series as module
from app.api.shared_chart_series import SharedChartSeriesStore as Store
from app.runtime.registry import AppRegistry
from app.runtime import artifact_coordination as coordination
from tests.test_shared_chart_series import _commit_shared_files


def workers(operation):
    start = threading.Barrier(4)

    def run(i):
        start.wait(5)
        return operation(i)

    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(run, i) for i in range(4)]
        outcomes = []
        for future in futures:
            try:
                outcomes.append(future.result(timeout=10))
            except Exception as exc:
                outcomes.append(exc)
    return outcomes


def files(store, run):
    return sorted(store._path(run, '0' * 64).parent.glob('*.json'))


def verify_refs(stores, run, kinds, refs, value):
    errors = []
    for store, kind, ref in zip(stores, kinds, refs):
        try:
            assert isinstance(ref, dict), repr(ref)
            assert ref['kind'] == kind
            assert store._load_envelope(run, ref, expected_kind=kind,
                                        verify_package=False) == value
        except Exception as exc:
            errors.append(repr(exc))
    _commit_shared_files(stores[0], run)
    for store, kind, ref in zip(stores, kinds, refs):
        try:
            assert store.load(run, ref, expected_kind=kind) == value
        except Exception as exc:
            errors.append(repr(exc))
    assert not errors, errors


@pytest.mark.parametrize('kinds', [('A', 'B', 'A', 'B'), ('A',) * 4])
def test_four_first_writers_preserve_every_ref(tmp_path, monkeypatch, kinds):
    stores = [Store(AppRegistry(tmp_path)) for _ in range(4)]
    run, value = 'race', {'x': [1, 2], 'y': [3, 4]}
    original = Store.write_json
    guard, arrived = threading.Lock(), threading.Event()
    publications = []
    physical_write = threading.Lock()

    def publish(path, payload):
        with guard:
            publications.append(payload['kind'])
            if len(publications) == 4:
                arrived.set()
        # Bounded rendezvous, never a barrier inside the prospective family lock.
        arrived.wait(0.5)
        # Serialize only the actual replacement, after every writer chose its key.
        # This isolates ref invalidation from Windows simultaneous-replace errors.
        with physical_write:
            return original(path, payload)

    with monkeypatch.context() as scoped:
        scoped.setattr(Store, 'write_json', staticmethod(publish))
        refs = workers(lambda i: stores[i].put(run, kinds[i], value))
    print('publication_kinds', publications, 'returned_refs', refs)
    verify_refs(stores, run, kinds, refs, value)
    assert len(publications) == len(set(kinds))
    assert len(files(stores[0], run)) == len(set(kinds))
    for i in range(4):
        for j in range(4):
            assert (refs[i] == refs[j]) == (kinds[i] == kinds[j])
    snapshot = {p: p.read_bytes() for p in files(stores[0], run)}
    with monkeypatch.context() as scoped:
        scoped.setattr(Store, 'write_json', lambda *a: pytest.fail('warm write'))
        assert workers(lambda i: stores[i].put(run, kinds[i], value)) == refs
    assert snapshot == {p: p.read_bytes() for p in files(stores[0], run)}
    assert not list(tmp_path.rglob('.s-*.tmp'))


VARIANTS = ['schema_version', 'contract_id', 'run_id', 'series_id', 'value',
            'kind_missing', 'kind_null', 'kind_empty', 'kind_space',
            'kind_number', 'kind_list', 'kind_object', 'nonobject',
            'malformed', 'value_missing']


def damage(path, variant):
    envelope = Store.read_json(path)
    if variant == 'nonobject':
        path.write_text('[]', encoding='utf-8')
        return
    if variant == 'malformed':
        path.write_text('{', encoding='utf-8')
        return
    if variant.endswith('_missing'):
        del envelope[variant.removesuffix('_missing')]
    elif variant.startswith('kind_'):
        envelope['kind'] = {'null': None, 'empty': '', 'space': ' ',
                            'number': 1, 'list': [], 'object': {}}[variant[5:]]
    else:
        envelope[variant] = {'series_id': 'f' * 64, 'value': [999]}.get(variant, 'wrong')
    path.write_text(json.dumps(envelope), encoding='utf-8')


@pytest.mark.parametrize('kind', ['A', 'B'])
@pytest.mark.parametrize('variant', VARIANTS)
def test_damaged_base_rejected_before_kind_selection(tmp_path, kind, variant):
    store, run = Store(AppRegistry(tmp_path)), 'damage'
    value = None if variant == 'value_missing' else [1, 2]
    ref = store.put(run, 'A', value)
    path = store._path(run, ref['series_id'])
    damage(path, variant)
    before = path.read_bytes()
    with pytest.raises((ValueError, FileNotFoundError)):
        store.put(run, kind, value)
    assert path.read_bytes() == before
    assert files(store, run) == [path]


@pytest.mark.parametrize('variant', VARIANTS + ['kind_wrong'])
def test_damaged_salted_rejected(tmp_path, variant):
    store, run = Store(AppRegistry(tmp_path)), 'salted'
    value = None if variant == 'value_missing' else [1, 2]
    base = store.put(run, 'A', value)
    salted = store.put(run, 'B', value)
    path = store._path(run, salted['series_id'])
    if variant == 'kind_wrong':
        envelope = store.read_json(path)
        envelope['kind'] = 'C'
        path.write_text(json.dumps(envelope), encoding='utf-8')
    else:
        damage(path, variant)
    before = {p: p.read_bytes() for p in files(store, run)}
    with pytest.raises((ValueError, FileNotFoundError)):
        store.put(run, 'B', value)
    assert before == {p: p.read_bytes() for p in files(store, run)}
    assert store._load_envelope(run, base, expected_kind='A', verify_package=False) == value


def test_valid_salted_cannot_hide_bad_base(tmp_path):
    store, run = Store(AppRegistry(tmp_path)), 'bad-base'
    ref = store.put(run, 'A', [1])
    store.put(run, 'B', [1])
    damage(store._path(run, ref['series_id']), 'contract_id')
    with pytest.raises(ValueError):
        store.put(run, 'B', [1])


@pytest.mark.parametrize('value', [None, {'字': [1, 2], 'x': 3}])
def test_legacy_and_salted_algorithms_and_public_refs(tmp_path, value):
    store, run = Store(AppRegistry(tmp_path)), 'compat'
    raw = Store._canonical_bytes(value)
    refs = [store.put(run, k, value) for k in ['甲', '乙']]
    assert refs[0]['series_id'] == hashlib.sha256(raw).hexdigest()
    assert refs[1]['series_id'] == hashlib.sha256(raw + b'\0' + '乙'.encode()).hexdigest()
    verify_refs([store, store], run, ['甲', '乙'], refs, value)


@pytest.mark.parametrize('dimension', ['run', 'value', 'root'])
def test_unrelated_families_overlap(tmp_path, monkeypatch, dimension):
    stores = [Store(AppRegistry(tmp_path / ('other' if dimension == 'root' and i else 'root')))
              for i in range(2)]
    barrier = threading.Barrier(2)
    original = Store.write_json

    def publish(path, payload):
        barrier.wait(3)
        original(path, payload)

    monkeypatch.setattr(Store, 'write_json', staticmethod(publish))
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(stores[i].put, str(i) if dimension == 'run' else 'r',
                               'A', [i] if dimension == 'value' else [1]) for i in range(2)]
        assert all(isinstance(f.result(5), dict) for f in futures)


@pytest.mark.parametrize('failure', ['publish', 'read'])
def test_failure_preserves_base_cause_and_releases_for_other_thread(tmp_path, monkeypatch, failure):
    store, run = Store(AppRegistry(tmp_path)), 'failure'
    base = store.put(run, 'A', [1])
    path = store._path(run, base['series_id'])
    before = path.read_bytes()
    sentinel = path.parent / '.s-foreign.tmp'
    sentinel.write_bytes(b'foreign')
    error = PermissionError('injected shared failure')

    def fail(*args, **kwargs):
        raise error

    with monkeypatch.context() as scoped:
        if failure == 'publish':
            scoped.setattr(os, 'replace', fail)
        else:
            scoped.setattr(Path, 'read_text', fail)
        with pytest.raises((PermissionError, FileNotFoundError)) as raised:
            store.put(run, 'B', [1])
    assert raised.value is error or raised.value.__cause__ is error
    assert path.read_bytes() == before
    assert list(path.parent.glob('.s-*.tmp')) == [sentinel]
    assert sentinel.read_bytes() == b'foreign'
    with ThreadPoolExecutor(max_workers=1) as pool:
        ref = pool.submit(store.put, run, 'B', [1]).result(5)
    verify_refs([store, store], run, ['A', 'B'], [base, ref], [1])


def _coordinator_key(path):
    return (coordination.physical_identity(path.parents[3]),
            coordination.stripe_index(path.parents[1].name, 'shared', path.stem))


def test_idle_locks_and_reentrancy(tmp_path):
    # Assert actual coordinator ownership/depth, then idle weak-state expiry.
    lock_context = module._shared_family_lock
    for i in range(12):
        store = Store(AppRegistry(tmp_path / str(i)))
        key = store._path('r', hashlib.sha256(b'[1]').hexdigest())
        state_key = _coordinator_key(key)
        with lock_context(key):
            assert coordination._STATES[state_key].depth == 1
            with lock_context(key):
                assert coordination._STATES[state_key].depth == 2
                store.put('r', 'A', [1])
                assert coordination._STATES[state_key].depth == 2
            assert coordination._STATES[state_key].depth == 1
        gc.collect()
        assert state_key not in coordination._STATES


def test_waiters_keep_family_lock_alive_across_gc(tmp_path, monkeypatch):
    from contextlib import contextmanager
    store = Store(AppRegistry(tmp_path))
    key = store._path('waiters', hashlib.sha256(b'[1]').hexdigest())
    state_key = _coordinator_key(key)
    real_context = module._shared_family_lock
    entered, writing, release = threading.Event(), threading.Event(), threading.Event()
    guard = threading.Lock()
    starts = 0
    original_write = Store.write_json

    def bounded_write(path, payload):
        writing.set()
        assert release.wait(5), 'parent must release the actual writer'
        return original_write(path, payload)

    @contextmanager
    def announce(path):
        nonlocal starts
        with guard:
            starts += 1
            if starts == 4:
                entered.set()
        with real_context(path):
            yield

    monkeypatch.setattr(module, '_shared_family_lock', announce)
    monkeypatch.setattr(Store, 'write_json', staticmethod(bounded_write))
    with ThreadPoolExecutor(max_workers=4) as pool:
        try:
            with real_context(key):
                held = coordination._STATES[state_key]
                futures = [pool.submit(Store(AppRegistry(tmp_path)).put, 'waiters',
                                       'A' if i % 2 else 'B', [1]) for i in range(4)]
                assert entered.wait(3)
                gc.collect()
                assert coordination._STATES[state_key] is held
                assert held.depth == 1
                assert all(not f.done() for f in futures)
            del held  # only real holders/waiters may keep the weak state alive
            assert writing.wait(5)
            gc.collect()
            assert coordination._STATES[state_key].depth == 1
        finally:
            release.set()
        refs = [f.result(5) for f in futures]
    gc.collect()
    assert state_key not in coordination._STATES
    verify_refs([store] * 4, 'waiters', ['B', 'A', 'B', 'A'], refs, [1])


@pytest.mark.parametrize('field', ['schema_version', 'contract_id', 'run_id', 'series_id'])
def test_missing_identity_fields_rejected_for_both_kinds(tmp_path, field):
    store = Store(AppRegistry(tmp_path))
    ref = store.put('r', 'A', [1])
    path = store._path('r', ref['series_id'])
    envelope = store.read_json(path)
    del envelope[field]
    path.write_text(json.dumps(envelope), encoding='utf-8')
    for kind in ['A', 'B']:
        with pytest.raises(ValueError):
            store.put('r', kind, [1])
    assert files(store, 'r') == [path]


def test_all_failed_waiters_propagate_and_retry(tmp_path, monkeypatch):
    store = Store(AppRegistry(tmp_path))
    error = PermissionError('publication denied')

    def fail(*args):
        raise error

    with monkeypatch.context() as scoped:
        scoped.setattr(os, 'replace', fail)
        outcomes = workers(lambda i: Store(store.registry).put('r', 'A', [1]))
    assert all(item is error for item in outcomes)
    assert not files(store, 'r')
    assert not list(tmp_path.rglob('.s-*.tmp'))
    refs = workers(lambda i: Store(store.registry).put('r', 'A', [1]))
    verify_refs([store] * 4, 'r', ['A'] * 4, refs, [1])


def test_legacy_kind_change_is_not_authenticated_by_value_only_hash(tmp_path):
    store = Store(AppRegistry(tmp_path))
    ref = store.put('r', 'A', [1])
    path = store._path('r', ref['series_id'])
    envelope = store.read_json(path)
    envelope['kind'] = 'B'
    path.write_text(json.dumps(envelope), encoding='utf-8')
    with pytest.raises(ValueError):
        store._load_envelope('r', ref, expected_kind='A', verify_package=False)
    # Without trusted prior ref/package, a valid legacy kind is not authenticated.
    assert store.put('r', 'B', [1])['series_id'] == ref['series_id']


def test_orphan_salted_ref_and_canonical_order_remain_readable(tmp_path):
    store = Store(AppRegistry(tmp_path))
    value = {'b': 2, 'a': 1}
    raw = Store._canonical_bytes(value)
    series_id = hashlib.sha256(raw + b'\0A').hexdigest()
    ref = dict(schema_version=module.SHARED_SERIES_REF_SCHEMA_VERSION,
               series_id=series_id, kind='A')
    store.write_json(store._path('r', series_id), dict(
        schema_version=module.SHARED_SERIES_SCHEMA_VERSION,
        contract_id=module.SHARED_SERIES_CONTRACT_ID, run_id='r',
        series_id=series_id, kind='A', value=value))
    base = store.put('r', 'A', {'a': 1, 'b': 2})
    assert base['series_id'] == hashlib.sha256(raw).hexdigest()
    verify_refs([store, store], 'r', ['A', 'A'], [base, ref], value)
