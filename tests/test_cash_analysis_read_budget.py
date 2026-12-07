import json
from unittest.mock import patch

import pytest

from app.api.cash_analysis_contract import CashAnalysisContract


def test_request_scope_manifest_index_and_canonical_isolation(tmp_path, monkeypatch):
    import os
    from app.runtime.result_package import ResultPackageStore, ResultPackageError, _read_scope_state
    from app.api.service import _matrix_executable_read_scope, _matrix_canonical_scope, _verified_matrix_canonical
    store = ResultPackageStore(tmp_path)
    paths = []
    for cid in ('c-1', 'c-2'):
        path = tmp_path / (cid + '.json')
        path.write_text(json.dumps({'schema_version':'candidate_detail_artifact.v1',
            'contract_id':'lo2cin4bt.candidate_detail_artifact.v1', 'run_id':'run-1',
            'backtest_id':cid, 'rows':[{'value':1}]}), encoding='utf8')
        paths.append({'path':path, 'artifact_type':'candidate_detail_json', 'schema_version':'candidate_detail_artifact.v1', 'row_count':1, 'candidate_id':cid})
    store.publish(run_id='run-1', workflow='matrix', candidates=[{'candidate_id':'c-1'}, {'candidate_id':'c-2'}], artifacts=paths)
    commit = store.commit_path('run-1')
    original_commit = commit.read_bytes()
    stamp = commit.stat().st_mtime_ns
    calls = []
    validate = store._validate_manifest
    def counted(*args):
        calls.append(1)
        return validate(*args)
    monkeypatch.setattr(store, '_validate_manifest', counted)
    with store.read_scope(), _matrix_executable_read_scope():
        first = store.require_candidate('run-1', 'c-1')
        first['artifact_refs'].clear()
        assert store.require_candidate('run-1', 'c-1')['artifact_refs']
        assert store.require_candidate('run-1', 'c-2')['candidate_id'] == 'c-2'
        record = store.require_artifact_path('run-1', paths[0]['path'])
        record['content_hash'] = 'corrupt'
        assert store.verify_artifact_path('run-1', paths[0]['path'])['content_hash'] != 'corrupt'
        _, parsed = _verified_matrix_canonical(store, 'run-1', paths[0]['path'])
        assert parsed['backtest_id'] == 'c-1'
        original = paths[0]['path'].read_bytes()
        art_stamp = paths[0]['path'].stat().st_mtime_ns
        paths[0]['path'].write_bytes(b'X' + original[1:])
        os.utime(paths[0]['path'], ns=(art_stamp, art_stamp))
        with pytest.raises(ResultPackageError, match='artifact_hash'):
            _verified_matrix_canonical(store, 'run-1', paths[0]['path'])
        paths[0]['path'].write_bytes(original)
        commit.write_bytes(original_commit.replace(b'committed', b'corrupt!!', 1))
        os.utime(commit, ns=(stamp, stamp))
        with pytest.raises(ResultPackageError):
            store.require_candidate('run-1', 'c-1')
        commit.write_bytes(original_commit)
    assert _read_scope_state.get() is None and _matrix_canonical_scope.get() is None
    paths[0]['path'].write_bytes(b'X' + original[1:])
    os.utime(paths[0]['path'], ns=(art_stamp, art_stamp))
    with store.read_scope(), _matrix_executable_read_scope():
        with pytest.raises(ResultPackageError, match='artifact_hash'):
            _verified_matrix_canonical(store, 'run-1', paths[0]['path'])
    paths[0]['path'].write_bytes(original)
    with pytest.raises(RuntimeError):
        with store.read_scope(), _matrix_executable_read_scope():
            raise RuntimeError('scope error')
    assert _read_scope_state.get() is None and _matrix_canonical_scope.get() is None
    before = len(calls)
    with store.read_scope():
        store.require_candidate('run-1', 'c-1')
    assert len(calls) == before + 1


def test_matrix_executable_scope_rechecks_new_request_and_resets(tmp_path, monkeypatch):
    import os
    from types import SimpleNamespace
    from pathlib import Path
    from app.api import service
    from app.runtime.result_package import ResultPackageError

    image = tmp_path / "engine.exe"
    image.write_bytes(b"abcd")
    proc = SimpleNamespace(pid=42, args=[str(image)], poll=lambda: None)
    calls = []
    original = Path.read_bytes
    def counted(path):
        calls.append(path)
        return original(path)
    monkeypatch.setattr(Path, "read_bytes", counted)
    if os.name != "nt":
        # Non-Windows platforms deliberately re-hash on every call because the OS
        # does not lock the running executable image against replacement.
        with service._matrix_executable_read_scope():
            first = service._matrix_executable_hash(proc, image)
            assert service._matrix_executable_hash(proc, image) == first
            assert len(calls) == 2
        stamp = image.stat().st_mtime_ns
        image.write_bytes(b"wxyz")
        os.utime(image, ns=(stamp, stamp))
        with service._matrix_executable_read_scope():
            assert service._matrix_executable_hash(proc, image) != first
        assert len(calls) == 3
        with pytest.raises(RuntimeError):
            with service._matrix_executable_read_scope():
                raise RuntimeError("reset")
        assert service._matrix_executable_scope.get() is None
        return
    with service._matrix_executable_read_scope():
        first = service._matrix_executable_hash(proc, image)
        assert service._matrix_executable_hash(proc, image) == first
        assert len(calls) == 1
        other = SimpleNamespace(pid=43, args=[str(image)], poll=lambda: None)
        with pytest.raises(ResultPackageError, match="engine_identity_changed"):
            service._matrix_executable_hash(other, image)
    stamp = image.stat().st_mtime_ns
    image.write_bytes(b"wxyz")
    os.utime(image, ns=(stamp, stamp))
    with service._matrix_executable_read_scope():
        assert service._matrix_executable_hash(proc, image) != first
    assert len(calls) == 2
    with pytest.raises(RuntimeError):
        with service._matrix_executable_read_scope():
            raise RuntimeError("reset")
    assert service._matrix_executable_scope.get() is None
    from concurrent.futures import ThreadPoolExecutor
    def one_request():
        with service._matrix_executable_read_scope():
            return service._matrix_executable_hash(proc, image)
    with ThreadPoolExecutor(max_workers=2) as executor:
        digests = list(executor.map(lambda _: one_request(), range(2)))
    assert digests[0] == digests[1] != first
    assert len(calls) == 4


def test_cash_mark_is_strictly_bound_to_actual_request():
    request = "candidate:validation_test_window:2019-07-19:2026-07-31"
    assert CashAnalysisContract._mark_matches_request(request + "::valuation_mark:1:x", request)
    assert not CashAnalysisContract._mark_matches_request("candidate::valuation_mark:1:x", request)
    assert not CashAnalysisContract._mark_matches_request(request + "x::valuation_mark:1:x", request)


@pytest.mark.parametrize("reverse_columns", [False, True])
def test_financial_evidence_binds_fill_and_split_order(tmp_path, reverse_columns):
    import pyarrow as pa
    import pyarrow.parquet as pq
    fill = dict(fill_id='f', event_id='f', instrument='A', order_id='o', event_time_ns='10',
                sequence_decimal='1', side='Buy', price_atoms='10', quantity_atoms='2', fee_atoms='0')
    def row(order, event, kind, payload):
        native = dict(schema='cash_financial_event.v1', scope_key='scope', domain_key='scope:event:'+event,
                      event_id=event, event_kind=kind, fill_id=event if kind == 'fill' else None,
                      instrument='A', effective_time_decimal=str(order*10), sequence_decimal=str(order), **payload)
        return dict(stable_event_id=event, event_order=order, fill_id=native['fill_id'], event_kind=kind,
                    effective_time_decimal=native['effective_time_decimal'], sequence_decimal=str(order), canonical_payload=json.dumps(native))
    rows = [row(1, 'f', 'fill', dict(order_id='o', side='Buy', price_decimal='10', quantity_decimal='2', fee_decimal='0')),
            row(2, 's', 'corporate_action', dict(corporate_action=dict(kind='split', source_action_id='s', source_row_id='raw',
                eligible_quantity_atoms='2', split_numerator=1, split_denominator=2)))]
    path = tmp_path / 'financial.parquet'
    table = pa.Table.from_pylist(rows)
    if reverse_columns:
        table = table.select(list(reversed(table.column_names)))
    pq.write_table(table, path)
    contract = CashAnalysisContract(None)
    splits = contract.financial_evidence(path, [fill])
    assert fill['financial_order'] == 1
    assert splits[0]['financial_order'] == 2
    assert splits[0]['eligible_quantity_atoms'] == '2'
    with pytest.raises(ValueError, match='financial fill'):
        contract.financial_evidence(path, [{**fill, 'quantity_atoms': '3'}])
    with pytest.raises(ValueError, match='financial fill'):
        contract.financial_evidence(path, [])


def test_formal_performance_accepts_larger_saved_report(tmp_path):
    path = tmp_path / "cash_performance.v1.json"
    payload = {"saved": "x" * (512 * 1024)}
    path.write_text(json.dumps(payload), encoding="utf-8")
    contract = CashAnalysisContract(None)
    assert contract.json(path, max_bytes=contract.MAX_INPUT_BYTES) == payload
    with pytest.raises(ValueError, match="metadata budget exceeded"):
        contract.json(path)


def test_formal_performance_limit_is_checked_before_read(tmp_path):
    path = tmp_path / "cash_performance.v1.json"
    contract = CashAnalysisContract(None)
    with patch("app.api.cash_analysis_contract.Path.stat") as stat, patch("app.api.cash_analysis_contract.read_text") as read:
        stat.return_value.st_size = contract.MAX_INPUT_BYTES + 1
        with pytest.raises(ValueError, match="input budget exceeded"):
            contract.json(path, max_bytes=contract.MAX_INPUT_BYTES)
        read.assert_not_called()


def test_summary_cache_parity_and_dependency_invalidation(tmp_path, monkeypatch):
    import hashlib
    from pathlib import Path
    from contextlib import nullcontext
    from types import SimpleNamespace
    from app.api.service import AppAPIService
    from app.runtime.result_package import ResultPackageError
    from runtime_transport import rust_core_bridge as bridge

    run, cid = "run", "candidate"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    canonical = snapshot / "canonical_result_bundle.json"
    canonical.write_text(json.dumps({"artifact_type": "cash_spot_bundle", "validation": {"status": "valid"},
        "candidates": [{"strategy_id": cid, "run_validation": {"result_validation": {"status": "valid"}}}]}))
    artifact = snapshot / "data.json"
    artifact.write_text('{"value":1}')
    commit = tmp_path / "commit.json"
    commit.write_text('{"version":1}')
    for name in ("backtest_result_index.json", "cash_matrix_validation.json"):
        (snapshot / name).write_text('{}')
    exe = tmp_path / "engine.exe"
    exe.write_bytes(b"engine-1")
    expected = {path: "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest() for path in (canonical, artifact)}
    class Package:
        def read_scope(self): return nullcontext()
        def require_candidate(self, *_): return {"candidate_id": cid}
        def commit_path(self, *_): return commit
        def verify_artifact_path(self, _run, path):
            path = Path(path)
            digest = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
            if digest != expected[path]:
                raise ResultPackageError("artifact_hash", str(path))
            return {"content_hash": digest}
        def read_verified_json_bytes(self, run, path):
            record = self.verify_artifact_path(run, path)
            return record, Path(path).read_bytes()
    process = SimpleNamespace(pid=123, args=[str(exe)], poll=lambda: None)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_BIN", exe)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", SimpleNamespace(process=process))
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(result_packages=Package(), resolve_run_paths=lambda _: {"snapshot_dir": snapshot})
    service._canonical_backtest_id = lambda _run, candidate: candidate
    service._cash_ledger_projection = lambda *_: {"candidate": {"backtest_id": cid}, "validation": {"status": "valid"}}
    service._cash_verified_performance_link = lambda *_: ({}, {"available": True, "native_result_hash": "native", "request_hash": "request", "source_bundle_id": "bundle", "source_content_hash": "source"})
    report = {"schema_version": "cash_trade_report.v1", "available": False, "reason": "no_trade",
              "statistics": {"completed_count": 0}, "percentage_analysis": {"available": False, "reason": "no_completed_cycles"}}
    full = {"schema_version": "cash_analysis.v1", "run_id": run, "candidate_id": cid,
            "native_result_hash": "native", "request_hash": "request", "source_bundle_id": "bundle", "source_content_hash": "source",
            "equity": {"schema_version": "cash_equity_report.v1", "available": True, "reason": None},
            "trade": report, "source_hashes": {"equity": [], "trade": [expected[artifact]]},
            "artifact_source_refs": {"equity": [], "trade": ["data.json"]}}
    calls = []
    monkeypatch.setattr(CashAnalysisContract, "load", lambda *_: (calls.append(1) or full))
    first = service.cash_analysis(run, cid, view="summary")
    assert first == CashAnalysisContract.summary(full)
    first["trade"]["reason"] = "polluted"
    assert service.cash_analysis(run, cid, view="summary")["trade"]["reason"] == "no_trade"
    assert len(calls) == 1
    artifact.write_text('{"value":2}')
    with pytest.raises(ResultPackageError, match="artifact_hash"):
        service.cash_analysis(run, cid, view="summary")
    artifact.write_text('{"value":1}')
    commit.write_text('{"version":2}')
    service.cash_analysis(run, cid, view="summary")
    exe.write_bytes(b"engine-2")
    service.cash_analysis(run, cid, view="summary")
    assert len(calls) == 3
    assert service.cash_analysis(run, cid) is full
    commit.write_text('{"version":3}')
    full["equity"] = {"schema_version": "cash_equity_report.v1", "available": False, "reason": "missing"}
    before = len(calls)
    assert service.cash_analysis(run, cid, view="summary")["equity"]["reason"] == "missing"
    assert service.cash_analysis(run, cid, view="summary")["trade"]["reason"] == "no_trade"
    assert len(calls) == before + 2  # unavailable equity is not cached
    with pytest.raises(ValueError, match="view must"):
        service.cash_analysis(run, cid, view="invalid")

    # Trade-only cache never supplies or consumes a full-equity report.
    import copy
    full["equity"] = {"schema_version": "cash_equity_report.v1", "available": True, "reason": None}
    full["trade"]["available"] = True
    modes = []
    def load_mode(_self, _run, _candidate, *, trade_only=False):
        modes.append(trade_only)
        result = copy.deepcopy(full)
        if trade_only:
            result["equity"] = {"schema_version": "cash_equity_report.v1", "available": False, "reason": "trade_only_view"}
        return result
    monkeypatch.setattr(CashAnalysisContract, "load", load_mode)
    commit.write_text('{"version":4}')
    assert service._cash_analysis_summary(run, cid, trade_only=True)["equity"]["reason"] == "trade_only_view"
    assert service._cash_analysis_summary(run, cid, trade_only=True)["equity"]["reason"] == "trade_only_view"
    assert service.cash_analysis(run, cid, view="summary")["equity"]["available"] is True
    assert modes == [True, False]
    artifact.write_text('{"value":2}')
    with pytest.raises(ResultPackageError, match="artifact_hash"):
        service._cash_analysis_summary(run, cid, trade_only=True)
