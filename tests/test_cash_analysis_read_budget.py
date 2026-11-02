import json
from unittest.mock import patch

import pytest

from app.api.cash_analysis_contract import CashAnalysisContract


def test_financial_evidence_binds_fill_and_split_order(tmp_path):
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
    pq.write_table(pa.Table.from_pylist(rows), path)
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
            if digest != expected[path]: raise ResultPackageError("artifact_hash", str(path))
            return {"content_hash": digest}
    process = SimpleNamespace(pid=123, poll=lambda: None)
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
