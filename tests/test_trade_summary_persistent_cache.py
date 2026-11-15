import hashlib
import json
from types import SimpleNamespace

import pytest

from app.api import service as service_mod
from app.api import trade_summary_cache as cache
from app.api.cash_analysis_contract import CashAnalysisContract
from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.service import AppAPIService
from runtime_transport import rust_core_bridge as bridge


def test_persistent_cache_fresh_service_and_invalidation(tmp_path, monkeypatch):
    run, candidate = "run", "candidate"
    snapshot = tmp_path / "snapshot"
    snapshot.mkdir()
    commit = tmp_path / "commit.json"
    commit.write_text("commit")
    engine = tmp_path / "engine.exe"
    engine.write_bytes(b"engine")
    for name in ("backtest_result_index.json", "cash_matrix_validation.json"):
        (snapshot / name).write_text("{}")
    canonical_path = snapshot / "canonical_result_bundle.json"
    canonical_path.write_text("canonical")
    kinds = ("cash_execution_projection.v1", "cash_execution_projection_manifest.v1", "cash_financial_events.v1")
    paths = {kind: snapshot / (kind + ".json") for kind in kinds}
    for path in paths.values():
        path.write_text(path.name)
    def digest(path):
        return "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    class Package:
        app_root = tmp_path
        def require_candidate(self, *_): return {}
        def commit_path(self, *_): return commit
        def require_candidate_artifact(self, _run, _candidate, kinds):
            path = paths[kinds[0]]
            return {"content_hash": digest(path)}, path
        def verify_artifact_path(self, _run, path): return {"content_hash": digest(path), "candidate_id": candidate}
    package = Package()
    process = SimpleNamespace(pid=123, poll=lambda: None)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_BIN", engine)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", SimpleNamespace(process=process))
    monkeypatch.setattr(service_mod, "_matrix_executable_hash", lambda *_: hashlib.sha256(engine.read_bytes()).hexdigest())
    native = {"request_hash": "a" * 64, "source_content_hash": "b" * 64, "source_bundle_id": "mdbv3-sha256-" + "b" * 64}
    report = {"result_hash": "c" * 64}
    canonical = {"artifact_type": "cash_spot_bundle", "validation": {"status": "valid"}, "candidates": [{"strategy_id": candidate, "run_validation": {"result_validation": {"status": "valid"}}}]}
    monkeypatch.setattr(service_mod, "_verified_matrix_canonical", lambda *_: ({"content_hash": digest(canonical_path)}, canonical))
    identity_failure = []
    def validated_native(*_):
        if identity_failure:
            raise ValueError("invalid native identity")
        return native, report
    monkeypatch.setattr(CashAnalysisContract, "validated_native", staticmethod(validated_native))
    expected_paths = [canonical_path, *paths.values()]
    refs = [p.relative_to(snapshot).as_posix() for p in expected_paths]
    hashes = [digest(p) for p in expected_paths]
    full = {"schema_version": "cash_analysis.v1", "run_id": run, "candidate_id": candidate,
            **native, "native_result_hash": report["result_hash"], "result_type": "cash_ledger_only", "performance_claims": False,
            "equity": {"schema_version": "cash_equity_report.v1", "available": False, "reason": "trade_only_view"},
            "trade": {"schema_version": "cash_trade_report.v1", "available": True, "statistics": {}},
            "artifact_source_refs": {"equity": refs[:1], "trade": refs}, "source_hashes": {"equity": hashes[:1], "trade": hashes}}
    calls = []
    def load(*_args, **_kwargs):
        calls.append(1)
        return full
    monkeypatch.setattr(CashAnalysisContract, "load", load)
    def make_service():
        obj = AppAPIService.__new__(AppAPIService)
        obj.registry = SimpleNamespace(result_packages=package, resolve_run_paths=lambda _: {"snapshot_dir": snapshot})
        obj._cash_ledger_projection = lambda *_: {"candidate": {}, "validation": {}}
        return obj
    first = make_service()._cash_analysis_summary(run, candidate, trade_only=True)
    fresh = make_service()
    assert fresh._cash_analysis_summary(run, candidate, trade_only=True) == first
    assert len(calls) == 1
    identity_failure.append(True)
    with pytest.raises(CashFinancialDetailError, match="cash_analysis_invalid.*invalid native identity"):
        make_service()._cash_analysis_summary(run, candidate, trade_only=True)
    identity_failure.clear()
    commit.write_text("commit-2")
    make_service()._cash_analysis_summary(run, candidate, trade_only=True)
    assert len(calls) == 2
    engine.write_bytes(b"engine-2")
    make_service()._cash_analysis_summary(run, candidate, trade_only=True)
    assert len(calls) == 3
    original_digest = cache.implementation_digest
    monkeypatch.setattr(cache, "implementation_digest", lambda *args: original_digest(*args) + "changed")
    make_service()._cash_analysis_summary(run, candidate, trade_only=True)
    assert len(calls) == 4
    monkeypatch.setattr(cache, "implementation_digest", original_digest)
    # A valid checksum cannot make a shortened source list acceptable.
    for path in (tmp_path / "trade_summary_cache" / run).glob("*.json"):
        envelope = json.loads(path.read_bytes())
        summary = envelope["summary"]
        summary["artifact_source_refs"]["trade"].pop()
        summary["source_hashes"]["trade"].pop()
        raw = json.dumps(summary, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        envelope["sha256"] = hashlib.sha256(raw).hexdigest()
        path.write_text(json.dumps(envelope))
    make_service()._cash_analysis_summary(run, candidate, trade_only=True)
    assert len(calls) == 5
    # Changed source must be rejected by the existing dependency verification.
    paths[kinds[-1]].write_text("changed")
    with pytest.raises(CashFinancialDetailError, match="cash_analysis_invalid"):
        make_service()._cash_analysis_summary(run, candidate, trade_only=True)


def test_cache_bounded_corruption_and_loaded_code_fingerprint(tmp_path):
    package = SimpleNamespace(app_root=tmp_path)
    key = "a" * 64
    cache.write(package, "run", key, {"value": 1})
    path = cache.cache_path(package, "run", key)
    assert cache.read(package, "run", key) == {"value": 1}
    cache.write(package, "run", key, {"value": 2})
    assert cache.read(package, "run", key) == {"value": 1}
    path.write_text('{"bad":')
    assert cache.read(package, "run", key) is None
    class First:
        MAX_BYTES = 1
        MAX_INPUT_BYTES = 2
        def method(self): return 1
    class Second:
        MAX_BYTES = 1
        MAX_INPUT_BYTES = 2
        def method(self): return 2
    assert cache.implementation_digest(First, AppAPIService) != cache.implementation_digest(Second, AppAPIService)
