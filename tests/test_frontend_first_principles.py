from pathlib import Path
import hashlib
import json
import logging

from fastapi.testclient import TestClient
import pytest

from app.api.app import create_app
from app.runtime import run_orchestration
from app.runtime.builtin_configs import builtin_configs
from app.runtime.runtime import AppRuntimeService
from backtester.InitialHoldBenchmark_backtester import MissingBenchmarkExecutionSource, resolve_source
from dataloader import binance_contract_spec, market_data_bundle
from runtime_transport.engine_service_client import EngineServiceError
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader

REPO = Path(__file__).resolve().parents[1]


def test_builtin_catalog_and_scheduler_share_authority_over_workspace_duplicates(tmp_path):
    app = create_app(tmp_path, product_root=REPO)
    service = app.state.app_service
    example = next(iter(builtin_configs(REPO, "autorunner").values()))
    (tmp_path / "workspace" / "runs" / example.name).write_text("not the authoritative file", encoding="utf8")
    client = TestClient(app)
    catalog = client.get("/api/app/run-center/configs").json()
    for module in ("autorunner", "wfa"):
        root = builtin_configs(REPO, module)
        rows = [item for item in catalog[module] if item["catalog_kind"] == "builtin"]
        assert len(rows) == 11
        for item in rows:
            path = root[Path(item["value"]).name]
            assert Path(item["value"]) == path
            assert service.scheduler._resolve_job_config("mixed", str(path)) == (module, path)
            if module == "wfa":
                reference = json.loads(path.read_text(encoding="utf-8-sig"))["strategy_run_path"]
                expected = REPO / reference
                if Path(reference).parts[:2] == ("workspace", "runs"):
                    expected = builtin_configs(REPO, "autorunner")[Path(reference).name]
                assert ConfigLoader._resolve_wfa_strategy_run_path(reference, str(path)) == expected
    assert [row["value"] for row in catalog["autorunner"] if Path(row["value"]).name == example.name] == [str(example)]
    read = client.get("/api/app/run-center/strategy-config", params={"config_path": str(example)})
    assert read.json()["content"].encode() == example.read_bytes()
    assert read.json()["content_sha256"] == hashlib.sha256(example.read_bytes()).hexdigest()
    save = client.post("/api/app/run-center/strategy-config/save", json={
        "config_path": str(example), "content": "{}", "expected_current_sha256": read.json()["content_sha256"],
    })
    assert save.status_code == 400


def test_wfa_snapshot_reads_authority_without_workspace_copy(tmp_path):
    service = AppRuntimeService(tmp_path, product_root=REPO)
    for wrapper in builtin_configs(REPO, "wfa").values():
        loaded = ConfigLoader(repo_root=tmp_path).load_required(str(wrapper))
        run_id = wrapper.stem
        service._write_run_snapshot(
            run_id, module="validation_workflow", config_data=loaded, execution_plan_path=None,
        )
        folder = service.registry.resolve_run_paths(run_id)["snapshot_dir"]
        assert (folder / "strategy_run.json").is_file()
        assert (folder / "execution_plan.json").is_file()
        service._verify_wfa_snapshot(run_id, loaded)


@pytest.mark.parametrize("module", ["autorunner", "wfa"])
def test_unhandled_loader_failure_closes_both_run_records(tmp_path, monkeypatch, caplog, module):
    service = AppRuntimeService(tmp_path, product_root=REPO)
    config = next(iter(builtin_configs(REPO, module).values()))

    def broken(*args):
        raise RuntimeError("injected loader exception")

    class Loader:
        load_config = broken

    if module == "autorunner":
        monkeypatch.setattr(run_orchestration, "_autorunner_config_validator_cls", lambda: object)
        monkeypatch.setattr(run_orchestration, "validate_strategy_run_file", lambda *a, **kw: [])
        monkeypatch.setattr(run_orchestration, "_autorunner_config_loader_cls", lambda: Loader)
    else:
        monkeypatch.setattr(service, "_wfa_dependencies", broken)
    run = getattr(service, f"run_{module}_config")(str(config), lambda *args: None)
    assert run["status"] == "failed"
    for row in (service.registry.load_registry_entry(run["run_id"]), service.registry.load_stage_status(run["run_id"])):
        assert row["status"] == "failed"
        assert row["failure"] == run["failure"]
        assert row["failure"]["message"] == "injected loader exception"
    assert any(record.exc_info and "Unhandled workflow error" in record.message for record in caplog.records)


@pytest.mark.parametrize("module", ["autorunner", "wfa"])
def test_malformed_metadata_closes_the_registered_run(tmp_path, module):
    service = AppRuntimeService(tmp_path, product_root=REPO)
    config = tmp_path / "malformed.json"
    config.write_text("{", encoding="utf8")
    run = getattr(service, f"run_{module}_config")(str(config), lambda *args: None)
    assert run["status"] == "failed"
    assert run["failure"]["error_code"] == "config_validation_failure"
    assert service.registry.load_registry_entry(run["run_id"])["failure"] == run["failure"]
    assert service.registry.load_stage_status(run["run_id"])["failure"] == run["failure"]


def test_exception_after_intermediate_partial_state_is_terminal_failure(tmp_path, monkeypatch):
    service = AppRuntimeService(tmp_path, product_root=REPO)
    example = next(iter(builtin_configs(REPO, "autorunner").values()))

    def broken(run_id, run_paths, config_file, continued, stage_status, payload, emit):
        payload["status"] = "partial"
        service.registry.write_registry_entry(payload)
        raise RuntimeError("unexpected failure after a partial stage")

    monkeypatch.setattr(service, "_execute_registered_autorunner", broken)
    run = service.run_autorunner_config(str(example), lambda *args: None)
    assert run["status"] == "failed"
    assert service.registry.load_registry_entry(run["run_id"])["completed_at"]
    assert service.registry.load_stage_status(run["run_id"])["status"] == "failed"


def test_loader_compilation_error_retains_original_cause(tmp_path, monkeypatch, caplog):
    from autorunner.ConfigLoader_autorunner import ConfigLoader

    service = AppRuntimeService(tmp_path, product_root=REPO)
    config = next(iter(builtin_configs(REPO, "autorunner").values()))

    def broken(*args):
        raise ValueError("engine request rejected by the injected compiler")

    monkeypatch.setattr(run_orchestration, "_autorunner_config_validator_cls", lambda: object)
    monkeypatch.setattr(run_orchestration, "validate_strategy_run_file", lambda *a, **kw: [])
    monkeypatch.setattr(ConfigLoader, "_runtime_shell_from_strategy_run", broken)
    run = service.run_autorunner_config(str(config), lambda *args: None)
    assert run["status"] == "failed"
    assert "engine request rejected by the injected compiler" in run["failure"]["message"]
    assert any(
        record.exc_info and isinstance(record.exc_info[1].__cause__, ValueError)
        for record in caplog.records
    )


def test_restart_only_closes_prior_app_session(tmp_path):
    service = AppRuntimeService(tmp_path, app_server_session_id="old")
    entries = [
        ("old-app", "app_server", "old"), ("active-app", "app_server", "new"),
        ("direct", "direct_runtime", "old"), ("completed", "app_server", "old"),
    ]
    for run_id, owner, session in entries:
        payload = service._base_registry(run_id=run_id, module="autorunner", entrypoint="app-run-center", status="running")
        payload.update(owner_type=owner, server_session_id=session)
        if run_id == "old-app":
            from app.runtime.process_owner import current_owner
            payload.update(current_owner())
            payload["owner_process_started_at"] -= 1
        if run_id == "completed":
            payload["status"] = "completed"
        service.registry.write_registry_entry(payload)
        service.registry.write_stage_status(run_id, service._new_stage_status(run_id, "autorunner"))
    new = AppRuntimeService(tmp_path, close_interrupted_runs=True, app_server_session_id="new")
    assert new.registry.load_stage_status("old-app")["failure"]["error_code"] == "interrupted_orphan_session"
    expected = {"old-app": "failed", "active-app": "running", "direct": "running", "completed": "completed"}
    assert {key: new.registry.load_registry_entry(key)["status"] for key in expected} == expected


def test_binance_builtin_digest_and_override_fail_closed(tmp_path, monkeypatch):
    candidates = ("LO2CIN4BT_BINANCE_CONTRACT_SPEC_PATH", "LO2CIN4BT_BINANCE_CONTRACT_SPEC_SHA256")
    for key in candidates:
        monkeypatch.delenv(key, raising=False)
    pin = binance_contract_spec.verified_contract_spec_pin()
    assert pin == hashlib.sha256(binance_contract_spec.BUILTIN_SPEC_PATH.read_bytes()).hexdigest()
    rejected = tmp_path / "bad.json"
    rejected.write_bytes(b"altered")
    monkeypatch.setenv(candidates[0], str(rejected))
    with pytest.raises(ValueError):
        binance_contract_spec.verified_contract_spec_pin()
    monkeypatch.setenv(candidates[1], pin)
    with pytest.raises(ValueError, match="SHA-256"):
        binance_contract_spec.verified_contract_spec_pin()


def test_old_spy_seal_is_a_cache_miss_but_explicit_source_is_rejected(tmp_path, monkeypatch, caplog):
    historical = "old-spy"
    primary = "strategy"
    def write(path, value):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value), encoding="utf8")

    for run, symbols in ((historical, ["SPY"]), (primary, ["XLB"])):
        write(tmp_path / run / "run_config.json", {"data": {"provider": "yfinance"}, "universe": {"symbols": symbols}})
    write(tmp_path / "native.json", {"source_bundle_id": "old", "source_content_hash": "legacy"})
    write(tmp_path / historical / "bound_engine_request.json", {})

    class Registry:
        app_paths = {"root": tmp_path}

        @property
        def result_packages(self):
            return self

        def list_benchmark_source_runs(self, **kwargs):
            return [{"run_id": historical}]

        def resolve_run_paths(self, candidate):
            return {"snapshot_dir": tmp_path / candidate}

        def load_committed(self, candidate):
            assert candidate == historical
            return {"artifacts": [{"artifact_type": "cash_valuation_result.v1", "relative_path": "native.json"}]}

        def verify_artifact_path(self, candidate, path):
            assert candidate == historical and path.is_file()

    class OldBundle:
        @staticmethod
        def read_manifest():
            return {"bundle_id": "old", "seal": {"content_hash": "legacy"}}

    def reject(manifest, root):
        assert manifest["bundle_id"] == "old"
        raise EngineServiceError("operation_failed", "canonical seal mismatch")

    monkeypatch.setattr(market_data_bundle.MarketDataBundleV3, "open", lambda path: OldBundle())
    monkeypatch.setattr(market_data_bundle, "validate_market_data_bundle_v3_replay", reject)
    args = (Registry(), primary, {"data_requirements": {"provider_config": {"provider": "yfinance"}}},
            {"weights": {"SPY": 1}}, tmp_path / "unused")
    with caplog.at_level(logging.INFO), pytest.raises(MissingBenchmarkExecutionSource, match="canonical seal mismatch"):
        resolve_source(*args)
    assert "Ignoring incompatible benchmark cache candidate old-spy" in caplog.text
    with pytest.raises(ValueError, match="explicit source invalid: .*canonical seal mismatch") as error:
        resolve_source(*args, source_run_id=historical)
    assert not isinstance(error.value, MissingBenchmarkExecutionSource)
