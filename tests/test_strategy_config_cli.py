from types import SimpleNamespace
from pathlib import Path

import pytest

from scripts import strategy_config as cli


def test_save_uses_checked_bytes_and_keeps_previous_content(tmp_path, monkeypatch):
    runs = tmp_path / "repo" / "workspace" / "runs"
    runs.mkdir(parents=True)
    target = runs / "strategy.json"
    target.write_bytes(b"old")
    monkeypatch.setattr(cli, "RUNS", runs.resolve())
    checked = []

    def prepare(path, *, content):
        checked.append((path, content))
        if content == b"bad":
            raise ValueError("invalid")
        return SimpleNamespace(engine_request={"request_hash":"request", "workflow":{"workflow_id":"single_backtest"}}), object()

    monkeypatch.setattr(cli, "prepare_strategy_run", prepare)
    with pytest.raises(ValueError, match="invalid"):
        cli.save_content(target, b"bad")
    assert target.read_bytes() == b"old"
    result = cli.save_content(target, b"new")
    assert checked[-1] == (str(target), b"new")
    assert target.read_bytes() == b"new"
    assert Path(result["backup_path"]).parent == runs
    assert Path(result["backup_path"]).read_bytes() == b"old"
    standalone = cli.save_content(target, b"third")
    assert Path(standalone["backup_path"]).parent == runs
    assert Path(standalone["backup_path"]).read_bytes() == b"new"
    def fail_install(source, destination):
        if str(source).endswith(".pending"):
            raise OSError("simulated install failure")
        raise AssertionError("unexpected os.replace call")
    with monkeypatch.context() as scoped:
        scoped.setattr(cli.os, "replace", fail_install)
        with pytest.raises(OSError, match="simulated"):
            cli.save_content(target, b"fourth")
    assert target.read_bytes() == b"third"
    assert list(runs.glob("*.pending")) == []


def test_content_preflight_matches_formal_loader_for_existing_config():
    from autorunner.ConfigLoader_autorunner import ConfigLoader
    from autorunner.StrategyPreparation_autorunner import prepare_strategy_run
    path = cli.RUNS / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    prepared, _ = prepare_strategy_run(str(path), content=path.read_bytes())
    loaded = ConfigLoader().load_config(str(path))
    assert prepared.engine_request == loaded.engine_request


def test_editor_api_rechecks_content_and_rejects_stale_save(tmp_path, monkeypatch):
    import hashlib
    from fastapi.testclient import TestClient
    from app.api import create_app
    from app.api.service import AppAPIService
    company = tmp_path / "company"
    repo = company / "repo"
    runs = repo / "workspace" / "runs"
    runs.mkdir(parents=True)
    (company / ".trash").mkdir()
    (company / ".agent").mkdir()
    (company / ".agent" / "AGENT.md").write_text("test", encoding="utf8")
    path = runs / "strategy.json"
    path.write_text('{"old":true}', encoding="utf8")
    def prepare(_path, *, content):
        if content == b"bad":
            raise ValueError("invalid")
        return SimpleNamespace(engine_request={"request_hash":"request", "workflow":{"workflow_id":"single_backtest"}}), object()
    monkeypatch.setattr(cli, "prepare_strategy_run", prepare)
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: {"status":"not_started"})
    client = TestClient(create_app(repo))
    opened = client.get("/api/app/run-center/strategy-config", params={"config_path":str(path)}).json()
    proposal = {"config_path":str(path),"content":'{"new":true}',"expected_current_sha256":opened["content_sha256"]}
    assert client.post("/api/app/run-center/strategy-config/preflight", json=proposal).status_code == 200
    path.write_text('{"changed":true}', encoding="utf8")
    assert client.post("/api/app/run-center/strategy-config/save", json=proposal).status_code == 400
    assert path.read_text(encoding="utf8") == '{"changed":true}'
    proposal["expected_current_sha256"] = hashlib.sha256(path.read_bytes()).hexdigest()
    saved = client.post("/api/app/run-center/strategy-config/save", json=proposal)
    assert saved.status_code == 200
    assert path.read_text(encoding="utf8") == proposal["content"]
    assert Path(saved.json()["backup_path"]).read_text(encoding="utf8") == '{"changed":true}'
    assert client.get("/api/app/run-center/strategy-config", params={"config_path":str(tmp_path / 'outside.json')}).status_code == 400
