import hashlib
import json
import sys
from types import SimpleNamespace
from pathlib import Path

import pytest

from scripts import strategy_config as cli
from tests.support.weight_baseline_fixtures import load_weight_config


def test_save_uses_checked_bytes_and_keeps_previous_content(tmp_path, monkeypatch):
    runs = tmp_path / "repo" / "workspace" / "runs"
    runs.mkdir(parents=True)
    target = runs / "strategy.json"
    target.write_bytes(b"old")
    monkeypatch.setattr(cli, "RUNS", runs.resolve())
    checked = []

    def prepare(path, *, content, new_account_only=False):
        assert new_account_only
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
    path = Path(__file__).resolve().parents[1] / "backtester/contracts/strategy/examples" / "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    prepared, _ = prepare_strategy_run(str(path), content=path.read_bytes())
    loaded = ConfigLoader().load_config(str(path))
    assert prepared.engine_request == loaded.engine_request


def test_editor_api_rechecks_content_and_rejects_stale_save(tmp_path, monkeypatch):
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
    def prepare(_path, *, content, new_account_only=False):
        assert new_account_only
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


_PUBLIC_CONFIGS = {
    "cash": "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",
    "margin": "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
    "perpetual": "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json",
}


def _editor_account_config(account_kind):
    examples = cli.REPO / "backtester" / "contracts" / "strategy" / "examples"
    return (examples / _PUBLIC_CONFIGS[account_kind]).read_bytes()


def _legacy_account_config():
    draft = load_weight_config("qqq_sma_cross")
    draft.setdefault("simulation", {}).setdefault("account", {})["balance_mode"] = "normalized_equity"
    return json.dumps(draft).encode("utf-8")


@pytest.fixture(params=["cli", "api"])
def account_editor(request, tmp_path, monkeypatch):
    from fastapi.testclient import TestClient

    from app.api import create_app
    from app.api.service import AppAPIService

    company = tmp_path / "company"
    repo = company / "repo"
    runs = repo / "workspace" / "runs"
    runs.mkdir(parents=True)
    (company / ".trash").mkdir()
    (company / ".agent").mkdir()
    (company / ".agent" / "AGENT.md").write_text("test", encoding="utf-8")
    monkeypatch.setattr(cli, "RUNS", runs)
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: {"status": "not_started"})

    def save(target, draft, expected_hash=None):
        if request.param == "api":
            with TestClient(create_app(repo)) as client:
                proposal = {
                    "config_path": str(target),
                    "content": draft.decode("utf-8"),
                    "expected_current_sha256": expected_hash,
                }
                if not target.exists():
                    preflight = client.post("/api/app/run-center/strategy-config/preflight", json=proposal)
                    assert preflight.status_code == 400
                    assert "normalized_equity_new_run_retired" in preflight.json()["detail"]
                response = client.post("/api/app/run-center/strategy-config/save", json=proposal)
                if response.status_code == 400:
                    raise ValueError(response.json()["detail"])
                assert response.status_code == 200
                return
        draft_path = tmp_path / "draft.json"
        draft_path.write_bytes(draft)
        monkeypatch.setattr(sys, "argv", ["strategy_config", "save", str(target), "--draft", str(draft_path)])
        cli.main()

    return runs / "strategy.json", save


@pytest.mark.parametrize("original", ["cash", "margin", "perpetual", "unrecognized", "new"])
def test_c2_editor_save_refuses_retired_account(account_editor, original, record_property):
    target, save = account_editor
    content = None
    if original in _PUBLIC_CONFIGS:
        content = _editor_account_config(original)
    elif original == "unrecognized":
        content = b'{"simulation": {"account": {"balance_mode": "normalized_equity"}}}'
    if content is not None:
        target.write_bytes(content)
    original_hash = hashlib.sha256(content).hexdigest() if content is not None else None
    # API only saves previously opened files. Its missing-file token fails the
    # existing optimistic check; CLI exercises the real new-file write path.
    expected_error = (
        r"normalized_equity_new_run_retired|CONFIG changed since it was opened"
        if content is None else "normalized_equity_new_run_retired"
    )
    with pytest.raises(ValueError, match=expected_error) as error:
        save(target, _legacy_account_config(), original_hash or "0" * 64)
    remaining = target.read_bytes() if target.exists() else None
    remaining_hash = hashlib.sha256(remaining).hexdigest() if remaining is not None else None
    record_property("sha256_before", original_hash or "absent")
    record_property("sha256_after", remaining_hash or "absent")
    record_property("rejection", str(error.value))
    assert remaining == content
    assert remaining_hash == original_hash
    assert list(target.parent.iterdir()) == ([target] if content is not None else [])


@pytest.mark.parametrize("account_kind", ["cash", "perpetual"])
def test_c2_editor_save_accepts_real_account_edit(account_editor, account_kind, record_property):
    target, save = account_editor
    old_content = _editor_account_config(account_kind)
    target.write_bytes(old_content)
    draft = json.loads(old_content)
    draft["simulation"]["account"]["starting_balance"] += 1
    new_content = json.dumps(draft).encode("utf-8")
    old_hash = hashlib.sha256(old_content).hexdigest()
    save(target, new_content, old_hash)
    saved_hash = hashlib.sha256(target.read_bytes()).hexdigest()
    record_property("sha256_before", old_hash)
    record_property("sha256_after", saved_hash)
    assert target.read_bytes() == new_content
    assert saved_hash != old_hash
    backups = list(target.parent.glob("*.backup"))
    assert len(backups) == 1
    assert backups[0].read_bytes() == old_content


def test_c2_editor_check_reads_explicit_historical_account(tmp_path):
    target = tmp_path / "historical.json"
    content = _legacy_account_config()
    target.write_bytes(content)
    checked = cli.check_content(target, content)
    assert checked["status"] == "static_preflight_passed_data_pending"
    assert target.read_bytes() == content
