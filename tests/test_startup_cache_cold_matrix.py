from pathlib import Path
from types import SimpleNamespace

def test_app_cargo_target_default_and_explicit_override(monkeypatch, tmp_path):
    from app.runtime_environment import configure_app_cargo_target

    root = tmp_path / "project" / "Repo"
    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    configure_app_cargo_target(root)
    assert Path(__import__("os").environ["CARGO_TARGET_DIR"]) == root.parent / ".cache" / "rust-target"
    monkeypatch.setenv("CARGO_TARGET_DIR", "custom-target")
    configure_app_cargo_target(root)
    assert __import__("os").environ["CARGO_TARGET_DIR"] == "custom-target"
    monkeypatch.setenv("CARGO_TARGET_DIR", "  ")
    configure_app_cargo_target(root)
    assert Path(__import__("os").environ["CARGO_TARGET_DIR"]) == root.parent / ".cache" / "rust-target"


def test_server_sets_cargo_target_before_app_import(monkeypatch, tmp_path):
    from app import server
    import os

    monkeypatch.delenv("CARGO_TARGET_DIR", raising=False)
    monkeypatch.setattr(server, "assert_runtime_environment", lambda root: None)
    def import_module(name):
        assert Path(os.environ["CARGO_TARGET_DIR"]) == tmp_path.parent / ".cache" / "rust-target"
        if name == "uvicorn":
            return SimpleNamespace(run=lambda *args, **kwargs: None)
        assert name == "app.api"
        return SimpleNamespace(create_app=lambda root: SimpleNamespace(state=SimpleNamespace()))
    monkeypatch.setattr(server.importlib, "import_module", import_module)
    server.run_server(tmp_path, host="127.0.0.1", port=2424, no_browser=True)


def test_service_initializes_research_builder_before_ready(monkeypatch, tmp_path):
    from app.api.payloads import AppPayloadService
    from app.api.service import AppAPIService

    events = []
    monkeypatch.setattr(AppPayloadService, "heatmap_builder", property(lambda self: events.append("builder") or object()))
    monkeypatch.setattr(AppAPIService, "_prewarm_rust_batch_services", lambda self: events.append("rust") or {})
    AppAPIService(tmp_path)
    assert events.count("builder") == 1
