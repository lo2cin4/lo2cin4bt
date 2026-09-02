from __future__ import annotations

import sys
from pathlib import Path

import pytest


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_wrong_python_environment_is_rejected() -> None:
    from app.runtime_environment import (
        RuntimeEnvironmentError,
        assert_runtime_environment,
    )

    with pytest.raises(RuntimeEnvironmentError, match="runtime_environment_invalid"):
        assert_runtime_environment(
            PROJECT_ROOT,
            prefix=PROJECT_ROOT / "not-the-project-environment",
        )


def test_missing_exchange_calendars_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    from app import runtime_environment

    real_find_spec = runtime_environment.importlib.util.find_spec

    def find_spec(module_name: str):
        if module_name == "exchange_calendars":
            return None
        return real_find_spec(module_name)

    monkeypatch.setattr(runtime_environment.importlib.util, "find_spec", find_spec)

    with pytest.raises(
        runtime_environment.RuntimeEnvironmentError,
        match="exchange-calendars",
    ):
        runtime_environment.assert_runtime_environment(
            PROJECT_ROOT,
            prefix=Path(sys.prefix),
        )


def test_locked_project_environment_is_accepted() -> None:
    from app.runtime_environment import assert_runtime_environment

    assert_runtime_environment(PROJECT_ROOT)


def test_server_checks_environment_before_loading_the_application(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app import server
    from app.runtime_environment import RuntimeEnvironmentError

    events: list[str] = []

    def reject_environment(_root: Path) -> None:
        events.append("environment_gate")
        raise RuntimeEnvironmentError("runtime_environment_invalid: test rejection")

    def unexpected_import(_module_name: str):
        events.append("application_import")
        raise AssertionError("application loaded before runtime environment validation")

    monkeypatch.setattr(server, "assert_runtime_environment", reject_environment)
    monkeypatch.setattr(server.importlib, "import_module", unexpected_import)

    with pytest.raises(RuntimeEnvironmentError, match="runtime_environment_invalid"):
        server.run_server(
            PROJECT_ROOT,
            host="127.0.0.1",
            port=2424,
            no_browser=True,
        )

    assert events == ["environment_gate"]


def test_main_returns_nonzero_for_a_rejected_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app import server
    from app.runtime_environment import RuntimeEnvironmentError

    class TestLogger:
        def info(self, *_args, **_kwargs) -> None:
            return None

        def error(self, *_args, **_kwargs) -> None:
            return None

    def reject_server_start(*_args, **_kwargs) -> None:
        raise RuntimeEnvironmentError("runtime_environment_invalid: test rejection")

    monkeypatch.setattr(server, "setup_logging", lambda _root: TestLogger())
    monkeypatch.setattr(
        server,
        "parse_args",
        lambda _argv: ("127.0.0.1", 2424, True),
    )
    monkeypatch.setattr(server, "run_server", reject_server_start)

    with pytest.raises(SystemExit) as exc_info:
        server.main([])

    assert exc_info.value.code == 2


def test_retired_background_launcher_is_not_a_public_entrypoint() -> None:
    assert not (PROJECT_ROOT / "scripts" / "start_app_background.py").exists()
    assert "start_app_background.py" not in (
        PROJECT_ROOT / "scripts" / "README.md"
    ).read_text(encoding="utf-8")
    assert "start_app_background.py" not in (
        PROJECT_ROOT / "docs" / "REPOSITORY_STRUCTURE.md"
    ).read_text(encoding="utf-8")
