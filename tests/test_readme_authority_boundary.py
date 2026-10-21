from pathlib import Path


REPO_ROOT = Path(__file__).parents[1]


def test_readme_preserves_standalone_pm_and_scopes_parent_authority() -> None:
    readme = (REPO_ROOT / "README.md").read_text(encoding="utf-8")

    assert "lo2cin4bt/agents/lo2cin4bt_PM.agent.md" in readme
    assert "獨立下載或 clone" in readme
    assert "managed workspace" in readme
    assert "上層 instructions" in readme
    assert "由上層決定 runtime agent" in readme
    assert "C:\\Users\\" not in readme
