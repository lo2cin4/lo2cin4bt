from __future__ import annotations

import importlib.util
import os
from pathlib import Path
import subprocess

import pytest

from app.runtime.registry import AppRegistry


REPO_ROOT = Path(__file__).parents[1]
SCRIPT = REPO_ROOT / "scripts" / "cleanup_app_run.py"


def load_script():
    spec = importlib.util.spec_from_file_location("cleanup_app_run_under_test", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def make_company(
    tmp_path: Path, *, repo_in_trash: bool = False, create_trash: bool = True
) -> tuple[Path, Path]:
    company = tmp_path / "Company"
    (company / ".agent").mkdir(parents=True)
    if create_trash:
        (company / ".trash").mkdir()
    (company / "AGENTS.md").write_text("Company root\n", encoding="utf-8")
    (company / ".agent" / "AGENT.md").write_text("runtime\n", encoding="utf-8")
    if repo_in_trash:
        repo = company / ".trash" / "recovered" / "Repo"
    else:
        repo = company / "data" / "trading" / "project" / "Repo"
    repo.mkdir(parents=True)
    return company, repo


def tree_snapshot(root: Path) -> dict[str, bytes | None]:
    return {
        str(path.relative_to(root)): path.read_bytes() if path.is_file() else None
        for path in sorted(root.rglob("*"))
    }


def seed_run(repo: Path, run_id: str = "synthetic-run") -> dict[str, Path]:
    registry = AppRegistry(repo)
    paths = registry.build_run_paths(run_id)
    registry.write_registry_entry(
        {"run_id": run_id, "module": "autorunner", "status": "completed"}
    )
    registry.write_stage_status(run_id, {"run_id": run_id, "status": "completed"})
    registry.write_artifact_manifest(
        run_id, {"run_id": run_id, "status": "completed"}
    )
    registry.write_snapshot_file(run_id, "strategy_run.json", {"run_id": run_id})
    paths["result_package"].write_text("{}", encoding="utf-8")
    return paths


def test_company_yes_is_blocked_without_changing_run_or_existing_trash(
    tmp_path: Path,
) -> None:
    module = load_script()
    company, repo = make_company(tmp_path)
    paths = seed_run(repo)
    marker = company / ".trash" / "existing-marker.txt"
    marker.write_text("keep", encoding="utf-8")
    before = tree_snapshot(company)

    with pytest.raises(SystemExit, match="managed Company workspace|no files changed"):
        module.main(["synthetic-run", "--yes"], repo_root=repo)

    assert tree_snapshot(company) == before
    assert paths["run_registry"].is_file()
    assert marker.read_text(encoding="utf-8") == "keep"


def test_dry_run_is_read_only_and_lists_complete_action_set(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    module = load_script()
    _, repo = make_company(tmp_path)
    paths = seed_run(repo)
    before = tree_snapshot(repo)

    assert module.main(["synthetic-run"], repo_root=repo) == 0

    assert tree_snapshot(repo) == before
    output = capsys.readouterr().out
    for key in (
        "run_registry",
        "artifact_manifest",
        "result_package",
        "stage_status",
        "snapshot_dir",
        "chart_payload_dir",
        "ai_review_dir",
        "screenshot_dir",
        "latest_runs",
    ):
        assert str(paths[key]) in output


@pytest.mark.parametrize("run_id", ["../outside", "..\\outside", "C:outside"])
def test_outside_run_ids_are_rejected_without_creating_paths(
    tmp_path: Path, run_id: str
) -> None:
    module = load_script()
    _, repo = make_company(tmp_path)
    before = tree_snapshot(repo)
    with pytest.raises(ValueError, match="plain filename-safe"):
        module.main([run_id], repo_root=repo)
    assert tree_snapshot(repo) == before


def test_company_yes_does_not_follow_reparse_escape(tmp_path: Path) -> None:
    module = load_script()
    company, repo = make_company(tmp_path)
    registry = AppRegistry(repo)
    paths = registry.resolve_run_paths("synthetic-run")
    external = tmp_path / "external-user-data"
    external.mkdir()
    marker = external / "keep.txt"
    marker.write_text("user managed", encoding="utf-8")
    snapshot = paths["snapshot_dir"]
    try:
        snapshot.symlink_to(external, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"symlink capability unavailable: {exc}")

    with pytest.raises(SystemExit, match="managed Company workspace|no files changed"):
        module.main(["synthetic-run", "--yes"], repo_root=repo)

    assert marker.read_text(encoding="utf-8") == "user managed"
    assert snapshot.is_symlink()
    assert company.joinpath(".trash").is_dir()


def test_missing_trash_does_not_disable_company_guard(tmp_path: Path) -> None:
    module = load_script()
    _, repo = make_company(tmp_path, create_trash=False)

    class ForbiddenRegistry:
        def __init__(self, _root: Path):
            raise AssertionError("registry must not be constructed")

    with pytest.raises(SystemExit, match="managed Company workspace|no files changed"):
        module.main(
            ["synthetic-run", "--yes"],
            repo_root=repo,
            registry_factory=ForbiddenRegistry,
        )


def test_resolved_alias_detects_redirected_company_authority(tmp_path: Path) -> None:
    module = load_script()
    company, repo = make_company(tmp_path / "physical", create_trash=False)
    alias = tmp_path / "redirected-repo"
    try:
        alias.symlink_to(repo, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            pytest.skip("directory alias capability unavailable")
        created = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(alias), str(repo)],
            capture_output=True,
            text=True,
            check=False,
        )
        if created.returncode != 0 or not alias.exists():
            pytest.skip("directory symlink and junction capabilities unavailable")
    assert alias.absolute().resolve(strict=True) == repo.resolve(strict=True)
    assert module._managed_company_root(alias) == company.resolve(strict=True)


def test_repo_already_inside_company_trash_is_refused(tmp_path: Path) -> None:
    module = load_script()
    _, repo = make_company(tmp_path, repo_in_trash=True)
    with pytest.raises(SystemExit, match="already inside Company recovery storage"):
        module.main(["synthetic-run", "--yes"], repo_root=repo)


def test_standalone_yes_retains_registry_cleanup_contract(tmp_path: Path) -> None:
    module = load_script()
    module._managed_company_root = lambda _root: None
    calls: list[tuple[Path, str]] = []

    class FakeRegistry:
        def __init__(self, root: Path):
            self.root = Path(root)

        def delete_run_artifacts(self, run_id: str) -> list[str]:
            calls.append((self.root, run_id))
            return [str(self.root / "outputs" / "app" / "synthetic.json")]

    repo = tmp_path / "standalone" / "Repo"
    repo.mkdir(parents=True)
    assert module.main(
        ["synthetic-run", "--yes"], repo_root=repo, registry_factory=FakeRegistry
    ) == 0
    assert calls == [(repo.absolute(), "synthetic-run")]
