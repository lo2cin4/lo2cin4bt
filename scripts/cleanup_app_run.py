from __future__ import annotations

import argparse
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from app.runtime.registry import AppRegistry
from utils.path_resolver import build_app_run_paths


def _authority_ancestor(path: Path) -> Path | None:
    for candidate in (path, *path.parents):
        if (
            (candidate / "AGENTS.md").is_file()
            and (candidate / ".agent" / "AGENT.md").is_file()
        ):
            return candidate
    return None


def _managed_company_root(repo_root: Path) -> Path | None:
    """Detect managed authority through lexical and resolved ancestry."""
    lexical_root = Path(repo_root).absolute()
    lexical_authority = _authority_ancestor(lexical_root)
    try:
        physical_root = lexical_root.resolve(strict=True)
    except OSError:
        physical_root = lexical_root.resolve(strict=False)
    physical_authority = _authority_ancestor(physical_root)
    return physical_authority or lexical_authority


def _cleanup_targets(repo_root: Path, run_id: str) -> tuple[dict[str, Path], list[Path]]:
    paths = build_app_run_paths(Path(repo_root), run_id, create=False)
    targets = [
        paths["run_registry"],
        paths["artifact_manifest"],
        paths["result_package"],
        paths["stage_status"],
        paths["snapshot_dir"],
        paths["chart_payload_dir"],
        paths["ai_review_dir"],
        paths["screenshot_dir"],
    ]
    return paths, targets


def main(
    argv: list[str] | None = None,
    *,
    repo_root: Path | None = None,
    registry_factory=AppRegistry,
) -> int:
    parser = argparse.ArgumentParser(
        description="Remove app-managed traces for one lo2cin4bt run_id."
    )
    parser.add_argument("run_id", help="App run_id to remove from outputs/app.")
    parser.add_argument(
        "--yes",
        action="store_true",
        help="Actually delete files. Without this flag the command only shows the target run.",
    )
    args = parser.parse_args(argv)

    root = Path(repo_root or REPO_ROOT).absolute()
    run_id = str(args.run_id).strip()
    if not run_id:
        raise SystemExit("run_id is required")
    paths, targets = _cleanup_targets(root, run_id)

    if not args.yes:
        print("Dry run. Re-run with --yes to remove these app-managed targets:")
        for target in targets:
            print(target)
        print(paths["latest_runs"], "(cache row refreshed by registry cleanup)")
        return 0

    company_root = _managed_company_root(root)
    if company_root is not None:
        recovery_root = company_root / ".trash"
        physical_root = root.resolve(strict=False)
        if root.is_relative_to(recovery_root) or physical_root.is_relative_to(
            recovery_root.resolve(strict=False)
        ):
            raise SystemExit(
                "Refusing cleanup: repository is already inside Company recovery storage; "
                "no files changed."
            )
        raise SystemExit(
            "Refusing permanent cleanup inside a managed Company workspace; no files changed. "
            f"Use the parent recovery workflow to move exact targets into {recovery_root} "
            "and record source/recovery receipts."
        )

    registry = registry_factory(root)
    removed = registry.delete_run_artifacts(run_id)
    print(f"Removed {len(removed)} app-managed paths for run_id={run_id}")
    for item in removed:
        print(item)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
