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


def test_readme_counts_match_selectable_catalog_and_computed_registry() -> None:
    import json

    examples = REPO_ROOT / "backtester/contracts/strategy/examples"
    strategies = sorted(examples.glob("strategy-run-*.json"))
    wrappers = sorted(examples.glob("wfa-run-*.json"))
    assert len(strategies) == len(wrappers) == 11
    from validation_workflow.strategy_source import resolve_wfa_strategy_source

    for wrapper in wrappers:
        config = json.loads(wrapper.read_bytes())
        target = resolve_wfa_strategy_source(wrapper, config["strategy_run_path"], repo_root=REPO_ROOT.resolve())
        assert target.is_relative_to(examples.resolve()) and target.suffix == ".json"

    registry = json.loads((REPO_ROOT / "app/contracts/generated/op-registry-v1.json").read_bytes())
    computed = {
        item["canonical_id"] for item in registry["ops"]
        if any(site["site"] == "multi_asset.indicators" and site["support"] == "supported"
               for site in item["usage_sites"])
    }
    assert len(computed) == 31
    catalog = (REPO_ROOT / "skills/lo2cin4bt/references/computed-field-building-blocks.md").read_text(encoding="utf-8")
    assert all(f"| {chr(96)}{op}{chr(96)} |" in catalog for op in computed)
    for filename, count_label in (("README.md", "31 個通用計算積木"), ("README.en.md", "31 reusable computed-field operations")):
        assert count_label in (REPO_ROOT / filename).read_text(encoding="utf-8")
