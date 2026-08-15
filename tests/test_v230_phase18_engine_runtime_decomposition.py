from __future__ import annotations

from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
RUST_SRC = REPO_ROOT / "rust" / "lo2cin4bt_core" / "src"


def test_engine_runtime_facade_is_small_and_internal_responsibilities_are_split() -> (
    None
):
    facade = RUST_SRC / "engine_runtime.rs"
    assert len(facade.read_text(encoding="utf-8").splitlines()) <= 1_200
    for module_name in (
        "bar_time_audit.rs",
        "workflow_window.rs",
        "execution_identity.rs",
        "batch_plans.rs",
        "position_decision.rs",
        "calendar_execution.rs",
        "rank_signal_execution.rs",
        "decision_bar_graph.rs",
        "accounting_inputs.rs",
    ):
        assert (RUST_SRC / "engine_runtime" / module_name).is_file(), module_name


def test_engine_runtime_has_one_route_classifier_and_no_include_shortcut() -> None:
    facade = (RUST_SRC / "engine_runtime.rs").read_text(encoding="utf-8")
    internals = "\n".join(
        path.read_text(encoding="utf-8")
        for path in (RUST_SRC / "engine_runtime").glob("*.rs")
    )
    assert "include!(" not in facade + internals
    assert facade.count("fn classify_runtime_route(") == 1
    assert "classify_runtime_route(" not in internals
    assert "pub fn execute_engine_request_v3" in facade
    assert "pub fn execute_engine_request_batch_v3" in facade
