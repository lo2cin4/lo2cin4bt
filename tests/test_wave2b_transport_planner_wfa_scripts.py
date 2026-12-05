"""Wave 2B regression tests for POSIX process teardown (M17), workload planner (M20), range DoS & WFA warmup (M21), and WFA run_id / public strategy_config (M23)."""

from __future__ import annotations

import os
import signal
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from backtester.StrategyRunConfig_backtester import parameter_domain_values
from runtime_transport import engine_service_client, rust_core_bridge
from runtime_transport.matrix_workload_planner import (
    WorkloadPlanError,
    build_matrix_workload_plan,
    resolve_workload_timeout_seconds,
)
from scripts import strategy_config as strategy_config_cli
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
    UnifiedPortfolioWFARunner,
)
from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine


# ---------------------------------------------------------------------------
# M17: POSIX Process-Group Termination, Reaping & Pipe Cleanup
# ---------------------------------------------------------------------------


class _FakePipe:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


class _FakePosixProcess:
    def __init__(self, *, pid: int = 4321, timeout_on_first_wait: bool = True) -> None:
        self.pid = pid
        self.stdin = _FakePipe()
        self.stdout = _FakePipe()
        self.stderr = _FakePipe()
        self.events: list[str] = []
        self._timeout_on_first_wait = timeout_on_first_wait
        self._wait_calls = 0

    def poll(self) -> int | None:
        return None

    def terminate(self) -> None:
        self.events.append("terminate")

    def kill(self) -> None:
        self.events.append("kill")

    def wait(self, timeout: float | None = None) -> int:
        self._wait_calls += 1
        self.events.append(f"wait:{self._wait_calls}")
        if self._timeout_on_first_wait and self._wait_calls == 1:
            raise subprocess.TimeoutExpired("fake", timeout or 2)
        return 0


def test_m17_posix_killpg_reaps_after_sigkill_and_closes_all_pipes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    killpg_calls: list[tuple[int, int]] = []
    monkeypatch.setattr(engine_service_client.os, "name", "posix")
    monkeypatch.setattr(rust_core_bridge.os, "name", "posix")
    monkeypatch.setattr(engine_service_client.os, "getpgid", lambda pid: pid + 100, raising=False)
    monkeypatch.setattr(
        engine_service_client.os,
        "killpg",
        lambda pgid, sig: killpg_calls.append((pgid, sig)),
        raising=False,
    )

    proc = _FakePosixProcess(pid=4321, timeout_on_first_wait=True)
    engine_service_client.EngineServiceClient._terminate_process(proc)  # type: ignore[arg-type]

    sigterm = getattr(signal, "SIGTERM", 15)
    sigkill = getattr(signal, "SIGKILL", 9)
    assert killpg_calls == [(4421, sigterm), (4421, sigkill)]
    assert proc.events == ["wait:1", "wait:2"]
    assert proc.stdin.closed and proc.stdout.closed and proc.stderr.closed

    # Fallback to terminate/kill when killpg raises PermissionError
    proc2 = _FakePosixProcess(pid=5000, timeout_on_first_wait=True)
    monkeypatch.setattr(
        engine_service_client.os,
        "killpg",
        lambda _pgid, _sig: (_ for _ in ()).throw(PermissionError("denied")),
        raising=False,
    )
    rust_core_bridge._kill_process_tree(proc2)  # type: ignore[arg-type]
    assert proc2.events == ["terminate", "wait:1", "kill", "wait:2"]
    assert proc2.stdin.closed and proc2.stdout.closed and proc2.stderr.closed


# ---------------------------------------------------------------------------
# M20: matrix_workload_planner.py Timeout Compatibility
# ---------------------------------------------------------------------------


def test_m20_resolve_workload_timeout_roundtrips_informational_estimate_plan() -> None:
    plan = build_matrix_workload_plan(
        candidate_count=10,
        row_count=500,
        symbol_count=2,
        route="parameter_matrix",
        result_materialization="full",
        artifact_retention=10,
    )
    plan_dict = plan.to_dict()
    assert plan_dict["effective_deadline_seconds"] is None
    assert plan_dict["timeout_source"] == "informational_estimate"

    assert resolve_workload_timeout_seconds(plan_dict, None) is None
    assert resolve_workload_timeout_seconds(plan_dict, 90) == 90

    # Non-informational missing deadline or invalid non-None deadline still rejected
    with pytest.raises(WorkloadPlanError):
        resolve_workload_timeout_seconds({"effective_deadline_seconds": None}, None)
    with pytest.raises(WorkloadPlanError):
        resolve_workload_timeout_seconds(
            {"effective_deadline_seconds": -1, "timeout_source": "informational_estimate"},
            None,
        )


# ---------------------------------------------------------------------------
# M21: Bounded Range Expansion DoS Guard & WFA Descending-Range Warmup
# ---------------------------------------------------------------------------


def test_m21_parameter_domain_values_rejects_huge_range_before_loop() -> None:
    with pytest.raises(ValueError, match="exceed"):
        parameter_domain_values({"type": "range", "start": 0, "end": 1_000_000, "step": 0.001})

    with pytest.raises(ValueError, match="exceed"):
        parameter_domain_values({"type": "range", "start": 0, "end": 10**30, "step": 1})

    # Normal bounded ascending & descending ranges still work
    assert parameter_domain_values({"type": "range", "start": 10, "end": 2, "step": -2}) == [
        10,
        8,
        6,
        4,
        2,
    ]


def test_m21_wfa_calendar_return_required_month_ends_handles_descending_range() -> None:
    config = {
        "parameter_domains": {
            "lookback_months": {"type": "range", "start": 12, "end": 1, "step": -1}
        },
        "computed_fields": [
            {
                "op": "indicator.calendar_return",
                "sampling": "month_end",
                "start_lag": {"param_ref": "lookback_months"},
            }
        ],
    }
    required = UnifiedPortfolioWFARunner._calendar_return_required_month_ends(config)
    assert required == 13


# ---------------------------------------------------------------------------
# M23: WFA run_id Preservation & Public Repo Boundary in scripts/strategy_config.py
# ---------------------------------------------------------------------------


def test_m23_walk_forward_engine_canonical_workflow_config_preserves_run_id() -> None:
    engine = object.__new__(WalkForwardEngine)
    engine.wfa_config = {
        "workflow_id": "walk_forward_analysis",
        "run_id": "wfa_20261121_explicit",
        "engine": "unified_portfolio",
        "windowing": {"train_bars": 252, "test_bars": 63},
        "optimizer": {},
        "acceptance": {},
        "outputs": {},
    }
    canonical = engine._canonical_workflow_config()
    assert canonical["run_id"] == "wfa_20261121_explicit"


def test_m23_strategy_config_has_no_company_boundary_leak_and_uses_atomic_replace(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = Path(strategy_config_cli.__file__).read_text(encoding="utf-8")
    assert ".agent" not in source
    assert "AGENT.md" not in source
    assert ".trash" not in source
    assert "_company_root" not in source

    runs = tmp_path / "workspace" / "runs"
    runs.mkdir(parents=True)
    target = runs / "strategy.json"
    target.write_bytes(b'{"v":1}')
    monkeypatch.setattr(strategy_config_cli, "RUNS", runs.resolve())
    policy_calls = []

    def prepare(_path, *, content, new_account_only):
        policy_calls.append(new_account_only)
        return (
            SimpleNamespace(
                engine_request={
                    "request_hash": "abc",
                    "workflow": {"workflow_id": "single_backtest"},
                }
            ),
            object(),
        )

    monkeypatch.setattr(strategy_config_cli, "prepare_strategy_run", prepare)
    saved = strategy_config_cli.save_content(target, b'{"v":2}')
    assert policy_calls == [True]
    backup_path = Path(saved["backup_path"])
    assert backup_path.parent == runs
    assert backup_path.name.startswith(f".{target.name}.")
    assert backup_path.name.endswith(".backup")
    assert backup_path.read_bytes() == b'{"v":1}'
    assert target.read_bytes() == b'{"v":2}'

    # Simulated os.replace failure must leave target intact and clean up pending stage file
    monkeypatch.setattr(
        os,
        "replace",
        lambda _src, _dst: (_ for _ in ()).throw(OSError("replace failed")),
    )
    with pytest.raises(OSError, match="replace failed"):
        strategy_config_cli.save_content(target, b'{"v":3}')
    assert target.read_bytes() == b'{"v":2}'
    assert list(runs.glob("*.pending")) == []
