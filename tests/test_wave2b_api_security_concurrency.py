"""Wave 2B regression tests for API security, server, registry/service concurrency, scheduler, composition locking, and HTTP error contracts."""

from __future__ import annotations

import json
import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from app import server as app_server
from app.api import create_app
from app.api.backtest_detail_contract import BacktestDetailUnavailableError
from app.api.candidate_detail_contract import CandidateDetailContractError
from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.composition_queries import CompositionQueries
from app.api.service import AppAPIService
from app.runtime.registry import AppRegistry
from app.runtime.result_package import ResultPackageError
from runtime_transport import rust_core_bridge
from runtime_transport.engine_service_client import EngineServiceError


def _make_client(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    base_url: str = "http://testserver",
    server_origin: str | None = None,
) -> tuple[TestClient, AppAPIService]:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    app = create_app(tmp_path)
    if server_origin is not None:
        app.state.server_origin = server_origin
    return TestClient(app, base_url=base_url), app.state.app_service


# ---------------------------------------------------------------------------
# H16: Host/Origin Security Boundary, Screenshot SSRF & app/server.py
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "bad_host",
    [
        "[::1",
        "127.0.0.1:notaport",
        "127.0.0.1:99999",
        "evil.com@127.0.0.1:2424",
        "127.0.0.1:2424/evil",
        "127.0.0.1:2424?x=1",
        "127.0.0.1:2424#frag",
    ],
)
def test_h16_malformed_or_userinfo_host_returns_421_with_security_headers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    bad_host: str,
) -> None:
    client, _ = _make_client(tmp_path, monkeypatch)
    response = client.get("/api/app/health", headers={"Host": bad_host})
    assert response.status_code == 421
    assert response.json()["error"]["code"] == "untrusted_host"
    assert response.headers["X-Frame-Options"] == "DENY"
    assert "Content-Security-Policy" in response.headers


@pytest.mark.parametrize(
    "bad_origin",
    [
        "http://[::1",
        "http://127.0.0.1:notaport",
        "http://evil.com@127.0.0.1:2424",
        "http://127.0.0.1:2424/extra",
    ],
)
def test_h16_malformed_origin_returns_403_with_security_headers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    bad_origin: str,
) -> None:
    client, _ = _make_client(
        tmp_path, monkeypatch, base_url="http://127.0.0.1:2424"
    )
    response = client.post(
        "/api/app/batches",
        headers={"Host": "127.0.0.1:2424", "Origin": bad_origin},
        json={"module": "autorunner", "config_paths": []},
    )
    assert response.status_code == 403
    assert response.json()["error"]["code"] == "cross_origin_request_forbidden"
    assert response.headers["X-Frame-Options"] == "DENY"


def test_h16_screenshots_rejects_cross_port_localhost_ssrf_and_binds_server_origin(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured_urls: list[str] = []
    client, service = _make_client(
        tmp_path,
        monkeypatch,
        base_url="http://127.0.0.1:2424",
        server_origin="http://127.0.0.1:2424",
    )

    def fake_capture(**kwargs: Any) -> dict[str, Any]:
        captured_urls.append(str(kwargs["base_url"]))
        return {"status": "ok", "base_url": kwargs["base_url"]}

    monkeypatch.setattr(service, "capture_screenshot_bundle", fake_capture)

    # Cross-port Host header targeting another local service (e.g., port 6379)
    ssrf = client.post(
        "/api/app/screenshots",
        headers={"Host": "127.0.0.1:6379"},
        json={"run_id": "r1", "backtest_id": "b1"},
    )
    assert ssrf.status_code == 400
    assert captured_urls == []

    # Matching port succeeds and binds to configured server_origin
    ok = client.post(
        "/api/app/screenshots",
        headers={"Host": "localhost:2424"},
        json={"run_id": "r1", "backtest_id": "b1"},
    )
    assert ok.status_code == 200
    assert captured_urls == ["http://127.0.0.1:2424"]

    # Default TestClient (scope server = testserver) remains compatible
    tc_client, tc_service = _make_client(tmp_path / "tc", monkeypatch)
    tc_urls: list[str] = []
    monkeypatch.setattr(
        tc_service,
        "capture_screenshot_bundle",
        lambda **kw: tc_urls.append(kw["base_url"]) or {"status": "ok"},
    )
    tc_ok = tc_client.post(
        "/api/app/screenshots",
        json={"run_id": "r1", "backtest_id": "b1"},
    )
    assert tc_ok.status_code == 200
    assert tc_urls == ["http://testserver"]


def test_h16_server_parse_args_ipv6_userinfo_port_and_main_exit_code(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert app_server.parse_args(["--host", "::1", "--port", "2424", "--no-browser"]) == (
        "::1",
        2424,
        True,
    )
    assert app_server.parse_args(["--host", "[::1]", "--port", "2424"]) == (
        "::1",
        2424,
        False,
    )
    assert app_server.app_url("::1", 2424) == "http://[::1]:2424/"
    assert app_server.app_url("[::1]", 2424) == "http://[::1]:2424/"

    for bad_argv in (
        ["--host", "evil.com@127.0.0.1"],
        ["--host", "127.0.0.1:2424"],
        ["--port", "0"],
        ["--port", "70000"],
    ):
        with pytest.raises(SystemExit) as exc_info:
            app_server.parse_args(bad_argv)
        assert exc_info.value.code != 0

    # main() must exit non-zero on ImportError and generic Exception
    monkeypatch.setattr(app_server, "setup_logging", lambda _root: app_server.logging.getLogger("test"))
    monkeypatch.setattr(app_server, "console_ui_enabled", lambda _nb: False)

    monkeypatch.setattr(
        app_server,
        "run_server",
        lambda *_a, **_kw: (_ for _ in ()).throw(ImportError("missing uvicorn")),
    )
    with pytest.raises(SystemExit) as import_exit:
        app_server.main(["--no-browser"])
    assert import_exit.value.code == 1

    monkeypatch.setattr(
        app_server,
        "run_server",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("boom")),
    )
    with pytest.raises(SystemExit) as err_exit:
        app_server.main(["--no-browser"])
    assert err_exit.value.code == 1


# ---------------------------------------------------------------------------
# H17: Atomic JSON Writes & Parameter Review Template Concurrency Lock
# ---------------------------------------------------------------------------


def test_h17_atomic_registry_write_preserves_existing_file_on_replace_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = tmp_path / "registry" / "entry.json"
    AppRegistry._write_json(target, {"version": 1})
    assert json.loads(target.read_text(encoding="utf-8")) == {"version": 1}

    monkeypatch.setattr(
        os,
        "replace",
        lambda _src, _dst: (_ for _ in ()).throw(OSError("simulated replace failure")),
    )
    with pytest.raises(OSError, match="simulated replace failure"):
        AppRegistry._write_json(target, {"version": 2})

    # Original file must remain intact and no temp files left behind
    assert json.loads(target.read_text(encoding="utf-8")) == {"version": 1}
    assert list(target.parent.glob("*.tmp")) == []


def test_h17_parameter_review_templates_concurrent_writes_preserve_all_templates(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    # Parent directory workspace/wfa does not exist yet — atomic write must create it
    names = [f"tpl-{idx:02d}" for idx in range(16)]

    def worker(name: str) -> None:
        service.save_parameter_review_template(
            {"name": name, "acceptance": {"min_trades": 5}, "ranking": {}}
        )

    with ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(worker, names))

    listed = service.list_parameter_review_templates()
    saved_names = {item["name"] for item in listed["templates"]}
    assert saved_names == set(names)
    assert list(service._parameter_review_templates_path().parent.glob("*.tmp")) == []


# ---------------------------------------------------------------------------
# H18 + LOW-1: Scheduler Cancellation Race & Lock-Held Cleanup
# ---------------------------------------------------------------------------


def test_h18_scheduler_routes_engine_service_error_during_cancel_to_canceled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    config = tmp_path / "workspace" / "runs" / "cancel_case.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text("{}", encoding="utf-8")

    started = threading.Event()
    proceed = threading.Event()

    def fake_run(_cfg: str, _emit: Any) -> dict[str, Any]:
        started.set()
        proceed.wait(timeout=5)
        raise EngineServiceError("engine_canceled", "subprocess terminated")

    monkeypatch.setattr(service.runtime, "run_autorunner_config", fake_run)
    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.cancel_active_rust_work",
        lambda: proceed.set(),
    )

    batch = service.scheduler.submit_batch("autorunner", [str(config)])
    assert started.wait(timeout=3)
    service.scheduler.cancel_batch(batch["batch_id"])

    deadline = time.monotonic() + 5.0
    snapshot = service.scheduler.get_batch(batch["batch_id"])
    while snapshot["status"] in {"queued", "running"} and time.monotonic() < deadline:
        time.sleep(0.05)
        snapshot = service.scheduler.get_batch(batch["batch_id"])

    assert snapshot["status"] == "canceled"
    assert snapshot["jobs"][0]["status"] == "canceled"
    assert service.scheduler._active_weight == 0


def test_h18_scheduler_cleanup_outside_lock_and_survives_oserror(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    config = tmp_path / "workspace" / "runs" / "cleanup_err.json"
    config.parent.mkdir(parents=True, exist_ok=True)
    config.write_text("{}", encoding="utf-8")

    started = threading.Event()
    proceed = threading.Event()
    lock_free_during_cleanup: list[bool] = []

    def fake_run(_cfg: str, _emit: Any) -> dict[str, Any]:
        started.set()
        proceed.wait(timeout=5)
        return {"run_id": "partial-run-cleanup", "status": "completed"}

    def failing_cleanup(_run_id: str) -> list[str]:
        # Verify scheduler._lock is NOT held during filesystem cleanup
        acquired = service.scheduler._lock.acquire(blocking=False)
        lock_free_during_cleanup.append(acquired)
        if acquired:
            service.scheduler._lock.release()
        raise OSError("file locked by antivirus")

    monkeypatch.setattr(service.runtime, "run_autorunner_config", fake_run)
    monkeypatch.setattr(service.registry, "delete_run_artifacts", failing_cleanup)
    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.cancel_active_rust_work",
        lambda: proceed.set(),
    )

    batch = service.scheduler.submit_batch("autorunner", [str(config)])
    assert started.wait(timeout=3)
    service.scheduler.cancel_batch(batch["batch_id"])

    deadline = time.monotonic() + 5.0
    snapshot = service.scheduler.get_batch(batch["batch_id"])
    while snapshot["status"] in {"queued", "running"} and time.monotonic() < deadline:
        time.sleep(0.05)
        snapshot = service.scheduler.get_batch(batch["batch_id"])

    assert lock_free_during_cleanup == [True]
    assert snapshot["status"] == "canceled"
    assert snapshot["jobs"][0]["status"] == "canceled"
    assert service.scheduler._active_weight == 0


# ---------------------------------------------------------------------------
# M14 + LOW-2: _decorate_run UnboundLocalError & Windows shlex.split
# ---------------------------------------------------------------------------


def test_m14_decorate_run_continues_on_preverification_absence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    run_id = "preverify_absence_run"
    monkeypatch.setattr(
        service.registry,
        "verified_artifact_path",
        lambda _run_id, _artifact: (_ for _ in ()).throw(
            ResultPackageError("package_not_committed", "not published yet")
        ),
    )
    decorated = service._decorate_run(
        {"module": "autorunner", "run_id": run_id, "config_filename": "s.json"},
        manifest={
            "artifacts": [
                {
                    "artifact_type": "portfolio_metadata_json",
                    "path": str(tmp_path / "missing_metadata.json"),
                }
            ]
        },
    )
    assert decorated["run_id"] == run_id


def test_low2_open_local_path_preserves_windows_backslashes(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    service = AppAPIService(tmp_path)
    captured: list[list[str]] = []

    monkeypatch.setenv("LO2CIN4BT_FILE_EDITOR", r'"C:\Program Files\VS Code\Code.exe" --reuse-window')
    monkeypatch.setattr("app.api.service.os.name", "nt")
    monkeypatch.setattr(
        "app.api.service.subprocess.Popen",
        lambda cmd, **_kw: captured.append(list(cmd)),
    )

    opener = service._open_local_path(tmp_path)
    assert opener == r"C:\Program Files\VS Code\Code.exe"
    assert captured == [[r"C:\Program Files\VS Code\Code.exe", "--reuse-window", str(tmp_path)]]


# ---------------------------------------------------------------------------
# M18: Composition Saved-Projection Per-Key Locking & Finite Timeout
# ---------------------------------------------------------------------------


def test_m18_saved_projection_per_key_lock_does_not_block_different_runs_and_uses_finite_timeout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    queries = CompositionQueries(AppRegistry(tmp_path))

    def fake_overview(run_id: str) -> dict[str, Any]:
        return {
            "schema_version": "strategy_composition_bundle.v2",
            "metrics": {
                "periods_per_year": {"value": 252},
                "total_return": {"value": 0.1},
                "max_drawdown": {"value": -0.05},
            },
            "config": {"risk_free_rate_annual": 0.0},
            "cash_attribution": {"closed_count": 2},
            "trade_statistics": {"included_count": 2},
        }

    monkeypatch.setattr(queries, "overview", fake_overview)
    monkeypatch.setattr(
        queries, "_record", lambda owner, role: ({"row_count": 1}, tmp_path / f"{owner}_{role}.parquet")
    )
    monkeypatch.setattr(
        queries.sources,
        "_table",
        lambda owner, path, row_count: {"content_hash": f"sha256:{owner}:{path.name}", "row_count": row_count},
    )

    run_a_started = threading.Event()
    release_run_a = threading.Event()
    run_b_finished = threading.Event()

    def slow_for_a(payload: dict[str, Any]) -> dict[str, Any]:
        if "run-a" in payload["equity"]["content_hash"]:
            run_a_started.set()
            assert release_run_a.wait(timeout=5), "Run B was blocked by Run A!"
        else:
            run_b_finished.set()
        return {"total_return": 0.1, "max_drawdown": -0.05, "trade_count": 2}

    monkeypatch.setattr(rust_core_bridge, "project_saved_composition", slow_for_a)

    with ThreadPoolExecutor(max_workers=2) as pool:
        fut_a = pool.submit(queries.saved_projection, "run-a")
        assert run_a_started.wait(timeout=3)
        fut_b = pool.submit(queries.saved_projection, "run-b")
        assert run_b_finished.wait(timeout=2), "Run B must complete while Run A is in flight"
        release_run_a.set()
        assert fut_b.result(timeout=3)["trade_count"] == 2
        assert fut_a.result(timeout=3)["trade_count"] == 2

    # Verify real project_saved_composition passes finite positive timeout
    recorded_timeouts: list[Any] = []
    monkeypatch.undo()
    monkeypatch.setattr(
        rust_core_bridge._ENGINE_SERVICE_CLIENT,
        "execute",
        lambda _op, _payload, **kw: recorded_timeouts.append(kw.get("timeout")) or {"ok": True},
    )
    rust_core_bridge.project_saved_composition({"dummy": True})
    assert len(recorded_timeouts) == 1
    assert isinstance(recorded_timeouts[0], (int, float))
    assert recorded_timeouts[0] > 0


# ---------------------------------------------------------------------------
# M19: FastAPI Error-Handling Contract Parity
# ---------------------------------------------------------------------------


def test_m19_typed_http_exception_preserves_dict_code_and_message(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, service = _make_client(tmp_path, monkeypatch)

    class CodedValueError(ValueError):
        code = "custom_replay_code"

    monkeypatch.setattr(
        service.scheduler,
        "submit_selected_replay",
        lambda _r, _c: (_ for _ in ()).throw(CodedValueError("replay rejected")),
    )
    resp = client.post("/api/app/runs/r1/candidates/c1/selected-replay")
    assert resp.status_code == 409
    assert resp.json()["error"] == {
        "code": "custom_replay_code",
        "message": "replay rejected",
    }


def test_m19_cash_analysis_and_price_chart_handle_unavailable_contract_and_not_found(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, service = _make_client(tmp_path, monkeypatch)

    for endpoint, method_name in (
        ("/api/app/backtests/r1/b1/cash-analysis", "cash_analysis"),
        ("/api/app/backtests/r1/b1/cash-price-chart", "cash_price_chart"),
    ):
        monkeypatch.setattr(
            service,
            method_name,
            lambda *_a, **_kw: (_ for _ in ()).throw(
                BacktestDetailUnavailableError.for_contract("detail_stale", "stale detail")
            ),
        )
        r1 = client.get(endpoint)
        assert r1.status_code == 409
        assert r1.json()["error"]["code"] == "detail_stale"

        monkeypatch.setattr(
            service,
            method_name,
            lambda *_a, **_kw: (_ for _ in ()).throw(
                CashFinancialDetailError("cash_detail_corrupt", "bad financial table")
            ),
        )
        r2 = client.get(endpoint)
        assert r2.status_code == 409
        assert r2.json()["error"]["code"] == "cash_detail_corrupt"

        monkeypatch.setattr(
            service,
            method_name,
            lambda *_a, **_kw: (_ for _ in ()).throw(
                CandidateDetailContractError("candidate_missing", "missing candidate")
            ),
        )
        r3 = client.get(endpoint)
        assert r3.status_code == 409
        assert r3.json()["error"]["code"] == "candidate_missing"

        monkeypatch.setattr(
            service,
            method_name,
            lambda *_a, **_kw: (_ for _ in ()).throw(FileNotFoundError("not found")),
        )
        r4 = client.get(endpoint)
        assert r4.status_code == 404


def test_m19_metrics_series_and_detail_section_distinguish_413_400_and_409(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.api.shared_chart_series import ResponseBudgetExceededError

    client, service = _make_client(tmp_path, monkeypatch)

    # metrics_series: budget -> 413, ValueError -> 400, ResultPackageError -> 409
    monkeypatch.setattr(
        service,
        "metrics_series",
        lambda *_a, **_kw: (_ for _ in ()).throw(
            ResponseBudgetExceededError("metrics series request exceeds 8 candidates")
        ),
    )
    r_budget = client.get("/api/app/metrics/r1/series")
    assert r_budget.status_code == 413
    assert r_budget.json()["error"]["code"] == "metrics_response_budget_exceeded"

    monkeypatch.setattr(
        service,
        "metrics_series",
        lambda *_a, **_kw: (_ for _ in ()).throw(
            ValueError("metrics series request contains an unknown candidate")
        ),
    )
    r_bad = client.get("/api/app/metrics/r1/series")
    assert r_bad.status_code == 400

    monkeypatch.setattr(
        service,
        "metrics_series",
        lambda *_a, **_kw: (_ for _ in ()).throw(
            ResultPackageError("package_hash_mismatch", "corrupt package")
        ),
    )
    r_pkg = client.get("/api/app/metrics/r1/series")
    assert r_pkg.status_code == 409
    assert r_pkg.json()["error"]["code"] == "package_hash_mismatch"

    # backtest_detail_section: budget -> 413, ValueError -> 400, ResultPackageError -> 409
    monkeypatch.setattr(
        service,
        "backtest_detail_section",
        lambda *_a, **_kw: (_ for _ in ()).throw(
            ResponseBudgetExceededError("section exceeds budget")
        ),
    )
    s_budget = client.get("/api/app/backtests/r1/b1/sections/trade_rows")
    assert s_budget.status_code == 413
    assert s_budget.json()["error"]["code"] == "backtest_detail_response_budget_exceeded"

    monkeypatch.setattr(
        service,
        "backtest_detail_section",
        lambda *_a, **_kw: (_ for _ in ()).throw(
            ValueError("backtest detail section is unavailable: unknown")
        ),
    )
    s_bad = client.get("/api/app/backtests/r1/b1/sections/unknown")
    assert s_bad.status_code == 400

    monkeypatch.setattr(
        service,
        "backtest_detail_section",
        lambda *_a, **_kw: (_ for _ in ()).throw(
            ResultPackageError("result_package_missing", "missing package")
        ),
    )
    s_pkg = client.get("/api/app/backtests/r1/b1/sections/trade_rows")
    assert s_pkg.status_code == 409
    assert s_pkg.json()["error"]["code"] == "result_package_missing"
