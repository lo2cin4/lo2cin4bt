"""Neutral process bridge to the Rust deterministic core.

This repo does not use a PyO3 or maturin extension boundary for production
runtime work. Python owns orchestration, DataFrame shaping, path resolution,
and artifact export. Rust owns the deterministic accounting, signal timeline,
rank, and metrics kernels. The integration boundary is process-based:
Python launches repo-pinned Rust binaries or long-lived `--server` processes
and exchanges JSON or parquet-backed payloads with them.
"""

from __future__ import annotations

import atexit
import json
import math
import os
import shutil
import subprocess
import threading
import time
import tomllib
from pathlib import Path
from typing import Any, Dict, List, Optional

from runtime_transport import EngineServiceClient, EngineServiceError
from runtime_transport.file_workload_budget import atomic_seal_timeout

_REPO_ROOT = Path(__file__).resolve().parents[1]
_CRATE_DIR = _REPO_ROOT / "rust" / "lo2cin4bt_core"
_RUST_PROFILE = (
    os.getenv("LO2CIN4BT_RUST_PROFILE", "release").strip().lower() or "release"
)
if _RUST_PROFILE not in {"debug", "release"}:
    _RUST_PROFILE = "release"
_RUST_BIN_SUFFIX = ".exe" if os.name == "nt" else ""


def _rust_target_root(value: Optional[str] = None) -> Path:
    """Resolve the shared target or an explicit override from the Cargo cwd."""

    raw = value if value is not None else os.getenv("CARGO_TARGET_DIR", "")
    if not raw.strip():
        return (_REPO_ROOT.parent / ".cache" / "rust-target").resolve()
    target = Path(raw).expanduser()
    # Cargo resolves a relative CARGO_TARGET_DIR from the command working
    # directory. This bridge always invokes Cargo from the crate directory.
    if not target.is_absolute():
        target = _CRATE_DIR / target
    return target.resolve()


_RUST_TARGET_DIR = _rust_target_root() / _RUST_PROFILE


def _positive_int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def _rust_bin_path(bin_name: str) -> Path:
    return _RUST_TARGET_DIR / f"{bin_name}{_RUST_BIN_SUFFIX}"


_ENGINE_SERVICE_BIN = _rust_bin_path("engine_service_cli")
_KNOWN_RUST_SERVER_NAMES = {
    "engine_service_cli",
    "engine_service_cli.exe",
}


def rust_core_crate_dir() -> Path:
    return _CRATE_DIR


def rust_core_available() -> bool:
    return bool(shutil.which("cargo")) and _CRATE_DIR.exists()


def rust_core_profile() -> str:
    return _RUST_PROFILE


def _rust_source_newer_than(binary: Path) -> bool:
    """Use Cargo when a tracked build input is newer or cannot be inspected."""
    try:
        if not binary.is_file():
            return True
        binary_mtime = binary.stat().st_mtime
        manifest = _CRATE_DIR / "Cargo.toml"
        with manifest.open("rb") as handle:
            cargo = tomllib.load(handle)
        source_paths = [manifest, _CRATE_DIR / "Cargo.lock", _CRATE_DIR / "src" / "lib.rs"]

        def add_rust_sources(root: Path) -> None:
            if not root.is_dir():
                raise OSError(f"source directory unavailable: {root}")
            def fail(error: OSError) -> None:
                raise error
            for directory, _, names in os.walk(root, onerror=fail):
                source_paths.extend(Path(directory) / name for name in names if name.endswith(".rs"))

        add_rust_sources(_CRATE_DIR / "src")
        for patch in cargo.get("patch", {}).values():
            for dependency in patch.values():
                if not isinstance(dependency, dict) or "path" not in dependency:
                    continue
                patch_root = _CRATE_DIR / dependency["path"]
                patch_manifest = patch_root / "Cargo.toml"
                with patch_manifest.open("rb") as handle:
                    patch_config = tomllib.load(handle)
                source_paths.append(patch_manifest)
                lib = patch_config.get("lib", {})
                source_paths.append(patch_root / lib.get("path", "src/lib.rs"))
                add_rust_sources(patch_root / "src")
                build = patch_config.get("package", {}).get("build")
                if isinstance(build, str):
                    source_paths.append(patch_root / build)
                elif build is True or (build is not False and (patch_root / "build.rs").exists()):
                    source_paths.append(patch_root / "build.rs")
        for path in source_paths:
            if not path.is_file():
                return True
            with path.open("rb") as handle:
                handle.read(1)
            if path.stat().st_mtime > binary_mtime:
                return True
        return False
    except (OSError, ValueError, TypeError, AttributeError, tomllib.TOMLDecodeError):
        return True


def _rust_bin_command(
    binary: Path, bin_name: str, *, args: Optional[List[str]] = None
) -> List[str]:
    extra_args = list(args or [])
    if binary.exists() and not _rust_source_newer_than(binary):
        return [str(binary), *extra_args]
    profile_args = [] if _RUST_PROFILE == "debug" else ["--release"]
    cargo = shutil.which("cargo") or "cargo"
    return [
        cargo,
        "run",
        "--quiet",
        "--manifest-path",
        str(_CRATE_DIR / "Cargo.toml"),
        *profile_args,
        "--bin",
        bin_name,
        "--",
        *extra_args,
    ]



def active_engine_executable(command: Any) -> Path:
    """Resolve only the bridge-owned direct engine or exact Cargo server command."""
    if not isinstance(command, (list, tuple)) or not command:
        raise ValueError("active native command identity is missing")
    command = [str(item) for item in command]
    direct = Path(command[0])
    if command[1:] in ([], ["--server"]) and direct.name.startswith("engine_service_cli") and (not _RUST_BIN_SUFFIX or direct.suffix.lower() == _RUST_BIN_SUFFIX):
        if direct.is_symlink():
            raise ValueError("active native engine executable is a symlink")
        executable = direct.resolve(strict=True)
    else:
        cargo = shutil.which("cargo") or "cargo"
        profile_args = [] if _RUST_PROFILE == "debug" else ["--release"]
        expected = [cargo, "run", "--quiet", "--manifest-path", str(_CRATE_DIR / "Cargo.toml"), *profile_args, "--bin", "engine_service_cli", "--"]
        if command != expected:
            raise ValueError("active native command is not an owned engine/Cargo server")
        if _rust_target_root() != _RUST_TARGET_DIR.parent:
            raise ValueError("owned Cargo target changed after bridge configuration")
        target = _rust_bin_path("engine_service_cli")
        if target.is_symlink():
            raise ValueError("active native engine executable is a symlink")
        executable = target.resolve(strict=True)
    if executable.is_symlink() or not executable.is_file():
        raise ValueError("active native engine executable is unavailable")
    return executable


def prewarm_rust_batch_services(
    service_names: Optional[List[str]] = None,
) -> Dict[str, str]:
    """Start the unified Rust engine service ahead of the first job."""

    targets = set(
        service_names
        or [
            "signal_timeline_batch",
            "calendar_same_session_batch",
            "calendar_overlay_batch",
            "reset_timer_batch",
            "daily_rank_batch",
            "metrics_parquet_preflight",
            "metrics_parquet",
        ]
    )
    if not rust_core_available():
        raise RuntimeError("Rust core is unavailable")

    process = _ENGINE_SERVICE_CLIENT.start()
    if process.poll() is not None:
        raise RuntimeError("Rust engine service exited during prewarm")
    return {name: "ready" for name in sorted(targets)}


def _close_engine_service() -> None:
    _ENGINE_SERVICE_CLIENT.close(graceful=True)


def _kill_process_tree(process: Optional[subprocess.Popen[str]]) -> None:
    if process is None:
        return
    pid = process.pid
    if process.poll() is not None:
        return
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/PID", str(pid), "/T", "/F"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return
    process.terminate()
    try:
        process.wait(timeout=2)
    except subprocess.TimeoutExpired:
        process.kill()


def _tracked_engine_processes() -> List[Optional[subprocess.Popen[str]]]:
    return [_ENGINE_SERVICE_CLIENT.process]


def _kill_orphaned_rust_descendants() -> None:
    if os.name != "nt":
        return
    try:
        query = subprocess.run(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                (
                    "$rootPid = [int]$env:LO2CIN4BT_CANCEL_ROOT_PID; "
                    "$all = Get-CimInstance Win32_Process | "
                    "Select-Object ProcessId,ParentProcessId,Name; "
                    "$byParent = @{}; "
                    "foreach ($row in $all) { "
                    "  $key = [string]$row.ParentProcessId; "
                    "  if (-not $byParent.ContainsKey($key)) { $byParent[$key] = @() }; "
                    "  $byParent[$key] += $row "
                    "} "
                    "$queue = New-Object System.Collections.Generic.Queue[object]; "
                    "$queue.Enqueue($rootPid); "
                    "$seen = New-Object System.Collections.Generic.HashSet[int]; "
                    "$targets = @(); "
                    "while ($queue.Count -gt 0) { "
                    "  $parent = $queue.Dequeue(); "
                    "  foreach ($child in ($byParent[[string]$parent] | ForEach-Object { $_ })) { "
                    "    if ($seen.Add([int]$child.ProcessId)) { "
                    "      $queue.Enqueue([int]$child.ProcessId); "
                    "      $targets += $child "
                    "    } "
                    "  } "
                    "} "
                    "$targets | ConvertTo-Json -Compress"
                ),
            ],
            check=False,
            capture_output=True,
            text=True,
            env={**os.environ, "LO2CIN4BT_CANCEL_ROOT_PID": str(os.getpid())},
        )
        if query.returncode != 0:
            return
        payload = str(query.stdout or "").strip()
        if not payload:
            return
        rows = json.loads(payload)
        if isinstance(rows, dict):
            rows = [rows]
        for row in rows:
            name = str((row or {}).get("Name") or "").strip()
            pid = int((row or {}).get("ProcessId") or 0)
            if pid <= 0 or name not in _KNOWN_RUST_SERVER_NAMES:
                continue
            subprocess.run(
                ["taskkill", "/PID", str(pid), "/T", "/F"],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
    except Exception:
        return


def cancel_active_rust_work() -> None:
    """Best-effort stop for long-running Rust server workloads."""

    _ENGINE_SERVICE_CLIENT.cancel_all(timeout=1)
    for process in _tracked_engine_processes():
        _kill_process_tree(process)
    _ENGINE_SERVICE_CLIENT.close()
    _kill_orphaned_rust_descendants()


atexit.register(_close_engine_service)


def _spawn_engine_service_process() -> subprocess.Popen[str]:
    command = _rust_bin_command(_ENGINE_SERVICE_BIN, "engine_service_cli")
    options: Dict[str, Any] = {
        "cwd": _CRATE_DIR,
        "stdin": subprocess.PIPE,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
        "encoding": "utf-8",
        "bufsize": 1,
    }
    if os.name == "nt":
        options["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        options["start_new_session"] = True
    return subprocess.Popen(command, **options)


_ENGINE_SERVICE_CLIENT = EngineServiceClient(
    _spawn_engine_service_process,
    availability_check=rust_core_available,
    readiness_timeout=_positive_int_env("LO2CIN4BT_RUST_STARTUP_TIMEOUT_SECONDS", 600),
)


def _run_engine_service_operation(
    operation: str,
    payload: Dict[str, Any],
    *,
    timeout: int,
    max_payload_bytes: int | None = None,
    progress_callback: Any | None = None,
) -> Dict[str, Any]:
    kwargs: Dict[str, Any] = {
        "timeout": timeout,
        "max_payload_bytes": max_payload_bytes,
    }
    if progress_callback is not None:
        kwargs["progress_callback"] = progress_callback
    return _ENGINE_SERVICE_CLIENT.execute(
        operation,
        payload,
        **kwargs,
    )


def run_accounting_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust accounting through the unified engine service."""

    return _run_engine_service_operation("accounting", payload, timeout=timeout)


def run_timeline_accounting_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust timeline accounting through the unified engine service."""

    return _run_engine_service_operation(
        "timeline_accounting", payload, timeout=timeout
    )


def run_signal_timeline_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust single-asset signal timeline producer and accounting."""

    return _run_engine_service_operation("signal_timeline", payload, timeout=timeout)


def run_signal_timeline_batch_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust batch producer for single-asset signal timelines."""

    return _run_engine_service_operation(
        "signal_timeline_batch", payload, timeout=timeout
    )


def run_calendar_same_session_batch_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust batch producer for single-asset calendar same-session timelines."""

    return _run_engine_service_operation(
        "calendar_same_session_batch", payload, timeout=timeout
    )


def run_calendar_overlay_batch_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust batch producer for multi-asset calendar overlay timelines."""

    return _run_engine_service_operation(
        "calendar_overlay_batch", payload, timeout=timeout
    )


def run_reset_timer_batch_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust batch producer for reset-timer timeline matrices."""

    return _run_engine_service_operation("reset_timer_batch", payload, timeout=timeout)


def run_metrics_batch_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust batch equity metrics through the JSON CLI."""

    return _run_engine_service_operation("metrics_batch", payload, timeout=timeout)


def run_metrics_parquet_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust parquet reader + metrics kernel through the JSON CLI."""

    return _run_engine_service_operation("metrics_parquet", payload, timeout=timeout)


def run_metrics_parquet_files_via_cli(
    payload: Dict[str, Any], *, timeout: int = 60
) -> Dict[str, Any]:
    """Publish the same native metrics as files, with a bounded identity reply."""
    return _run_engine_service_operation("metrics_parquet_files", payload, timeout=timeout)


def run_strategy_composition_files(
    payload: Dict[str, Any], *, progress_callback: Any | None = None
) -> Dict[str, Any]:
    """Saved-file composition on the shared service; no full arrays or time cap."""
    import uuid

    request_id = "composition-" + uuid.uuid4().hex
    callback_error: BaseException | None = None

    def progress(event: Dict[str, Any]) -> None:
        nonlocal callback_error
        if callback_error is not None or progress_callback is None:
            return
        try:
            progress_callback(event)
        except BaseException as exc:
            callback_error = exc
            # Keep the queue occupied until this request reaches a terminal
            # response. Do not release source pins while Rust is still reading.
            if not _ENGINE_SERVICE_CLIENT.cancel_request(request_id):
                _ENGINE_SERVICE_CLIENT.close()
                raise

    try:
        result = _ENGINE_SERVICE_CLIENT.execute(
            "strategy_composition_files", payload, timeout=None,
            request_id=request_id, max_payload_bytes=128 * 1024,
            progress_callback=progress,
        )
    except BaseException:
        if callback_error is not None:
            raise callback_error
        raise
    if callback_error is not None:
        raise callback_error
    return result


def run_strategy_composition_analysis_files(
    payload: Dict[str, Any], *, progress_callback: Any | None = None
) -> Dict[str, Any]:
    """Run the explicit v2 saved-analysis operation when the engine advertises it."""
    if not _ENGINE_SERVICE_BIN.is_file() or _rust_source_newer_than(_ENGINE_SERVICE_BIN):
        raise EngineServiceError(
            "composition_analysis_engine_unavailable",
            "The v2 composition analysis engine requires a current prebuilt binary",
            retryable=False,
        )
    operation = "strategy_composition_benchmark_files" if "benchmark" in payload else "strategy_composition_analysis_files"
    capabilities = _ENGINE_SERVICE_CLIENT.request("capabilities", {}, timeout=5)
    operations = capabilities.get("operations", []) if isinstance(capabilities, dict) else []
    if operation not in operations:
        raise EngineServiceError(
            "composition_analysis_engine_unavailable",
            f"The active Rust engine does not advertise {operation}",
            retryable=False,
        )
    import uuid

    request_id = "composition-analysis-" + uuid.uuid4().hex
    callback_error: BaseException | None = None

    def progress(event: Dict[str, Any]) -> None:
        nonlocal callback_error
        if callback_error is not None or progress_callback is None:
            return
        try:
            progress_callback(event)
        except BaseException as exc:
            callback_error = exc
            if not _ENGINE_SERVICE_CLIENT.cancel_request(request_id):
                _ENGINE_SERVICE_CLIENT.close()
                raise

    try:
        result = _ENGINE_SERVICE_CLIENT.execute(
            operation,
            payload,
            timeout=None,
            request_id=request_id,
            max_payload_bytes=128 * 1024,
            progress_callback=progress,
        )
    except BaseException:
        if callback_error is not None:
            raise callback_error
        raise
    if callback_error is not None:
        raise callback_error
    return result


def run_metrics_parquet_preflight_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run the lightweight Rust metrics compatibility preflight."""

    return _run_engine_service_operation(
        "metrics_parquet_preflight", payload, timeout=timeout
    )


PLOT_TRANSPORT_POINT_LIMIT = 16_384


def run_perpetual_trade_report_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Project caller-verified saved cycles through the sole Rust report operation."""
    return _run_engine_service_operation("perpetual_trade_report", payload, timeout=timeout)


def run_perpetual_equity_report_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Project caller-verified full valuations through the Rust equity operation."""
    return _run_engine_service_operation("perpetual_equity_report", payload, timeout=timeout)


def run_cash_analysis_via_cli(payload: Dict[str, Any], *, timeout: int = 30) -> Dict[str, Any]:
    """Cash-named wrappers over the same pure Rust account/cycle report functions."""
    return _run_engine_service_operation("cash_analysis", payload, timeout=timeout)


def run_market_price_reference_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Project verified independent references; no tradable benchmark replay."""
    # The adapter bounds each source at 200k rows; preserve the existing
    # Rust server's 64 MiB hard ceiling, including UTF-8 envelope overhead.
    return _run_engine_service_operation(
        "market_price_reference", payload, timeout=timeout,
        max_payload_bytes=64 * 1024 * 1024,
    )


def run_cash_price_source_via_cli(payload: Dict[str, Any], *, timeout: int = 30) -> Dict[str, Any]:
    """Read-only display source using the runtime's native stock restoration."""
    return _run_engine_service_operation("cash_price_source", payload, timeout=timeout)


def run_plot_bundle_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Project validated result/metrics arrays into PlotBundle.v1 in Rust."""

    series = payload.get("series")
    if (not isinstance(series, list) or not series
            or any(not isinstance(item, dict)
                   or not isinstance(item.get("x"), list)
                   or not isinstance(item.get("y"), list)
                   or not item["x"] or len(item["x"]) != len(item["y"])
                   for item in series)
            or sum(len(item["x"]) for item in series) <= PLOT_TRANSPORT_POINT_LIMIT):
        return _run_engine_service_operation("plot_bundle", payload, timeout=timeout)

    # Keep every original point. Rust validates bounded packets; this layer
    # only joins its unchanged projection, never computes financial values.
    expected_header = {
        "schema_version": "plot_bundle.v1",
        "contract_id": "lo2cin4bt.plot_bundle.v1",
        **{key: payload.get(key) for key in (
            "run_id", "chart_type", "title", "source_hashes",
            "artifact_source_refs", "generated_at",
        )},
        "axes": {"x": payload.get("x_axis"), "y": payload.get("y_axis")},
    }
    projected_series = []
    for item in series:
        expected_identity = {key: value for key, value in item.items()
                             if key not in {"x", "y"}}
        if expected_identity.get("reference_id") is None:
            expected_identity.pop("reference_id", None)
        expected_identity["annotations"] = []
        merged = {**expected_identity, "x": [], "y": []}
        for start in range(0, len(item["x"]), PLOT_TRANSPORT_POINT_LIMIT):
            chunk = {**item,
                     "x": item["x"][start:start + PLOT_TRANSPORT_POINT_LIMIT],
                     "y": item["y"][start:start + PLOT_TRANSPORT_POINT_LIMIT]}
            if any(isinstance(value, (int, float)) and not math.isfinite(value)
                   for value in chunk["y"]):
                raise ValueError("plot transport packet requires finite values")
            projected = _run_engine_service_operation(
                "plot_bundle", {**payload, "series": [chunk]}, timeout=timeout,
            )
            if (not isinstance(projected, dict)
                    or {key: value for key, value in projected.items()
                        if key not in {"series", "legend"}} != expected_header
                    or projected.get("legend") != [item["label"]]
                    or not isinstance(projected.get("series"), list)
                    or len(projected["series"]) != 1):
                raise ValueError("plot transport packet header differs")
            actual = projected["series"][0]
            if (not isinstance(actual, dict)
                    or {key: value for key, value in actual.items()
                        if key not in {"x", "y"}} != expected_identity
                    or actual.get("x") != chunk["x"]
                    or actual.get("y") != chunk["y"]):
                raise ValueError("plot transport packet identity or values differ")
            merged["x"].extend(actual["x"])
            merged["y"].extend(actual["y"])
        projected_series.append(merged)
    return {**expected_header, "series": projected_series,
            "legend": [item["label"] for item in projected_series]}


def run_backtest_detail_bundle_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Project raw result columns into BacktestDetailBundle.v1 in Rust."""

    return _run_engine_service_operation(
        "backtest_detail_bundle", payload, timeout=timeout
    )


_MDB_V3_REPLAY_GATE = threading.BoundedSemaphore(2)


def run_market_data_bundle_v3_replay_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Separately bound read-only admission and native work; preserve verification."""
    if not _MDB_V3_REPLAY_GATE.acquire(timeout=timeout):
        raise subprocess.TimeoutExpired('market_data_bundle_v3_replay admission', timeout)
    try:
        # Queue time must not consume the original native execution allowance.
        # Exact-busy retries still share this one post-admission deadline.
        deadline = time.monotonic() + timeout
        while True:
            remaining = deadline-time.monotonic()
            if remaining <= 0:
                raise subprocess.TimeoutExpired('market_data_bundle_v3_replay', timeout)
            try:
                return _run_engine_service_operation(
                    'market_data_bundle_v3_replay', payload, timeout=remaining,
                    max_payload_bytes=8 * 1024 * 1024,
                )
            except EngineServiceError as exc:
                if (exc.code != 'resource_budget_exceeded'
                    or exc.message != 'MarketDataBundle v3 concurrency/scratch ceiling reached'):
                    raise
                remaining = deadline-time.monotonic()
                if remaining <= 0:
                    raise
                time.sleep(min(0.1,remaining))
    finally:
        _MDB_V3_REPLAY_GATE.release()


def run_market_data_bundle_v3_coverage_probe_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Build pure sealed per-stream coverage facts through the Rust runtime."""

    return _run_engine_service_operation(
        "market_data_bundle_v3_coverage_probe",
        payload,
        timeout=timeout,
        max_payload_bytes=8 * 1024 * 1024,
    )


def run_csv_market_data_ingress_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30, metadata_observer: Any | None = None,
    progress_callback: Any | None = None,
) -> Dict[str, Any]:
    """Decode one explicit CSV ingress request through the Rust connector."""

    try:
        _ = metadata_observer
        service_payload = dict(payload)
        service_payload.pop("ownership_capability", None)
        return _run_engine_service_operation(
            "csv_market_data_ingress",
            service_payload,
            timeout=timeout,
            max_payload_bytes=8 * 1024 * 1024,
            progress_callback=progress_callback,
        )
    except EngineServiceError as exc:
        typed = _typed_market_data_service_error(exc)
        if typed is exc:
            raise
        raise typed from exc


def run_parquet_market_data_ingress_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30, metadata_observer: Any | None = None,
    progress_callback: Any | None = None,
) -> Dict[str, Any]:
    """Decode one explicit Parquet ingress request through the Rust connector."""

    try:
        _ = metadata_observer
        service_payload = dict(payload)
        service_payload.pop("ownership_capability", None)
        return _run_engine_service_operation(
            "parquet_market_data_ingress",
            service_payload,
            timeout=timeout,
            max_payload_bytes=8 * 1024 * 1024,
            progress_callback=progress_callback,
        )
    except EngineServiceError as exc:
        typed = _typed_market_data_service_error(exc)
        if typed is exc:
            raise
        raise typed from exc


def run_python_connector_ingress_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30, progress_callback: Any | None = None
) -> Dict[str, Any]:
    """Validate and seal one untrusted Python Arrow transport in Rust."""

    try:
        return _run_engine_service_operation(
            "python_connector_ingress",
            payload,
            timeout=timeout,
            max_payload_bytes=8 * 1024 * 1024,
            progress_callback=progress_callback,
        )
    except EngineServiceError as exc:
        typed = _typed_market_data_service_error(exc)
        if typed is exc:
            raise
        raise typed from exc


def run_binance_market_data_ingress_via_cli(
    payload: Dict[str, Any], *, timeout: int = 120, progress_callback: Any | None = None
) -> Dict[str, Any]:
    """Run the single certified Binance Rust network connector."""

    try:
        return _run_engine_service_operation(
            "binance_market_data_ingress",
            payload,
            timeout=timeout,
            max_payload_bytes=8 * 1024 * 1024,
            progress_callback=progress_callback,
        )
    except EngineServiceError as exc:
        typed = _typed_market_data_service_error(exc)
        if typed is exc:
            raise
        raise typed from exc


def run_coinbase_market_data_ingress_via_cli(
    payload: Dict[str, Any], *, timeout: int = 120, progress_callback: Any | None = None
) -> Dict[str, Any]:
    """Run the single certified Coinbase Rust network connector."""

    try:
        return _run_engine_service_operation(
            "coinbase_market_data_ingress",
            payload,
            timeout=timeout,
            max_payload_bytes=8 * 1024 * 1024,
            progress_callback=progress_callback,
        )
    except EngineServiceError as exc:
        typed = _typed_market_data_service_error(exc)
        if typed is exc:
            raise
        raise typed from exc


def run_market_data_ingress_timeline_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Materialize execution time semantics through the Phase 1 Rust kernel."""

    try:
        return _run_engine_service_operation(
            "market_data_ingress_timeline",
            payload,
            timeout=timeout,
            max_payload_bytes=8 * 1024 * 1024,
        )
    except EngineServiceError as exc:
        typed = _typed_market_data_service_error(exc)
        if typed is exc:
            raise
        raise typed from exc


def run_reference_ingress_validate_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Validate one reference ingress artifact in the shared Rust kernel."""

    try:
        return _run_engine_service_operation(
            "reference_ingress_validate",
            payload,
            timeout=timeout,
            max_payload_bytes=8 * 1024 * 1024,
        )
    except EngineServiceError as exc:
        typed = _typed_market_data_service_error(exc)
        if typed is exc:
            raise
        raise typed from exc


def _typed_market_data_service_error(exc: EngineServiceError) -> EngineServiceError:
    if exc.code != "operation_failed":
        return exc
    raw_code, separator, raw_message = exc.message.partition(": ")
    if (
        not separator
        and exc.message
        and all(character.isalnum() or character == "_" for character in exc.message)
        and (
            exc.message.startswith("csv_")
            or exc.message.startswith("parquet_")
            or exc.message.startswith("python_connector_")
            or exc.message.startswith("market_data_")
            or exc.message.startswith("reference_ingress_")
            or exc.message.startswith("session_window_")
        )
    ):
        return EngineServiceError(
            exc.message,
            exc.message,
            retryable=exc.retryable,
        )
    if separator and (
        raw_code.startswith("csv_")
        or raw_code.startswith("parquet_")
        or raw_code.startswith("python_connector_")
        or raw_code.startswith("market_data_")
        or raw_code.startswith("reference_ingress_")
        or raw_code.startswith("session_window_")
    ):
        return EngineServiceError(
            raw_code,
            raw_message,
            retryable=exc.retryable,
        )
    return exc


def run_market_data_bundle_v3_seal_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Atomically seal canonical Arrow ingress through the Rust data kernel."""

    return _run_engine_service_operation(
        "market_data_bundle_v3_seal",
        payload,
        timeout=timeout,
        max_payload_bytes=8 * 1024 * 1024,
    )


def run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
    payload: Dict[str, Any],
    *,
    draft_manifest: Dict[str, Any] | None = None,
    output_root: Path | str | None = None,
    batch_rows: int = 8_192,
    timeout: int = 120,
) -> Dict[str, Any]:
    """Seal descriptor-bound raw ingress in one Rust-owned transaction."""

    if draft_manifest is None or output_root is None:
        raise ValueError("atomic ingress seal requires draft_manifest and output_root")

    output = Path(output_root).resolve()
    output.mkdir(parents=True, exist_ok=True)
    operation_payload = {
        "request": payload,
        "draft_manifest": draft_manifest,
        "output_root": str(output),
        "batch_rows": batch_rows,
    }

    return _run_engine_service_operation(
        "market_data_bundle_v3_atomic_ingress_seal",
        operation_payload,
        timeout=atomic_seal_timeout(payload, timeout),
        max_payload_bytes=8 * 1024 * 1024,
    )


def run_rank_selection_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust multi-asset rank selection producer through the JSON CLI."""

    return _run_engine_service_operation("rank_selection", payload, timeout=timeout)


def run_daily_rank_accounting_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust combined daily-rank selection and accounting through the JSON CLI."""

    return _run_engine_service_operation(
        "daily_rank_accounting", payload, timeout=timeout
    )


def run_daily_rank_batch_via_cli(
    payload: Dict[str, Any], *, timeout: int = 30
) -> Dict[str, Any]:
    """Run Rust daily-rank matrix producer/accounting through the JSON CLI."""

    return _run_engine_service_operation("daily_rank_batch", payload, timeout=timeout)


def run_perpetual_benchmark_report_via_cli(payload, *, timeout=30):
    """Pure comparison of verified saved accounts; no replay."""
    return _run_engine_service_operation("perpetual_benchmark_report", payload, timeout=timeout)


def project_saved_composition(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Analyze verified saved tables with the existing native service."""
    return _ENGINE_SERVICE_CLIENT.execute("strategy_composition_saved_projection", payload, timeout=None, max_payload_bytes=128 * 1024)
