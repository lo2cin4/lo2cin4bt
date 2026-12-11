"""Exercise the built Rust gateway against the repository's Python API."""

import base64
import hashlib
import http.client
import http.server
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from statistics import median
from threading import Thread
from unittest.mock import patch
from urllib.parse import quote, urlencode, urljoin

import psutil
import pytest

from tests.test_composition_benchmark_import import mock_ingress as mock_ingress

REPO_ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"
HEALTH = "/api/app/health"
FOCUS = "/api/app/ui/focus"
COPILOT_CONFIG = "/api/app/copilot/config"
WINDOWS_TARGET = "x86_64-pc-windows-msvc"
# FastAPI decodes this path to its health endpoint. The gateway sees a distinct
# path and forwards it, giving parity tests a read-only worker wake request.
WORKER_HEALTH = "/api/app/%68ealth"


@dataclass(frozen=True)
class Gateway:
    port: int
    worker_port: int
    health_status: int
    health_body: bytes
    health_seconds: float
    log: Path
    pid: int
    boot_seconds: float


def _python_children(pid: int) -> list[psutil.Process]:
    children = []
    for process in psutil.Process(pid).children(recursive=True):
        try:
            if process.name().lower().startswith("python"):
                children.append(process)
        except psutil.NoSuchProcess:
            continue
    return children


def _node_children(pid: int) -> list[psutil.Process]:
    children = []
    for process in psutil.Process(pid).children(recursive=True):
        try:
            if process.name().lower() in {"node", "node.exe"}:
                children.append(process)
        except psutil.NoSuchProcess:
            continue
    return children


def _desktop_binary() -> Path:
    default_target = REPO_ROOT.parent / ".cache" / "tauri-target"
    targets = [default_target]
    if target_dir := os.environ.get("CARGO_TARGET_DIR"):
        targets.insert(0, Path(target_dir))
    for target in targets:
        candidates = [
            target / profile / "lo2cin4bt-desktop.exe"
            for profile in (Path("release"), Path(WINDOWS_TARGET) / "release")
        ]
        # Cargo can link a new image even when Windows has the top-level
        # release executable open in a running desktop session.
        candidates.extend(path.parent / "deps" / "lo2cin4bt_desktop.exe" for path in candidates[:])
        binaries = [candidate for candidate in candidates if candidate.is_file()]
        if binaries:
            return max(binaries, key=lambda path: path.stat().st_mtime_ns).resolve()
    return pytest.skip("Build lo2cin4bt-desktop.exe to run gateway parity tests")


def _ephemeral_ports() -> tuple[int, int]:
    while True:
        with socket.socket() as gateway, socket.socket() as worker:
            gateway.bind((HOST, 0))
            worker.bind((HOST, 0))
            ports = gateway.getsockname()[1], worker.getsockname()[1]
            if not {2424, 2425}.intersection(ports):
                return ports


def _request(
    port: int,
    path: str,
    *,
    method: str = "GET",
    payload: Mapping[str, object] | bytes | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 60,
    response_headers: dict[str, str] | None = None,
) -> tuple[int, str, bytes]:
    connection = http.client.HTTPConnection(HOST, port, timeout=timeout)
    try:
        request_headers = dict(headers or {})
        if payload is not None:
            request_headers["Content-Type"] = "application/json"
        connection.request(
            method,
            path,
            json.dumps(payload) if isinstance(payload, Mapping) else payload,
            headers=request_headers,
        )
        with connection.getresponse() as response:
            if response_headers is not None:
                response_headers.update((key.lower(), value) for key, value in response.getheaders())
            return (
                response.status,
                response.getheader("Content-Type", ""),
                response.read(),
            )
    finally:
        connection.close()


def _cold_health(
    process: subprocess.Popen[bytes], port: int, worker_port: int, log: Path, launched: float,
) -> Gateway:
    deadline = time.monotonic() + 15
    while process.poll() is None and time.monotonic() < deadline:
        connection = http.client.HTTPConnection(HOST, port, timeout=0.05)
        started = time.perf_counter()
        try:
            try:
                connection.connect()
            except (ConnectionRefusedError, TimeoutError):
                time.sleep(0.01)
                continue
            assert connection.sock is not None
            connection.sock.settimeout(5)
            connection.request("GET", HEALTH)
            with connection.getresponse() as response:
                body = response.read()
                return Gateway(
                    port, worker_port, response.status, body, time.perf_counter() - started, log,
                    process.pid, time.perf_counter() - launched,
                )
        finally:
            connection.close()
    raise AssertionError(
        f"Gateway did not listen on port {port} (exit={process.poll()})\n"
        + log.read_text(encoding="utf-8", errors="replace")
    )


def _stop_gateway(process: subprocess.Popen[bytes], ports: tuple[int, ...]) -> None:
    if sys.platform == "win32":
        # Closing the Rust process also closes its kill-on-close worker job.
        if process.poll() is None:
            process.terminate()
    else:
        # The new process group includes the worker and its descendants.
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    process.wait(timeout=10)
    for port in ports:
        deadline = time.monotonic() + 5
        while True:
            with socket.socket() as probe:
                probe.settimeout(0.1)
                if probe.connect_ex((HOST, port)) != 0:
                    break
            assert time.monotonic() < deadline, f"Port {port} is still listening"
            time.sleep(0.05)


@contextmanager
def _start_gateway(
    ports: tuple[int, int],
    directory: Path,
    *,
    worker_blocked: bool = False,
    repo_root: Path = REPO_ROOT,
    detached: bool = False,
    binary: Path | None = None,
    no_script_runtimes: bool = False,
    discover_root: bool = False,
) -> Iterator[Gateway]:
    port, worker_port = ports
    env = {
        **os.environ,
        "LO2CIN4BT_HOST": HOST,
        "LO2CIN4BT_PORT": str(port),
        "LO2CIN4BT_PYTHON_PORT": str(worker_port),
        "LO2CIN4BT_REPO_ROOT": str(repo_root),
        "LO2CIN4BT_COPILOT_CONFIG_DIR": str(directory / "copilot"),
        "CARGO_NET_OFFLINE": "true",
    }
    env.pop("LO2CIN4BT_PYTHON_WORKER_MODE", None)
    if discover_root:
        env.pop("LO2CIN4BT_REPO_ROOT", None)
    if no_script_runtimes:
        env["PATH"] = os.pathsep.join(
            folder for folder in env["PATH"].split(os.pathsep)
            if folder and not any(
                (Path(folder.strip('"')) / name).is_file()
                for name in ("node", "node.exe", "python", "python.exe", "python3.exe", "py.exe")
            )
        )
        assert shutil.which("node", path=env["PATH"]) is None
        assert shutil.which("python", path=env["PATH"]) is None
    log = directory / "gateway.log"
    directory.mkdir(parents=True, exist_ok=True)
    with log.open("wb") as output:
        executable = binary or _desktop_binary()
        launched = time.perf_counter()
        process = subprocess.Popen(
            [executable, "--headless"],
            cwd=repo_root if binary and not discover_root else REPO_ROOT,
            env=env,
            stdin=None if detached else subprocess.DEVNULL,
            stdout=None if detached else output,
            stderr=None if detached else subprocess.STDOUT,
            start_new_session=os.name != "nt",
            creationflags=(
                subprocess.DETACHED_PROCESS | subprocess.CREATE_NO_WINDOW
                if detached
                else subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            ),
        )
        try:
            yield _cold_health(process, port, worker_port, log, launched)
        finally:
            _stop_gateway(process, (port,) if worker_blocked else ports)


@pytest.fixture(scope="module")
def gateway(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Gateway]:
    with _start_gateway(_ephemeral_ports(), tmp_path_factory.mktemp("rust-gateway")) as app:
        yield app


@pytest.fixture
def gateway_without_python(tmp_path: Path) -> Iterator[Gateway]:
    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path, worker_blocked=True) as app:
            assert json.loads(app.health_body)["python_worker_ready"] is False
            yield app


def test_cold_copilot_config_without_python(tmp_path: Path) -> None:
    # Reserve the worker port for the lifetime of this app, forcing the
    # supervisor to keep readiness false without launching a Python process.
    port, worker_port = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, worker_port))
        blocked_worker.listen()
        with _start_gateway((port, worker_port), tmp_path, worker_blocked=True) as app:
            assert json.loads(app.health_body)["python_worker_ready"] is False
            started = time.perf_counter()
            status, _, body = _request(app.port, COPILOT_CONFIG, timeout=1)
            elapsed = time.perf_counter() - started
            assert status == 200, body
            assert elapsed < 0.1, f"Cold Copilot config took {elapsed * 1000:.1f} ms"
            print(f"Cold Copilot config took {elapsed * 1000:.1f} ms")

            from app.copilot.providers import PROVIDER_PRESETS

            config = json.loads(body)
            preset_ids = ["openai", "anthropic", "gemini", "openrouter", "deepseek", "ollama", "custom"]
            assert [preset["id"] for preset in config["presets"]] == preset_ids
            assert config["presets"] == [preset.to_dict() for preset in PROVIDER_PRESETS]
            assert config["has_api_key"] is False
            assert config["api_key_preview"] is None
            assert config["key_status_by_provider"] == dict.fromkeys(preset_ids, False)
            assert config["provider_id"] == "openai"
            assert config["model"] == ""

            status, _, body = _request(
                app.port, COPILOT_CONFIG, method="PUT",
                payload={"provider_id": "openai", "model": "manual-model"},
            )
            assert status == 200 and json.loads(body)["model"] == "manual-model", body
            status, _, body = _request(
                app.port, COPILOT_CONFIG, method="PUT", payload={"provider_id": "ollama"}
            )
            assert status == 200, body
            updated = json.loads(body)
            assert updated["provider_id"] == "ollama"
            assert updated["base_url"] == "http://127.0.0.1:11434/v1"
            assert updated["model"] == ""
            assert updated["has_api_key"] is False
            assert updated["requires_api_key"] is False
            status, _, body = _request(
                app.port,
                COPILOT_CONFIG,
                method="PUT",
                payload={"provider_id": "ollama", "base_url": "file:///etc/passwd"},
            )
            assert status == 400, body
            assert json.loads(body)["error"]["code"] == "invalid_request"
            assert json.loads(_request(app.port, COPILOT_CONFIG)[2]) == updated
            assert json.loads((tmp_path / "copilot" / "copilot-config.json").read_bytes())[
                "provider_id"
            ] == "ollama"

            if sys.platform == "win32":
                from app.copilot.secret_store import CopilotSecretStore

                store = CopilotSecretStore(tmp_path / "copilot")
                key = "python-parity-secret-token"
                try:
                    store.set_api_key("openai", key)
                except OSError as exc:
                    if str(exc) != "Windows DPAPI CryptProtectData failed":
                        raise
                    # Some restricted Windows accounts have no DPAPI profile.
                    # Verify compatibility with the portable Python file scheme.
                    can_protect = False
                    (store.config_dir / "copilot-secrets.json").write_text(
                        json.dumps({
                            "openai": {
                                "scheme": "file_0600_b64_v1",
                                "ciphertext": base64.b64encode(key.encode()).decode(),
                            }
                        }),
                        encoding="utf-8",
                    )
                else:
                    can_protect = True
                status, _, body = _request(
                    app.port, COPILOT_CONFIG, method="PUT", payload={"provider_id": "openai"}
                )
                assert status == 200, body
                assert json.loads(body)["api_key_preview"] == "pyth…oken"
                assert b"python-parity-secret-token" not in body
                if can_protect:
                    status, _, body = _request(
                        app.port,
                        COPILOT_CONFIG,
                        method="PUT",
                        payload={"provider_id": "openai", "api_key": "rust-parity-secret-token"},
                    )
                    assert status == 200, body
                    assert store.get_api_key("openai") == "rust-parity-secret-token"
                    assert b"rust-parity-secret-token" not in body


def test_cold_health(gateway: Gateway) -> None:
    assert gateway.health_status == 200, gateway.health_body
    assert json.loads(gateway.health_body)["gateway"] == "rust_in_process_v1"
    assert gateway.health_seconds < 0.2, (
        f"First health response took {gateway.health_seconds * 1000:.1f} ms"
    )


def test_cold_live_status_and_command_center_without_python(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    root.mkdir()
    (root / "main.py").touch()
    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path, worker_blocked=True, repo_root=root) as app:
            health = json.loads(app.health_body)
            assert health["python_worker_ready"] is False
            for route in ("live-status", "command-center"):
                headers: dict[str, str] = {}
                started = time.perf_counter()
                status, _, body = _request(
                    app.port, f"/api/app/{route}", timeout=2, response_headers=headers
                )
                elapsed = time.perf_counter() - started
                print(f"{route} with Python blocked: {elapsed * 1000:.2f} ms")
                assert elapsed < 0.05
                assert status == 200, body
                assert headers[READ_SIDE_HEADER] == "native"
                payload = json.loads(body)
                assert payload["server_session_id"] == health["server_session_id"]
                assert payload["active_batches"] == []
                assert payload["resource_snapshot"]["active_batch_count"] == 0


def test_static_assets_and_traversal(gateway: Gateway) -> None:
    port = gateway.port
    status, content_type, html = _request(port, "/")
    assert status == 200
    assert content_type.startswith("text/html")
    assert b"<!doctype html>" in html.lower()
    dist = REPO_ROOT / "plotter" / "web" / "dist"
    assert not list(dist.rglob("*.ttf")), "Frontend distribution contains TTF fonts"

    stylesheets = re.findall(rb'<link\b[^>]*\bhref="([^"]+\.css)"', html)
    assert stylesheets, "No stylesheet in the frontend HTML"
    fonts = set()
    for stylesheet in stylesheets:
        stylesheet_path = urljoin("/", stylesheet.decode())
        status, _, css = _request(port, stylesheet_path)
        assert status == 200, stylesheet_path
        assert b".ttf" not in css.lower()
        for font in re.findall(rb'url\(["\']?([^"\'()]+\.woff2)["\']?\)', css):
            fonts.add(urljoin(stylesheet_path, font.decode()))
    assert fonts, "No local WOFF2 fonts in the frontend stylesheets"
    for font_path in sorted(fonts):
        status, content_type, body = _request(port, font_path)
        assert status == 200, font_path
        assert content_type == "font/woff2"
        assert body.startswith(b"wOF2")
        assert _request(port, font_path.removesuffix(".woff2") + ".ttf")[0] == 404
    assert _request(port, "/../main.py")[0] in {400, 403, 404}


def test_focus_security_and_state(gateway: Gateway) -> None:
    port = gateway.port
    payload = {"path": "/metrics", "search": {"runId": "gateway-parity"}}
    assert _request(port, HEALTH, headers={"Host": "evil.example"})[0] == 421
    assert (
        _request(
            port,
            FOCUS,
            method="POST",
            payload=payload,
            headers={"Origin": "http://evil.example"},
        )[0]
        == 403
    )

    status, _, body = _request(port, FOCUS)
    assert status == 200
    assert json.loads(body) == {"seq": 0, "latest": None}
    origin = {"Origin": f"http://{HOST}:{port}"}
    status, _, body = _request(
        port, FOCUS, method="POST", payload=payload, headers=origin
    )
    assert status == 200, body
    event = json.loads(body)
    assert event["path"] == payload["path"]
    assert event["search"] == payload["search"]
    assert (
        _request(
            port,
            FOCUS,
            method="POST",
            payload={"path": "/invalid"},
            headers=origin,
        )[0]
        == 400
    )
    status, _, body = _request(port, FOCUS)
    assert status == 200
    assert json.loads(body) == {"seq": 1, "latest": event}

    status, _, body = _request(
        port,
        FOCUS,
        method="POST",
        payload={"route": "/metrics", "search": {"run_id": "offline-run"}},
        headers=origin,
    )
    assert status == 200, body
    event = json.loads(body)
    assert event["path"] == "/metrics"
    assert event["search"] == {"runId": "offline-run"}


def _wait_for_worker(gateway: Gateway) -> None:
    status, _, body = _request(gateway.port, HEALTH, timeout=5)
    assert status == 200, body
    if not json.loads(body)["python_worker_ready"]:
        status, _, body = _request(gateway.port, WORKER_HEALTH, timeout=30)
        assert status == 200, (body, gateway.log.read_text(encoding="utf-8", errors="replace"))


def test_run_lists_and_config_catalog_match_python(gateway: Gateway) -> None:
    from app.api.service import AppAPIService

    _wait_for_worker(gateway)

    # The reference reads the same workspace. Only the worker needs to prewarm
    # an engine subprocess, which is owned by the gateway's worker lifecycle.
    with patch.object(AppAPIService, "_prewarm_rust_batch_services", return_value={}):
        service = AppAPIService(REPO_ROOT)
    for path, read in (
        ("/api/app/run-center/configs", service.run_center_configs),
        ("/api/app/metrics/runs", service.metrics_runs),
        ("/api/app/wfa/runs", service.wfa_runs),
        ("/api/app/statanalyser/runs", service.stat_runs),
    ):
        status, content_type, body = _request(gateway.port, path)
        assert status == 200, (path, body[:500])
        assert content_type.startswith("application/json"), path
        assert json.loads(body) == read(), path


REAL_RUN_ID = "20261208_10c18341654a"
READ_SIDE_HEADER = "x-lo2cin4bt-read-side"
COMPOSITION_CATALOG = "/api/app/compositions/catalog"
REAL_COMPOSITIONS = [
    ("20261207_5f8cb480c998", "composition_equity"),
    ("20261111_2c45c78d241e", "composition_analysis_equity"),
]


def _assert_live_read_parity(
    gateway: Gateway, path: str, *, native: bool | None, expected_status: int = 200
) -> None:
    headers: dict[str, str] = {}
    status, content_type, body = _request(gateway.port, path, response_headers=headers)
    worker_status, worker_type, worker_body = _request(gateway.worker_port, path)
    assert (status, content_type) == (worker_status, worker_type), path
    assert status == expected_status, (path, worker_body[:500])
    # JSON booleans compare equal to integers in Python. Re-encode decoded
    # documents to also check types and signed zero.
    assert json.dumps(json.loads(body), sort_keys=True) == json.dumps(
        json.loads(worker_body), sort_keys=True
    ), path
    if native is not None:
        assert (headers.get(READ_SIDE_HEADER) == "native") == native, path


@pytest.mark.skipif(sys.platform != "win32", reason="Windows detached process flags")
def test_detached_console_real_workspace(tmp_path: Path) -> None:
    assert (REPO_ROOT / ".venv/Scripts/python.exe").is_file()
    with _start_gateway(_ephemeral_ports(), tmp_path, detached=True) as gateway:
        cold = json.loads(gateway.health_body)
        assert cold["python_worker_ready"] is False
        assert _request(gateway.port, COPILOT_CONFIG)[0] == 200
        idle_until = time.monotonic() + 0.25
        while time.monotonic() < idle_until:
            assert not _python_children(gateway.pid)
            assert json.loads(_request(gateway.port, HEALTH)[2]) == cold
            time.sleep(0.025)
        rss = psutil.Process(gateway.pid).memory_info().rss
        print(f"Default launch: {gateway.boot_seconds:.3f}s, desktop RSS={rss} bytes, Python processes=0")
        started = time.perf_counter()
        with ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(pool.map(lambda _: _request(gateway.port, WORKER_HEALTH, timeout=10), range(4)))
        elapsed = time.perf_counter() - started
        assert all(status == 200 for status, _, _ in responses), responses
        assert all(response == responses[0] for response in responses)
        assert responses[0] == _request(gateway.worker_port, HEALTH)
        python_processes = _python_children(gateway.pid)
        launchers = [process for process in python_processes if process.ppid() == gateway.pid]
        assert len(launchers) == 1
        warm = json.loads(_request(gateway.port, HEALTH)[2])
        assert warm == cold | {"python_worker_ready": True}
        print(f"Detached on-demand worker served 4 concurrent fallback requests in {elapsed:.3f}s")
        for path in (
            "/api/app/command-center",
            "/api/app/metrics/runs",
            "/api/app/wfa/runs",
            COMPOSITION_CATALOG,
            "/api/app/live-status",
            "/api/app/run-center/configs",
        ):
            _assert_live_read_parity(gateway, path, native=None)
    _, running = psutil.wait_procs(python_processes, timeout=5)
    assert not running, running


@pytest.mark.skipif(sys.platform != "win32", reason="Windows detached process flags")
def test_detached_worker_retries_and_captures_stderr(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    _write_isolated_worker(repo)
    entrypoint = repo / "main.py"
    entrypoint.write_text(
        "import sys\n"
        "from pathlib import Path\n"
        "assert sys.stdin is not None and sys.stdin.read() == ''\n"
        "assert sys.stderr is not None and not sys.stderr.isatty()\n"
        "attempt = Path('first-attempt')\n"
        "if not attempt.exists():\n"
        "    attempt.touch()\n"
        "    sys.stderr.write('x' * 100_000 + '\\nstartup retry marker\\n')\n"
        "    sys.exit(7)\n"
        + entrypoint.read_text(encoding="utf-8"),
        encoding="utf-8",
    )
    with _start_gateway(_ephemeral_ports(), tmp_path, repo_root=repo, detached=True) as gateway:
        assert json.loads(gateway.health_body)["python_worker_ready"] is False
        assert not (repo / "first-attempt").exists()
        _wait_for_worker(gateway)
        diagnostic = (repo / "outputs/app/desktop_worker.log").read_bytes()
        assert b"Python worker attempt 1" in diagnostic
        assert b"startup retry marker" in diagnostic
        assert len(diagnostic) < 17 * 1024


STRATEGY_CONFIG = "/api/app/run-center/strategy-config"
TEMPLATES = "/api/app/parameter-review/templates"
BENCHMARK_CATALOG = "/api/app/compositions/benchmarks/catalog"
METRICS_RUNS = "/api/app/metrics/runs"


@pytest.mark.parametrize(("run_id", "role"), REAL_COMPOSITIONS)
@pytest.mark.parametrize("suffix", ["", "/saved-projection", "/charts", "/tables/{role}", "/ai-readable"])
def test_saved_composition_reads_match_live_worker(
    gateway: Gateway, run_id: str, role: str, suffix: str,
) -> None:
    if not (REPO_ROOT / "outputs/app/result_packages" / f"{run_id}.json").is_file():
        pytest.skip("Real saved composition is unavailable")
    _wait_for_worker(gateway)
    path = f"/api/app/compositions/{run_id}" + suffix.format(role=role)
    if suffix.startswith("/tables"):
        path += "?page=2&page_size=20"
    _assert_live_read_parity(gateway, path, native=True)
    if suffix == "/ai-readable":
        rust_headers: dict[str, str] = {}
        python_headers: dict[str, str] = {}
        _request(gateway.port, path, response_headers=rust_headers)
        _request(gateway.worker_port, path, response_headers=python_headers)
        assert rust_headers["cache-control"] == python_headers["cache-control"]
        assert "no-store" in rust_headers["cache-control"].split(", ")


def test_saved_composition_read_latency(gateway: Gateway) -> None:
    run_id, role = REAL_COMPOSITIONS[0]
    if not (REPO_ROOT / "outputs/app/result_packages" / f"{run_id}.json").is_file():
        pytest.skip("Real saved composition is unavailable")
    _wait_for_worker(gateway)
    for endpoint in ("", "/saved-projection", "/charts", f"/tables/{role}", "/ai-readable"):
        path = f"/api/app/compositions/{run_id}{endpoint}"
        _assert_live_read_parity(gateway, path, native=True)
        times: dict[int, list[float]] = {gateway.worker_port: [], gateway.port: []}
        for _ in range(7):
            for port, samples in times.items():
                start = time.perf_counter()
                status, _, body = _request(port, path)
                samples.append((time.perf_counter() - start) * 1000)
                assert status == 200, body[:500]
        before, after = (median(samples) for samples in times.values())
        print(f"composition {endpoint or '/'}: python_ms={before:.3f} rust_ms={after:.3f} speedup={before / after:.2f}")


def test_saved_composition_changed_manifest_uses_live_worker(tmp_path: Path) -> None:
    run_id, _ = REAL_COMPOSITIONS[0]
    source = REPO_ROOT / "outputs/app"
    commit = Path("result_packages") / f"{run_id}.json"
    if not (source / commit).is_file():
        pytest.skip("Real saved composition is unavailable")
    root = tmp_path / "repo"
    app_root = root / "outputs/app"
    package = json.loads((source / commit).read_bytes())
    artifact = next(row for row in package["artifacts"] if row["artifact_type"] == "composition_manifest")
    manifest_path = Path(artifact["relative_path"])
    registry = Path("run_registry")
    identities = json.loads((source / manifest_path).read_bytes())["identities"]
    entries = [registry / f"{owner}.json" for owner in {run_id, *(row["run_id"] for row in identities)}]
    for relative in [commit, manifest_path, *entries]:
        if (source / relative).is_file():
            target = app_root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source / relative, target)
    _write_isolated_worker(root)
    with _start_gateway(_ephemeral_ports(), tmp_path, repo_root=root) as gateway:
        _wait_for_worker(gateway)
        path = f"/api/app/compositions/{run_id}"
        _assert_live_read_parity(gateway, path, native=True)
        saved_manifest = app_root / manifest_path
        saved_manifest.write_bytes(saved_manifest.read_bytes() + b" ")
        _assert_live_read_parity(gateway, path, native=False, expected_status=409)


def test_wfa_submission_rejects_invalid_windowing_without_python(tmp_path: Path) -> None:
    root = tmp_path / "repo"
    config = root / "workspace/wfa/invalid.json"
    config.parent.mkdir(parents=True)
    (root / "main.py").touch()
    config.write_text(json.dumps({
        "schema_version": "wfa_run",
        "strategy_run_path": "missing.json",
        "platform": {"workflow_id": "walk_forward_analysis"},
        "windowing": {"mode": "invalid"},
    }), encoding="utf-8")
    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path, worker_blocked=True, repo_root=root) as gateway:
            status, _, body = _request(
                gateway.port, "/api/app/batches", method="POST",
                payload={"module": "wfa", "config_paths": ["workspace/wfa/invalid.json"]},
                timeout=3,
            )
            assert status == 400 and b"windowing mode must be rolling" in body, body


@pytest.mark.parametrize(
    "optimizer", [{"type": "grid", "selection_method": "dense_kmeans"}, {"type": "optuna"}],
    ids=["kmeans", "optuna"],
)
def test_cold_wfa_fallback_stays_cancelable_without_app_artifacts(
    tmp_path: Path, optimizer: dict[str, str],
) -> None:
    root = tmp_path / "repo"
    wrapper = root / "workspace/wfa/fallback.json"
    strategy = root / "workspace/runs/strategy.json"
    wrapper.parent.mkdir(parents=True)
    strategy.parent.mkdir(parents=True)
    (root / "main.py").touch()
    shutil.copyfile(
        REPO_ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json", strategy,
    )
    wrapper.write_text(json.dumps({
        "schema_version": "wfa_run",
        "strategy_run_path": "workspace/runs/strategy.json",
        "platform": {"workflow_id": "walk_forward_analysis"},
        "optimizer": optimizer,
        "windowing": {"size_mode": "fixed", "train_size": 4, "test_size": 2},
    }), encoding="utf-8")
    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path, worker_blocked=True, repo_root=root) as gateway:
            status, _, body = _request(
                gateway.port, "/api/app/batches", method="POST",
                payload={"module": "validation_workflow", "config_paths": ["workspace/wfa/fallback.json"]},
            )
            assert status == 200, body
            batch = json.loads(body)
            batch_path = f"/api/app/batches/{batch['batch_id']}"
            status, _, body = _request(gateway.port, f"{batch_path}/cancel", method="POST", payload={})
            assert status == 200, body
            status, _, body = _request(gateway.port, batch_path)
            assert status == 200, body
            batch = json.loads(body)
            assert batch["status"] == "canceled"
            assert batch["jobs"][0]["run_id"] is None
            assert not json.loads(_request(gateway.port, HEALTH)[2])["python_worker_ready"]
            for directory in ("run_snapshots", "run_registry", "artifact_manifests", "result_packages"):
                assert not list((root / "outputs/app" / directory).glob("*"))


def test_cold_native_wfa_matches_python_windows_and_stitched_equity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    import pandas as pd
    from websockets.sync.client import connect

    from app.api.service import AppAPIService
    from app.runtime.runtime import AppRuntimeService
    from metricstracker.RustMetrics_metricstracker import compute_metrics_for_frame
    from tests.support.bounded_historical_candidate_fixture import _fixture_config, _write_csv_inputs
    from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (
        UnifiedPortfolioWFARunner,
    )

    root = tmp_path / "repo"
    configs = root / "workspace/runs"
    configs.mkdir(parents=True)
    strategy_input, dates = _write_csv_inputs(root, periods=60)
    strategy, config = _fixture_config(configs, strategy_input, dates)
    strategy["parameter_domains"] = {"short_ma": {"type": "set", "values": [2, 5]}}
    strategy["combo_limits"] = {}
    strategy["computed_fields"][0]["period"] = {"param_ref": "short_ma"}
    strategy["computed_fields"][1]["period"] = 9
    config.write_text(json.dumps(strategy), encoding="utf-8")
    wrapper = root / "workspace/wfa/rolling-grid.json"
    wrapper.parent.mkdir()
    wrapper.write_text(json.dumps({
        "schema_version": "wfa_run",
        "strategy_run_path": config.relative_to(root).as_posix(),
        "platform": {"workflow_id": "walk_forward_analysis", "display_label": "CSV rolling grid"},
        "optimizer": {"type": "grid", "objectives": ["total_return"]},
        "windowing": {"mode": "rolling", "size_mode": "fixed", "train_size": 30, "test_size": 15},
    }), encoding="utf-8")
    marker = root / "python-started"
    (root / "main.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).touch()\n", encoding="utf-8",
    )
    monkeypatch.setenv("CARGO_TARGET_DIR", str(REPO_ROOT.parent / ".cache/rust-target"))
    ports = _ephemeral_ports()
    with socket.socket() as worker:
        worker.bind((HOST, ports[1]))
        worker.listen()
        with _start_gateway(ports, tmp_path / "cold", worker_blocked=True, repo_root=root) as gateway:
            assert json.loads(gateway.health_body)["python_worker_ready"] is False
            started = time.perf_counter()
            headers: dict[str, str] = {}
            status, _, body = _request(
                gateway.port, "/api/app/batches", method="POST", response_headers=headers,
                payload={"module": "validation_workflow", "config_paths": [str(wrapper)]},
            )
            assert status == 200 and headers[READ_SIDE_HEADER] == "native", body
            batch = json.loads(body)
            path = f"/api/app/batches/{batch['batch_id']}"
            events = []
            with connect(
                f"ws://{HOST}:{gateway.port}{path}/stream", origin=f"http://{HOST}:{gateway.port}",
            ) as stream:
                initial = json.loads(stream.recv(timeout=10))
                assert initial["type"] == "batch_snapshot"
                deadline = time.monotonic() + 120
                while time.monotonic() < deadline:
                    try:
                        event = json.loads(stream.recv(timeout=5))
                    except TimeoutError:
                        status, _, body = _request(gateway.port, path)
                        assert status == 200, body
                        snapshot = json.loads(body)
                        assert snapshot["status"] in {"queued", "running"}, snapshot
                        continue
                    events.append(event)
                    if event["type"] == "job_finished":
                        break
            native_seconds = time.perf_counter() - started
            status, _, body = _request(gateway.port, path)
            assert status == 200, body
            finished = json.loads(body)
            assert finished["status"] == "completed", finished["jobs"][0]
            assert any(
                event.get("stage") == "validation_workflow"
                or "Evaluating IS candidate" in json.dumps(event)
                for event in events
            ), events
            run = finished["jobs"][0]["run_id"]
            assert events[-1]["type"] == "job_finished" and events[-1]["run_id"] == run
            assert events[-1]["status"] == "completed"
            replies = []
            for route in ("/api/app/command-center", "/api/app/wfa/runs", f"/api/app/wfa/{run}/dashboard"):
                headers.clear()
                status, _, body = _request(gateway.port, route, timeout=3, response_headers=headers)
                assert status == 200 and headers[READ_SIDE_HEADER] == "native", (route, body, headers)
                replies.append(json.loads(body))
            command, runs, dashboard = replies
            assert any(row["run_id"] == run for row in command["successful_runs"])
            assert any(row["run_id"] == run for row in runs)
            assert not marker.exists()
            assert json.loads(_request(gateway.port, HEALTH)[2])["python_worker_ready"] is False
            print(f"WFA run {run} completed over WebSocket with worker blocked and 3/3 native reads")
            app_root = root / "outputs/app"
            package = json.loads((app_root / "result_packages" / f"{run}.json").read_bytes())
            registry_hash = hashlib.sha256((app_root / "run_registry" / f"{run}.json").read_bytes())
            assert package["registry_commit_hash"] == f"sha256:{registry_hash.hexdigest()}"
            artifacts = {row["artifact_type"]: row for row in package["artifacts"]}
            for kind in (
                "artifact_manifest_json", "stage_status_json", "desktop_run_projection_json",
                "wfa_dashboard_summary_json", "wfa_dashboard_payload_json", "wfa_dashboard_response_json",
            ):
                record = artifacts[kind]
                data = (app_root / record["relative_path"]).read_bytes()
                assert record["size_bytes"] == len(data)
                assert record["content_hash"] == f"sha256:{hashlib.sha256(data).hexdigest()}"

    observed = []
    original = UnifiedPortfolioWFARunner.run

    def capture(runner):
        result = original(runner)
        observed.append((result, runner.metric_config))
        return result

    monkeypatch.setattr(UnifiedPortfolioWFARunner, "run", capture)
    runtime = AppRuntimeService(root, product_root=REPO_ROOT)
    started = time.perf_counter()
    reference = runtime.run_wfa_config(str(wrapper), lambda *_: None)
    python_seconds = time.perf_counter() - started
    assert reference["status"] == "completed", runtime.registry.load_registry_entry(reference["run_id"])
    [(reference, metric_config)] = observed
    assert dashboard["batch_metadata"]["actual_window_count"] == reference.metadata["window_count"] == 2
    assert len(dashboard["rows"]) == len(reference.window_backtests) == 2
    names = {
        "sharpe": "Sharpe", "calmar": "Calmar", "total_return": "Total_return",
        "cagr": "Annualized_return (CAGR)", "max_drawdown": "Max_drawdown", "trade_count": "Trade_count",
    }

    def metrics(frame, candidate):
        result = compute_metrics_for_frame(
            frame, time_unit=metric_config["time_unit"], risk_free_rate=metric_config["risk_free_rate"],
            backtest_id=candidate,
        )
        return {key: None if pd.isna(result[name]) else result[name] for key, name in names.items()}

    stitched_frames = []
    terminal = 1.0
    trade_count = 0
    for row, exported, window in zip(
        dashboard["rows"], reference.selected_optimum.to_dict("records"), reference.window_backtests,
        strict=True,
    ):
        assert row["window_id"] == exported["window_id"] == window["window_id"]
        assert row["semantic_combo"] == window["params"] == {"short_ma": 2}
        assert row["accepted"] == exported["accepted"]
        assert row["review_status"] == exported["review_status"]
        for key in ("train_start", "train_end", "test_start", "test_end"):
            assert row[f"{key}_date"] == exported[key].isoformat()
        candidate = row["candidate_id"]
        for phase, scope, frame_key in (
            ("is", "train", "is_equity_curve"), ("oos", "test", "oos_equity_curve"),
        ):
            frame = window[frame_key]
            labels = frame["Session_label"].astype(str)
            frame = frame.loc[labels.between(row[f"{scope}_start"], row[f"{scope}_end"])]
            expected = metrics(frame, candidate)
            assert row[f"{phase}_metrics"] == expected
            if phase == "oos":
                trade_count += expected["trade_count"]
                equity = frame["Equity_value"].tolist()
                scaled = []
                prior = equity[0]
                for value in equity:
                    terminal *= value / prior
                    prior = value
                    scaled.append(terminal)
                stitched_frames.append(pd.DataFrame({"Session_label": frame["Session_label"], "Equity_value": scaled}))
        print(f"WFA window {row['window_id']} IS {row['is_metrics']} OOS {row['oos_metrics']}")

    stitched = pd.concat(stitched_frames)
    expected = metrics(stitched, dashboard["rows"][0]["candidate_id"])
    expected["trade_count"] = trade_count
    stitched_result = dashboard["stitched_oos"]["total_return"]
    assert stitched_result["equity_curve"] == stitched.to_dict("records")
    assert stitched_result["metrics"] == expected
    print(f"WFA stitched {expected}")
    print(f"WFA Python {python_seconds * 1000:.2f} ms, Rust {native_seconds * 1000:.2f} ms, "
          f"speedup {python_seconds / native_seconds:.2f}x")
    with patch.object(AppAPIService, "_prewarm_rust_batch_services", return_value={}):
        service = AppAPIService(root, product_root=REPO_ROOT)
        assert service.wfa_dashboard(run) == dashboard


@pytest.mark.parametrize(
    ("config_path", "status"),
    [
        (
            "backtester/contracts/strategy/examples/"
            "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",
            200,
        ),
        ("workspace/runs/../../pyproject.toml", 400),
        ("workspace/runs/mission13-missing-config.json", 400),
    ],
)
def test_strategy_authoring_read_matches_fastapi(
    gateway: Gateway, config_path: str, status: int
) -> None:
    path = STRATEGY_CONFIG + "?" + urlencode({"config_path": config_path})
    _wait_for_worker(gateway)
    _assert_live_read_parity(gateway, path, native=True, expected_status=status)


@pytest.mark.parametrize("path", [TEMPLATES, BENCHMARK_CATALOG])
def test_authoring_catalog_matches_fastapi(gateway: Gateway, path: str) -> None:
    _wait_for_worker(gateway)
    _assert_live_read_parity(gateway, path, native=True)


@pytest.mark.usefixtures("mock_ingress")
def test_certified_benchmark_catalog_matches_fastapi(tmp_path: Path) -> None:
    from app.runtime.composition_benchmark_import import BenchmarkImportStore
    from tests.test_composition_benchmark_import import retained_certificate

    root = tmp_path / "repo"
    app_root = root / "outputs" / "app"
    package, certificate = retained_certificate(app_root)
    _write_isolated_worker(root)
    selection = BenchmarkImportStore(app_root).import_package(package)

    with _start_gateway(_ephemeral_ports(), tmp_path, repo_root=root) as gateway:
        _wait_for_worker(gateway)
        _assert_live_read_parity(gateway, BENCHMARK_CATALOG, native=True)
        assert json.loads(_request(gateway.port, BENCHMARK_CATALOG)[2])["items"] == [selection]
        (certificate / "lineage.json").write_bytes(b"changed after import")
        _assert_live_read_parity(gateway, BENCHMARK_CATALOG, native=True)
        assert json.loads(_request(gateway.port, BENCHMARK_CATALOG)[2])["items"] == []


def test_wave7_live_exact_bytes_and_cold_native_reads(tmp_path: Path) -> None:
    from app.runtime.composition_benchmark_import import BenchmarkImportStore
    from app.runtime.composition_service import CompositionService
    from app.runtime.registry import AppRegistry
    from tests.test_composition_benchmark_import import retained_certificate
    from tests.test_composition_saved_pipeline import CANDIDATE, job_for, save_source

    root = tmp_path / "repo"
    registry = AppRegistry(root)
    app_root = registry.app_paths["root"]
    source = "source-a"
    stat = "20261208_abc123456789"
    save_source(registry, source, [0.0, 0.1, -0.02, 0.04] * 6)
    save_source(registry, "source-b", [0.0, -0.05, 0.1, -0.01] * 6)
    registry.write_registry_entry({
        "run_id": source, "status": "completed", "module": "autorunner",
        "display_label": "A | Fixed source | fixture",
    })
    run = CompositionService(registry).run(
        job_for(registry, [source, "source-b"]), lambda *_: None,
    )["run_id"]
    package, certificate = retained_certificate(app_root)
    imported = BenchmarkImportStore(app_root).import_package(package)["benchmark"]["benchmark_id"]
    registry.write_registry_entry({
        "run_id": stat, "status": "completed", "module": "statanalyser",
        "created_at": "2026-12-08T12:00:00+00:00", "config_filename": "VIX.json",
    })
    snapshot = registry.write_snapshot_file(
        stat, "statanalyser_summary.json", {"schema_version": "1.0", "fixture": [1e-8, -0.0, None]},
    )
    registry.publish_result_package(
        run_id=stat, workflow="statanalyser", candidates=[],
        artifacts=[{"path": snapshot, "artifact_type": "statanalyser_summary_json",
                    "schema_version": "1.0", "row_count": 1}],
    )
    replay_dir = app_root / "selected_replay_attempts"
    replay_dir.mkdir()
    replay_id = hashlib.sha256(json.dumps(
        {"source_candidate_id": CANDIDATE, "source_run_id": source},
        separators=(",", ":"),
    ).encode()).hexdigest()
    replay = replay_dir / f"{replay_id}.json"
    replay.write_text('{"status":"completed","batch_id":"batch-1","attempt_id":"attempt-1"}', encoding="utf-8")
    _write_isolated_worker(root)
    for name in ("live", "cold"):
        (tmp_path / name).mkdir()
    c = "/api/app/compositions"
    selection = urlencode({"candidate_id": CANDIDATE})
    source_selection = f"{c}/sources/{source}/selection?{selection}"
    benchmark_selection = f"{c}/benchmarks/sources/{source}/selection?{selection}"
    imported_selection = f"{c}/benchmarks/{imported}/selection"
    replay_path = f"/api/app/runs/{source}/candidates/{quote(CANDIDATE, safe='')}/selected-replay"
    stat_runs = "/api/app/statanalyser/runs"
    cases = [
        ("saved benchmark", benchmark_selection, "GET", None, 200),
        ("imported benchmark", imported_selection, "GET", None, 200),
        ("source candidates", f"{c}/sources/{source}/candidates?q=window+10", "GET", None, 200),
        ("saved source", source_selection, "GET", None, 200),
        ("analysis source", f"{c}/analysis/sources/{run}/selection", "GET", None, 200),
        ("table download", f"{c}/{run}/tables/composition_equity/download", "GET", None, 200),
        ("metric export", f"{c}/{run}/export", "GET", None, 200),
        ("statanalyser runs", stat_runs, "GET", None, 200),
        ("statanalyser summary", f"/api/app/statanalyser/{stat}", "GET", None, 200),
        ("selected replay", replay_path, "GET", None, 200),
        ("screenshot validation", "/api/app/screenshots", "POST",
         {"run_id": "../outside", "backtest_id": CANDIDATE}, 400),
    ]
    expected = {}
    header_keys = ("content-disposition", "content-length", "last-modified", "etag", "accept-ranges")
    with _start_gateway(_ephemeral_ports(), tmp_path / "live", repo_root=root) as gateway:
        _wait_for_worker(gateway)
        for label, path, method, payload, status in cases:
            python_headers: dict[str, str] = {}
            expected[label] = _request(gateway.worker_port, path, method=method, payload=payload,
                                       response_headers=python_headers)
            assert expected[label][0] == status, (label, expected[label])
            _request(gateway.port, path, method=method, payload=payload)
            times = {gateway.worker_port: [], gateway.port: []}
            for _ in range(7):
                for port, samples in times.items():
                    headers: dict[str, str] = {}
                    start = time.perf_counter()
                    result = _request(port, path, method=method, payload=payload, response_headers=headers)
                    samples.append((time.perf_counter() - start) * 1000)
                    assert result == expected[label], (label, result[0:2], result[2][:200])
                    assert {key: headers.get(key) for key in header_keys} == {
                        key: python_headers.get(key) for key in header_keys
                    }, (label, headers, python_headers)
                    if port == gateway.port:
                        assert headers.get(READ_SIDE_HEADER) == "native", label
            python, rust = (median(samples) for samples in times.values())
            print(f"wave7 {label}: python_ms={python:.3f} rust_ms={rust:.3f} speedup={python / rust:.2f}")

        # Current evidence changes must invalidate warm reads and restore the worker's errors.
        eq = cases[5][1]
        table = registry.result_packages.require_candidate_artifact(
            run, "composition", {"composition_equity"},
        )[1]
        table.write_bytes(table.read_bytes() + b"changed")
        _assert_live_read_parity(gateway, eq, native=False, expected_status=409)
        table.write_bytes(table.read_bytes()[:-7])
        lineage = certificate / "lineage.json"
        raw = lineage.read_bytes()
        lineage.write_bytes(b"changed after import")
        _assert_live_read_parity(gateway, imported_selection, native=False, expected_status=409)
        lineage.write_bytes(raw)
        registry.write_registry_entry({
            "run_id": stat, "status": "failed", "module": "statanalyser",
            "created_at": "2026-12-08T12:00:00+00:00",
        })
        _assert_live_read_parity(gateway, stat_runs, native=True)
        assert _request(gateway.port, stat_runs)[2] == b"[]"
        registry.write_registry_entry({
            "run_id": stat, "status": "completed", "module": "statanalyser",
            "created_at": "2026-12-08T12:00:00+00:00", "config_filename": "VIX.json",
        })
        _assert_live_read_parity(gateway, stat_runs, native=False)
        _assert_live_read_parity(gateway, stat_runs, native=True)
        expected["statanalyser runs"] = _request(gateway.worker_port, stat_runs)

        # The path converter permits slashes in this parameter. They are
        # rejected by the package identity contract after URL decoding.
        escaped = f"/api/app/runs/{source}/candidates/..%2Fx/selected-replay"
        _assert_live_read_parity(gateway, escaped, native=True, expected_status=409)
        invalid = f"{c}/sources/CON/candidates"
        _assert_live_read_parity(gateway, invalid, native=True, expected_status=409)
        canonical = next(
            artifact for artifact in registry.result_packages.load_committed(source)["artifacts"]
            if artifact["schema_version"] == "canonical_result_bundle.v1"
        )
        source_file = app_root / canonical["relative_path"]
        original = source_file.read_bytes()
        source_file.write_bytes(original + b" ")
        _assert_live_read_parity(gateway, source_selection, native=False, expected_status=409)
        source_file.write_bytes(original)
        _assert_live_read_parity(gateway, source_selection, native=False)
        _assert_live_read_parity(gateway, source_selection, native=True)

    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path / "cold", repo_root=root, worker_blocked=True) as gateway:
            assert not json.loads(gateway.health_body)["python_worker_ready"]
            for label, path, method, payload, _ in cases:
                headers = {}
                assert _request(gateway.port, path, method=method, payload=payload,
                                timeout=3, response_headers=headers) == expected[label], label
                assert headers.get(READ_SIDE_HEADER) == "native", label


def test_metrics_runs_warm_latency_and_fastapi_parity(gateway: Gateway) -> None:
    _wait_for_worker(gateway)
    _assert_live_read_parity(gateway, METRICS_RUNS, native=True)
    expected = json.dumps(json.loads(_request(gateway.worker_port, METRICS_RUNS)[2]), sort_keys=True)

    def sample(port: int, *, native: bool) -> tuple[float, float]:
        connection = http.client.HTTPConnection(HOST, port, timeout=60)
        dial_start = time.perf_counter()
        try:
            # Windows loopback connection setup can take an entire scheduler
            # tick even for /health. Measure the GET after establishing TCP.
            connection.connect()
            request_start = time.perf_counter()
            connection.request("GET", METRICS_RUNS)
            with connection.getresponse() as reply:
                body = reply.read()
                end = time.perf_counter()
                assert reply.status == 200
                assert (reply.getheader(READ_SIDE_HEADER) == "native") == native
        finally:
            connection.close()
        assert json.dumps(json.loads(body), sort_keys=True) == expected
        return (end - request_start) * 1000, (end - dial_start) * 1000

    rust_samples = [sample(gateway.port, native=True) for _ in range(31)]
    python_samples = [sample(gateway.worker_port, native=False) for _ in range(11)]
    rust = median(request for request, _ in rust_samples)
    python = median(request for request, _ in python_samples)
    rust_total = median(total for _, total in rust_samples)
    python_total = median(total for _, total in python_samples)
    print(
        f"metrics/runs median warm GET: Rust {rust:.2f} ms, Python {python:.2f} ms "
        f"(with TCP connect: Rust {rust_total:.2f} ms, Python {python_total:.2f} ms)"
    )
    assert rust < 15, (rust, python)


def test_strategy_preflight_matches_fastapi(gateway: Gateway) -> None:
    _wait_for_worker(gateway)
    target = REPO_ROOT / "workspace/runs/mission14-gateway-parity.json"
    path = STRATEGY_CONFIG + "/preflight"
    for example in sorted(REPO_ROOT.glob("backtester/contracts/strategy/examples/strategy-run-*.json")):
        payload = {"config_path": str(target), "content": example.read_text(encoding="utf-8")}
        headers: dict[str, str] = {}
        status, _, response = _request(
            gateway.port, path, method="POST", payload=payload, response_headers=headers
        )
        reference_status, _, expected = _request(gateway.worker_port, path, method="POST", payload=payload)
        assert status == reference_status == 200, (example.name, response, expected)
        assert headers.get(READ_SIDE_HEADER) == "native"
        assert json.loads(response) == json.loads(expected), example.name


def test_strategy_preflight_works_before_python_is_ready(gateway_without_python: Gateway) -> None:
    example = next(REPO_ROOT.glob("backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-*.json"))
    headers: dict[str, str] = {}
    status, _, response = _request(
        gateway_without_python.port, STRATEGY_CONFIG + "/preflight", method="POST",
        payload={
            "config_path": str(REPO_ROOT / "workspace/runs/mission14-cold-preflight.json"),
            "content": example.read_text(encoding="utf-8"),
        },
        response_headers=headers,
    )
    assert status == 200, response
    assert headers.get(READ_SIDE_HEADER) == "native"
    assert json.loads(response)["status"] == "static_preflight_passed_data_pending"


def test_strategy_authoring_save_errors_match_fastapi(tmp_path: Path) -> None:
    from hashlib import sha256

    root = tmp_path / "repo"
    target = root / "workspace" / "runs" / "strategy.json"
    target.parent.mkdir(parents=True)
    original = b"{}\n"
    target.write_bytes(original)
    _write_isolated_worker(root)
    with _start_gateway(_ephemeral_ports(), tmp_path, repo_root=root) as gateway:
        _wait_for_worker(gateway)
        for opened_hash, content in (
            ("", "{}"),
            ("0" * 64, "{}"),
            (sha256(original).hexdigest(), "{broken"),
            (sha256(original).hexdigest(), "{}"),
        ):
            payload = {
                "config_path": str(target),
                "content": content,
                "expected_current_sha256": opened_hash,
            }
            headers: dict[str, str] = {}
            path = STRATEGY_CONFIG + "/save"
            status, _, body = _request(
                gateway.port, path, method="POST", payload=payload, response_headers=headers
            )
            worker_status, _, worker_body = _request(
                gateway.worker_port, path, method="POST", payload=payload
            )
            assert status == worker_status == 400
            assert json.loads(body) == json.loads(worker_body)
            assert headers.get(READ_SIDE_HEADER) == "native"
            assert target.read_bytes() == original
            assert list(target.parent.iterdir()) == [target]

        example = next(
            REPO_ROOT.glob("backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-*.json")
        ).read_text(encoding="utf-8")
        content = example + "\n"
        payload = {
            "config_path": str(target),
            "content": content,
            "expected_current_sha256": sha256(original).hexdigest(),
        }
        status, _, body = _request(
            gateway.worker_port, STRATEGY_CONFIG + "/preflight", method="POST", payload=payload
        )
        assert status == 200, body
        proof = json.loads(body)
        status, _, body = _request(
            gateway.port, STRATEGY_CONFIG + "/save", method="POST", payload=payload
        )
        assert status == 200, body
        saved = json.loads(body)
        backup = Path(saved.pop("backup_path"))
        assert backup.parent == target.parent and backup.read_bytes() == original
        proof["status"] = "saved_static_preflight_passed_data_pending"
        assert saved == proof
        assert target.read_bytes() == content.encode("utf-8")


@pytest.mark.parametrize(
    ("path", "payload", "status"),
    [
        (TEMPLATES, {"name": " "}, 400),
        (TEMPLATES, {"name": "sample", "ranking": []}, 422),
        ("/api/app/workspace/open", {"target": "outputs"}, 400),
        ("/api/app/folders/open", {"target": "not-a-folder-key"}, 400),
        ("/api/app/folders/open", {"target": "../../workspace"}, 422),
    ],
)
def test_authoring_validation_errors_match_fastapi(
    gateway: Gateway, path: str, payload: Mapping[str, object], status: int
) -> None:
    _wait_for_worker(gateway)
    headers: dict[str, str] = {}
    actual = _request(
        gateway.port, path, method="POST", payload=payload, response_headers=headers
    )
    expected = _request(gateway.worker_port, path, method="POST", payload=payload)
    assert actual[:2] == expected[:2]
    assert actual[0] == status
    assert json.loads(actual[2]) == json.loads(expected[2])
    assert headers.get(READ_SIDE_HEADER) == "native"


@pytest.mark.parametrize(
    "params",
    [
        {},
        {"page": 2, "page_size": 20, "include_history": True},
        {"q": "QQQ yfinance", "include_history": False},
        {"q": "QQQ", "page": 2, "page_size": 10, "include_history": True},
        {"kind": "results", "q": "\u7d44\u5408", "page_size": 50},
        {"kind": "results", "page_size": 10},
    ],
)
def test_saved_composition_catalog_matches_live_worker(
    gateway: Gateway, params: dict[str, str | int | bool]
) -> None:
    if not (REPO_ROOT / "outputs/app/result_packages" / f"{REAL_RUN_ID}.json").is_file():
        pytest.skip("Mission 11 real run corpus is unavailable")
    _wait_for_worker(gateway)
    path = COMPOSITION_CATALOG + ("?" + urlencode(params) if params else "")
    _assert_live_read_parity(gateway, path, native=True)


def test_committed_ai_readable_matches_live_worker(gateway: Gateway) -> None:
    if not (REPO_ROOT / "outputs/app/ai_review" / REAL_RUN_ID / "ai_review_pack.json").is_file():
        pytest.skip("Mission 11 committed AI review pack is unavailable")
    _wait_for_worker(gateway)
    _assert_live_read_parity(gateway, f"/api/app/ai-readable/{REAL_RUN_ID}", native=True)


@pytest.mark.parametrize("query", ["", "?projection=header"])
def test_metrics_overview_matches_live_worker(gateway: Gateway, query: str) -> None:
    if not (REPO_ROOT / "outputs/app/run_snapshots" / REAL_RUN_ID).is_dir():
        pytest.skip("Mission 11 real metrics run is unavailable")
    _wait_for_worker(gateway)
    # Cash overview still requires its scoped account projection.
    _assert_live_read_parity(gateway, f"/api/app/metrics/{REAL_RUN_ID}/overview{query}", native=False)


@pytest.mark.parametrize(
    "path",
    [
        "/api/app/wfa/runs",
        "/api/app/wfa/20261205_32c7bf1cd2ee/dashboard",
        "/api/app/metrics/runs",
        "/api/app/command-center",
    ],
)
def test_materialized_workbench_route_matches_live_worker(gateway: Gateway, path: str) -> None:
    if not (REPO_ROOT / "outputs/app/result_packages" / f"{REAL_RUN_ID}.json").is_file():
        pytest.skip("Real workbench run corpus is unavailable")
    _wait_for_worker(gateway)
    # A legacy workspace materializes missing desktop projection evidence
    # through FastAPI once. The next read must use that evidence natively.
    _assert_live_read_parity(gateway, path, native=None)
    _assert_live_read_parity(gateway, path, native=True)


def _write_isolated_worker(root: Path, *, replay_gate: bool = False) -> None:
    # The gateway launches its normal worker against the private output root.
    # Reuse the test interpreter and the installed application's modules.
    interpreter = Path(sys.executable)
    launcher = root / ".venv" / (
        "Scripts/python.exe" if sys.platform == "win32" else "bin/python"
    )
    launcher.parent.mkdir(parents=True)
    if sys.platform == "win32":
        shutil.copyfile(interpreter, launcher)
        shutil.copyfile(interpreter.parent.parent / "pyvenv.cfg", launcher.parent.parent / "pyvenv.cfg")
    else:
        launcher.symlink_to(interpreter)
    gate_replay = (
        "import time\n"
        "from app.runtime.runtime import AppRuntimeService\n"
        "_run_replay = AppRuntimeService.run_selected_replay\n"
        "def _gated_replay(self, plan, emit):\n"
        "    gate = Path(__file__).with_name('test-replay-gate')\n"
        "    deadline = time.monotonic() + 60\n"
        "    while gate.exists() and time.monotonic() < deadline:\n"
        "        time.sleep(0.01)\n"
        "    return _run_replay(self, plan, emit)\n"
        "AppRuntimeService.run_selected_replay = _gated_replay\n"
    ) if replay_gate else ""
    (root / "main.py").write_text(
        "import argparse, sys\n"
        "from pathlib import Path\n"
        f"sys.path.extend({sys.path!r})\n"
        "import uvicorn\n"
        "from unittest.mock import patch\n"
        "from app.api.app import create_app\n"
        "from app.api.service import AppAPIService\n"
        f"{gate_replay}"
        "parser = argparse.ArgumentParser()\n"
        "parser.add_argument('--host')\n"
        "parser.add_argument('--port', type=int)\n"
        "parser.add_argument('--no-browser', action='store_true')\n"
        "args = parser.parse_args()\n"
        "with patch.object(AppAPIService, '_prewarm_rust_batch_services', return_value={}):\n"
        f"    app = create_app(Path(__file__).parent, product_root=Path({str(REPO_ROOT)!r}))\n"
        "uvicorn.run(app, host=args.host, port=args.port)\n",
        encoding="utf-8",
    )


def test_native_fifo_batch_stream_and_committed_overview(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from websockets.sync.client import connect

    from tests.support.bounded_historical_candidate_fixture import (
        _fixture_config,
        _write_csv_inputs,
    )

    root = tmp_path / "repo"
    configs = root / "workspace/runs"
    configs.mkdir(parents=True)
    dataset = root / "workspace/datasets"
    dataset.mkdir()
    csv, dates = _write_csv_inputs(dataset, periods=40)
    strategy, config = _fixture_config(configs, csv, dates)
    strategy["parameter_domains"]["short_ma"]["values"] = [2, 3]
    strategy["parameter_domains"]["long_ma"]["values"] = [9]
    config.write_text(json.dumps(strategy), encoding="utf-8")
    invalid = config.with_name("invalid.json")
    invalid.write_text('{"schema_version":"strategy_run"}', encoding="utf-8")
    _write_isolated_worker(root)
    monkeypatch.setenv("CARGO_TARGET_DIR", str(REPO_ROOT.parent / ".cache/rust-target"))
    with _start_gateway(_ephemeral_ports(), tmp_path, repo_root=root) as gateway:
        path = "/api/app/batches"
        headers: dict[str, str] = {}
        started = time.perf_counter()
        invalid_status, _, invalid_body = _request(
            gateway.port, path, method="POST",
            payload={"module": "autorunner", "config_paths": [str(invalid)]},
            response_headers=headers,
        )
        print(f"native invalid-config rejection: {(time.perf_counter() - started) * 1000:.2f} ms")
        assert invalid_status == 400, invalid_body
        assert headers[READ_SIDE_HEADER] == "native"
        status, _, body = _request(
            gateway.port, path, method="POST",
            payload={"module": "autorunner", "config_paths": [str(config)]},
        )
        assert status == 200, body
        batch = json.loads(body)
        assert batch["status"] == "queued"
        target = f"{path}/{batch['batch_id']}"
        origin = f"http://{HOST}:{gateway.port}"
        with connect(f"ws://{HOST}:{gateway.port}{target}/stream", origin=origin) as stream:
            assert stream.response.status_code == 101
            first = json.loads(stream.recv(timeout=5))
            assert first["type"] == "batch_snapshot"
            assert first["batch"]["batch_id"] == batch["batch_id"]
            active = json.loads(_request(gateway.port, "/api/app/command-center")[2])
            assert any(row["batch_id"] == batch["batch_id"] for row in active["active_batches"])

            status, _, body = _request(
                gateway.port, path, method="POST",
                payload={"module": "autorunner", "config_paths": [str(config)]},
            )
            assert status == 200, body
            queued = json.loads(body)
            assert queued["status"] == "queued"
            status, _, body = _request(
                gateway.port, f"{path}/{queued['batch_id']}/cancel", method="POST",
            )
            assert status == 200 and json.loads(body)["status"] == "canceled", body

            cursor = first["cursor"]
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                status, _, body = _request(gateway.port, target, response_headers=headers)
                assert status == 200 and headers[READ_SIDE_HEADER] == "native", body
                batch = json.loads(body)
                if batch["status"] not in {"queued", "running"}:
                    break
                try:
                    event = json.loads(stream.recv(timeout=1))
                except TimeoutError:
                    continue
                assert event["seq"] > cursor
                cursor = event["seq"]
            assert batch["status"] == "completed", batch["jobs"][0].get("error")
            assert cursor > first["cursor"]
        run_id = batch["jobs"][0]["run_id"]
        app_root = root / "outputs/app"
        package = json.loads((app_root / "result_packages" / f"{run_id}.json").read_bytes())
        assert package["status"] == "committed"
        artifacts = {row["artifact_type"]: row for row in package["artifacts"]}
        for artifact_type in ("metrics_overview_payload_json", "chart_shared_series_json"):
            assert (app_root / artifacts[artifact_type]["relative_path"]).is_file()
        status, _, body = _request(gateway.port, f"/api/app/metrics/{run_id}/overview")
        assert status == 200, body
        assert json.loads(body)["run_id"] == run_id

    cold = tmp_path / "cold"
    cold.mkdir()
    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, cold, worker_blocked=True, repo_root=root) as gateway:
            status, _, body = _request(
                gateway.port, "/api/app/command-center", timeout=2, response_headers=headers
            )
            assert status == 200 and headers[READ_SIDE_HEADER] == "native", body
            archive = json.loads(body)
            assert archive["active_batches"] == []
            assert any(row["run_id"] == run_id for row in archive["successful_runs"])


@pytest.fixture(scope="module")
def committed_metrics_gateway(tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Gateway, Path]]:
    from app.runtime.result_package import ResultPackageStore

    tmp_path = tmp_path_factory.mktemp("committed-metrics-gateway")
    run = "20261208_8e2cf154a723"
    source = REPO_ROOT / "outputs/app"
    index = Path("chart_payloads") / run / "metrics_overview_payload.json"
    if not (source / index).is_file():
        pytest.skip("Mission 11 real portfolio overview is unavailable")

    # Commit the saved overview in a private copy. The real run's artifact
    # bytes stay the same and the live corpus is untouched.
    root = tmp_path / "repo"
    app_root = root / "outputs/app"
    overview = json.loads((source / index).read_bytes())
    shards = [
        index.parent / "shared_series" / f"{item['data_ref']['series_id']}.json"
        for item in [*overview["series"], overview.get("benchmark_series")]
        if item is not None
    ]
    for relative in (
        index,
        Path("result_packages") / f"{run}.json",
        Path("run_snapshots") / run / "canonical_result_bundle.json",
        Path("run_snapshots") / run / "backtest_result_index.json",
        *shards,
    ):
        target = app_root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source / relative, target)
    store = ResultPackageStore(app_root)
    store.append_artifacts(
        run_id=run,
        artifacts=[{
            "path": app_root / index,
            "artifact_type": "metrics_overview_payload_json",
            "schema_version": "metrics_overview_index.v1",
            "row_count": 1,
        }],
    )

    _write_isolated_worker(root)
    with _start_gateway(_ephemeral_ports(), tmp_path, repo_root=root) as gateway:
        _wait_for_worker(gateway)
        yield gateway, app_root


def test_committed_metrics_overview_matches_live_worker(
    committed_metrics_gateway: tuple[Gateway, Path],
) -> None:
    gateway, _ = committed_metrics_gateway
    _assert_live_read_parity(gateway, "/api/app/metrics/20261208_8e2cf154a723/overview", native=True)


DETAIL_CASH_RUN = "20261208_122e164f6771"
DETAIL_PERPETUAL_RUN = "20261205_5bf674956472"
DETAIL_PORTFOLIO_RUN = "20261208_8e2cf154a723"
SCREENSHOT_QQQ_RUN = "20261205_ef8be586df03"
SCREENSHOT_PERPETUAL_SUMMARY_RUN = (
    "20261110_76445d7ccb22_05b088abfb0591430bf5891738fb1427ce544007ccfab72527f9e0c50_3c22a9a684f7ab41"
)
RANKED_MATRIX_RUN = "20261205_ef8be586df03"


def _committed_candidate(run_id: str) -> str:
    manifest = REPO_ROOT / "outputs/app/result_packages" / f"{run_id}.json"
    if not manifest.is_file():
        pytest.skip(f"Real committed run {run_id} is unavailable")
    package = json.loads(manifest.read_bytes())
    return quote(package["candidates"][0]["candidate_id"], safe="")


def _capture_native_screenshot(
    gateway: Gateway, root: Path, run: str, candidate: str, *, archive: bool = False, mosaic: bool = False,
) -> dict:
    response_headers: dict[str, str] = {}
    started = time.perf_counter()
    with ThreadPoolExecutor(max_workers=1) as pool:
        response = pool.submit(
            _request, gateway.port, "/api/app/screenshots", method="POST", timeout=185,
            payload={"run_id": run, "backtest_id": candidate, "mosaic": mosaic},
            response_headers=response_headers,
        )
        samples = 0
        while True:
            assert not _python_children(gateway.pid)
            assert not _node_children(gateway.pid)
            health, _, health_body = _request(gateway.port, HEALTH, timeout=5)
            assert health == 200 and json.loads(health_body)["python_worker_ready"] is False
            samples += 1
            if response.done():
                break
            time.sleep(0.025)
        status, content_type, body = response.result()
    elapsed_ms = 1000 * (time.perf_counter() - started)
    assert status == 200 and "application/json" in content_type, body.decode(errors="replace")
    assert response_headers.get("x-lo2cin4bt-read-side") == "native"
    reply = json.loads(body)
    run_root = (root / "outputs/app/screenshots" / run).resolve()
    output = Path(reply["output_dir"]).resolve()
    assert output.parent == run_root and output.name == reply["capture_id"]
    assert re.fullmatch(r"\d{8}_\d{6}_[0-9a-f]{6}", output.name)
    try:
        manifest = json.loads((output / "manifest.json").read_bytes())
        assert manifest["run_id"] == run and manifest["backtest_id"] == candidate
        assert manifest["mosaic"] is mosaic
        assert datetime.fromisoformat(manifest["created_at"]).utcoffset() is not None
        files = [output / name for name in manifest["files"]]
        assert files and [Path(name).resolve() for name in reply["files"]] == files
        assert reply == {**manifest, "output_dir": str(output), "files": [str(file) for file in files]}
        assert {file.name for file in output.glob("*.png")} == set(manifest["files"])
        total = 0
        for file in files:
            assert file.parent == output and file.is_file() and not file.is_symlink()
            with file.open("rb") as png:
                assert png.read(8) == b"\x89PNG\r\n\x1a\n"
            size = file.stat().st_size
            assert size > 8
            total += size
        print(
            f"Native screenshot run={run} PNGs={len(files)} bytes={total} elapsed_ms={elapsed_ms:.1f} "
            f"x-lo2cin4bt-read-side=native python_worker_ready=false "
            f"Python=0 Node=0 samples={samples} skipped={manifest.get('skipped', [])}"
        )
        return manifest
    finally:
        if archive:
            trash = Path("C:/Company/.trash").resolve()
            destination = trash / "m32-screenshot-test" / run / output.name
            destination.parent.mkdir(parents=True, exist_ok=True)
            assert destination.parent.resolve().is_relative_to(trash)
            output.rename(destination)


@pytest.mark.skipif(sys.platform != "win32", reason="Windows system Edge screenshot capture")
@pytest.mark.parametrize(
    "run", [DETAIL_PERPETUAL_RUN, SCREENSHOT_QQQ_RUN, SCREENSHOT_PERPETUAL_SUMMARY_RUN],
    ids=["BTCUSDT", "QQQ", "BTCUSDT-Summary"],
)
def test_committed_screenshot_bundle_without_python_or_node(tmp_path: Path, run: str) -> None:
    from urllib.parse import unquote

    candidate = unquote(_committed_candidate(run))
    release = REPO_ROOT.parent / ".cache/tauri-target" / WINDOWS_TARGET / "release/lo2cin4bt-desktop.exe"
    assert release.is_file()
    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(
            ports, tmp_path, binary=release, worker_blocked=True, no_script_runtimes=True,
        ) as gateway:
            manifest = _capture_native_screenshot(gateway, REPO_ROOT, run, candidate, archive=True)
    if run in {DETAIL_PERPETUAL_RUN, SCREENSHOT_PERPETUAL_SUMMARY_RUN}:
        assert manifest["schema_version"] == "perpetual_screenshot_bundle.v1"
        assert manifest["result_type"] == "usdt_perpetual"
        assert manifest["plan_schema_version"] == "screenshot_capture_plan.v1"
        if run == SCREENSHOT_PERPETUAL_SUMMARY_RUN:
            assert manifest["result_materialization"] == "summary_only"
            assert manifest["files"] == ["perpetual_summary_replay.png"]
            assert manifest["skipped"] == []
            return
        assert manifest["result_materialization"] == "full"
        assert "perpetual_summary.png" in manifest["files"]
        assert "perpetual_equity_curve.png" in manifest["files"]
        assert "perpetual_price.png" in manifest["files"]
        assert len(manifest["captures"]) == 7
        assert [capture["filename"] for capture in manifest["captures"] if capture["status"] == "captured"] == manifest["files"]
        assert [capture["filename"] for capture in manifest["captures"] if capture["status"] == "skipped"] == [
            item["filename"] for item in manifest["skipped"]
        ]
        assert all(item["state"] == "unavailable" and item["reason"].strip() for item in manifest["skipped"])
    else:
        assert manifest["schema_version"] == "screenshot_bundle.v1"
        assert manifest["files"] == ["equity_curve.png", "list.png", "parameter_matrix.png", "best_summary.png", "metrics2.png"]
        assert "best_summary.png" in manifest["files"]


def _compare_result_read(
    gateway: Gateway,
    path: str,
    *,
    native: bool,
    payload: Mapping[str, object] | None = None,
    binary: bool = False,
    fresh_timestamp: bool = False,
    worker_timestamp: bool = False,
    benchmark: bool = True,
) -> None:
    method = "GET" if payload is None else "POST"
    native_headers: dict[str, str] = {}

    def read(port: int, headers: dict[str, str] | None = None) -> tuple[int, str, bytes]:
        return _request(port, path, method=method, payload=payload, response_headers=headers)

    started_at = time.time()
    if fresh_timestamp:
        # Both implementations emit the current whole second. Start them
        # together and compare complete payloads once their clocks align.
        with ThreadPoolExecutor(max_workers=2) as executor:
            for _ in range(8):
                worker = executor.submit(read, gateway.worker_port)
                rust = executor.submit(read, gateway.port, native_headers)
                expected, actual = worker.result(), rust.result()
                worker_json, rust_json = json.loads(expected[2]), json.loads(actual[2])
                if rust_json.get("generated_at") == worker_json.get("generated_at"):
                    break
                time.sleep(0.05)
    else:
        expected = read(gateway.worker_port)
        actual = read(gateway.port, native_headers)
    assert actual[:2] == expected[:2], (path, actual[:2], expected[:2])
    if native:
        assert actual[0] == 200, (path, actual[2][:500])
    if binary or not expected[1].startswith("application/json"):
        assert actual[2] == expected[2], path
    else:
        actual_json, expected_json = json.loads(actual[2]), json.loads(expected[2])
        if worker_timestamp and actual[0] == 200:
            # These responses are both generated by FastAPI, which stamps
            # each request using its own generation time.
            for item in (actual_json, expected_json):
                timestamp = item.pop("generated_at")
                generated = datetime.fromisoformat(timestamp).timestamp()
                bound = int(started_at) if "." not in timestamp else started_at
                assert bound <= generated <= time.time()
        assert actual_json == expected_json, path
    assert (native_headers.get(READ_SIDE_HEADER) == "native") is native, path

    if native and benchmark:
        samples: dict[int, list[float]] = {gateway.worker_port: [], gateway.port: []}
        for _ in range(7):
            for port, measurements in samples.items():
                started = time.perf_counter()
                assert read(port)[0] == 200
                measurements.append(1000 * (time.perf_counter() - started))
        worker_ms, rust_ms = (median(values) for values in samples.values())
        print(f"Mission 17 {method} {path} | {worker_ms:.3f} ms | {rust_ms:.3f} ms | {worker_ms / rust_ms:.2f}x")


@pytest.mark.parametrize("suffix", [
    "/sections/monthly_return_rows?page=2&page_size=37",
    "/sections/equity_series?page=2&page_size=350",
    "/sections/equity_series?page=99&page_size=500",
])
def test_committed_backtest_section_matches_worker(gateway: Gateway, suffix: str) -> None:
    candidate = _committed_candidate(DETAIL_CASH_RUN)
    _wait_for_worker(gateway)
    _compare_result_read(gateway, f"/api/app/backtests/{DETAIL_CASH_RUN}/{candidate}{suffix}", native=True)


def test_committed_indexed_backtest_initial_matches_worker(tmp_path: Path) -> None:
    candidate = _committed_candidate(DETAIL_CASH_RUN)
    source = REPO_ROOT / "outputs/app"
    root = tmp_path / "repo"
    target = root / "outputs/app"
    package_path = Path("result_packages") / f"{DETAIL_CASH_RUN}.json"
    package = json.loads((source / package_path).read_bytes())
    source_canonical = source / "run_snapshots" / DETAIL_CASH_RUN / "canonical_result_bundle.json"
    for record in package["artifacts"]:
        kind = record["artifact_type"]
        if kind not in {
            "canonical_result_bundle_json", "metrics_overview_payload_json",
            "backtest_detail_bundle_json", "chart_shared_series_json",
        }:
            continue
        relative = Path(record["relative_path"])
        content = (source / relative).read_bytes()
        if kind == "backtest_detail_bundle_json":
            # Test the indexed detail reader in isolation using saved real
            # detail rows and an equivalent rebased canonical reference.
            index = json.loads(content)
            index["payload"]["artifact_source_refs"] = [
                str(target / source_canonical.relative_to(source)) if Path(path) == source_canonical else path
                for path in index["payload"]["artifact_source_refs"]
            ]
            content = json.dumps(index, ensure_ascii=False).encode()
            record.update(size_bytes=len(content), content_hash="sha256:" + hashlib.sha256(content).hexdigest())
        path = target / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
    (target / package_path).parent.mkdir(parents=True)
    (target / package_path).write_text(json.dumps(package), encoding="utf-8")
    _write_isolated_worker(root)
    with _start_gateway(_ephemeral_ports(), tmp_path, repo_root=root) as gateway:
        _wait_for_worker(gateway)
        base = f"/api/app/backtests/{DETAIL_CASH_RUN}/{candidate}"
        _compare_result_read(gateway, base, native=True)
        _compare_result_read(gateway, base + "?projection=summary", native=True)


@pytest.mark.parametrize("suffix", ["", "?projection=summary"])
def test_cash_backtest_specialized_views_keep_worker_parity(gateway: Gateway, suffix: str) -> None:
    candidate = _committed_candidate(DETAIL_CASH_RUN)
    _wait_for_worker(gateway)
    _compare_result_read(
        gateway, f"/api/app/backtests/{DETAIL_CASH_RUN}/{candidate}{suffix}",
        native=False,
    )


def test_perpetual_backtest_live_section_keeps_worker_parity(gateway: Gateway) -> None:
    candidate = _committed_candidate(DETAIL_PERPETUAL_RUN)
    _wait_for_worker(gateway)
    _compare_result_read(
        gateway, f"/api/app/backtests/{DETAIL_PERPETUAL_RUN}/{candidate}/sections/perpetual_fills?page_size=5",
        native=False,
    )


@pytest.mark.parametrize("query", ["", "?include_benchmark=false&projection=basic"])
def test_fixed_parameter_matrix_matches_live_worker(gateway: Gateway, query: str) -> None:
    _committed_candidate(DETAIL_CASH_RUN)
    _wait_for_worker(gateway)
    path = f"/api/app/metrics/{DETAIL_CASH_RUN}/parameter-matrix{query}"
    _compare_result_read(gateway, path, native=True, fresh_timestamp=True)


def test_parameter_review_preview_preserves_worker_scoring_authority(
    gateway: Gateway,
) -> None:
    run_id = DETAIL_CASH_RUN
    _committed_candidate(run_id)
    _wait_for_worker(gateway)
    path = f"/api/app/metrics/{run_id}/parameter-matrix/review-preview"
    _compare_result_read(
        gateway, path, native=True, fresh_timestamp=True,
        payload={"acceptance": {"min_trade_count": 2}, "ranking": {"objective": "sharpe"}},
    )


@pytest.mark.parametrize(("family", "run", "suffix", "payload"), [
    *[("backtests", DETAIL_PERPETUAL_RUN, suffix, None) for suffix in (
        "perpetual-trade-report", "perpetual-equity-report", "account-benchmark-report",
        "perpetual-benchmark-report", "market-price-reference", "perpetual-price-chart", "export.csv",
    )],
    *[("backtests", DETAIL_CASH_RUN, suffix, None) for suffix in (
        "cash-analysis", "cash-analysis?view=summary", "cash-price-chart?symbol=VOO", "export.raw",
    )],
    ("candidate", DETAIL_PORTFOLIO_RUN, "detail", None),
    ("candidate", DETAIL_PORTFOLIO_RUN, "detail/raw", None),
    ("matrix", RANKED_MATRIX_RUN, "", None),
    ("matrix", RANKED_MATRIX_RUN, "?include_benchmark=false&projection=basic", None),
    ("matrix", RANKED_MATRIX_RUN, "/review-preview",
     {"acceptance": {"max_drawdown_floor": -1.0}, "ranking": {"profile": "performance_first"}}),
    ("matrix", RANKED_MATRIX_RUN, "/review-preview",
     {"acceptance": {"max_drawdown_floor": 0.0}, "ranking": {"profile": "drawdown_aware"}}),
])
def test_committed_result_response_matches_worker_and_serves_cold(
    gateway: Gateway, tmp_path: Path, family: str, run: str, suffix: str,
    payload: Mapping[str, object] | None,
) -> None:
    candidate = _committed_candidate(run)
    _wait_for_worker(gateway)
    method = "GET" if payload is None else "POST"
    if family == "backtests":
        path = f"/api/app/backtests/{run}/{candidate}/{suffix}"
    else:
        path = f"/api/app/metrics/{run}/parameter-matrix"
        path += f"/candidates/{candidate}/{suffix}" if family == "candidate" else suffix

    def read(port, headers=None):
        return _request(port, path, method=method, payload=payload, response_headers=headers)

    worker_headers: dict[str, str] = {}
    expected = read(gateway.worker_port, worker_headers)
    assert expected[0] == 200, (path, expected[2][:500])
    stored_timestamp = False
    if family == "matrix":
        matrix = json.loads(expected[2])
        assert matrix["availability"] == "available"
        stored_timestamp = not suffix and (
            datetime.fromisoformat(matrix["generated_at"]).timestamp() <= time.time() - 120
        )
        if "projection=basic" in suffix:
            assert matrix["benchmark_verification"] == "deferred"
        else:
            assert any(row["robust_score"] is not None for row in matrix["rows"])
        if payload is not None:
            assert matrix["ranking_config"]["profile"] == payload["ranking"]["profile"]
            floor = payload["acceptance"]["max_drawdown_floor"]
            assert matrix["pre_review_acceptance_config"]["max_drawdown_floor"] == floor
            assert {row["pre_review_status"] for row in matrix["rows"]} == {
                "pre_review_pass" if floor == -1.0 else "pre_review_fail"
            }
    for _ in range(4):
        headers: dict[str, str] = {}
        actual = read(gateway.port, headers)
        if headers.get(READ_SIDE_HEADER) == "native":
            break
        assert actual[0] == 200, (path, actual[2][:500])
    assert headers.get(READ_SIDE_HEADER) == "native", path

    dynamic_time = family == "matrix" or "price-chart" in suffix
    wire_headers = (
        "content-type", "content-length", "content-disposition", "accept-ranges",
        "last-modified", "etag", "vary", "x-candidate-id", "x-request-id", "x-request-hash",
        "x-artifact-content-hash", "x-artifact-byte-count", "transfer-encoding",
        "cache-control", "pragma", "expires", "content-security-policy", "x-content-type-options",
        "x-frame-options", "referrer-policy", "cross-origin-opener-policy",
    )

    def comparable(value):
        if not dynamic_time or stored_timestamp:
            return value
        match = re.search(rb'"generated_at":"([^"]+)"', value)
        assert match
        timestamp = datetime.fromisoformat(match[1].decode()).timestamp()
        now = time.time()
        # Windows Python and Rust can sample wall clocks at different resolutions.
        assert now - 120 < timestamp <= now + 0.1
        return value[:match.start(1)] + value[match.end(1):]

    def assert_parity(reply, headers):
        assert reply[:2] == expected[:2]
        assert comparable(reply[2]) == comparable(expected[2])
        assert headers.get(READ_SIDE_HEADER) == "native"
        assert {key: headers.get(key) for key in wire_headers} == {
            key: worker_headers.get(key) for key in wire_headers
        }

    assert_parity(actual, headers)
    samples = {gateway.worker_port: [], gateway.port: []}
    for _ in range(7):
        for port, measurements in samples.items():
            started = time.perf_counter()
            sample_headers: dict[str, str] = {}
            assert read(port, sample_headers)[0] == 200
            measurements.append(1000 * (time.perf_counter() - started))
            assert (sample_headers.get(READ_SIDE_HEADER) == "native") is (port == gateway.port)
    worker_ms, rust_ms = (median(values) for values in samples.values())
    print(f"Mission 19 {method} {path} {payload or ''} | {worker_ms:.3f} ms | {rust_ms:.3f} ms | {worker_ms / rust_ms:.2f}x")

    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path, worker_blocked=True) as cold:
            headers = {}
            assert_parity(read(cold.port, headers), headers)
            assert json.loads(_request(cold.port, HEALTH)[2])["python_worker_ready"] is False


def test_result_download_range_and_unavailable_export_keep_worker_parity(gateway: Gateway) -> None:
    candidate = _committed_candidate(DETAIL_CASH_RUN)
    _wait_for_worker(gateway)
    path = f"/api/app/backtests/{DETAIL_CASH_RUN}/{candidate}/export."
    worker_headers: dict[str, str] = {}
    rust_headers: dict[str, str] = {}
    headers = {"Range": "bytes=0-15"}
    worker = _request(gateway.worker_port, path + "raw", headers=headers, response_headers=worker_headers)
    actual = _request(gateway.port, path + "raw", headers=headers, response_headers=rust_headers)
    assert actual == worker
    assert actual[0] == 206
    assert rust_headers["content-range"] == worker_headers["content-range"]
    assert READ_SIDE_HEADER not in rust_headers
    _compare_result_read(gateway, path + "csv", native=False)


def test_committed_portfolio_candidate_matches_live_worker(
    committed_metrics_gateway: tuple[Gateway, Path],
) -> None:
    gateway, _ = committed_metrics_gateway
    candidate = _committed_candidate(DETAIL_PORTFOLIO_RUN)
    _compare_result_read(
        gateway, f"/api/app/metrics/{DETAIL_PORTFOLIO_RUN}/portfolio-runs/{candidate}", native=True,
    )


@pytest.mark.parametrize(
    ("query", "status"),
    [
        ({}, 200),
        ({"candidate_ids": "mission4_csv_sma:parameter_matrix:long_ma_5_short_ma_2", "point_limit": 100}, 200),
        ({"candidate_ids": (
            "mission4_csv_sma:parameter_matrix:long_ma_5_short_ma_3,"
            "mission4_csv_sma:parameter_matrix:long_ma_5_short_ma_2"
        ), "point_limit": 100, "include_benchmark": False}, 200),
        ({"candidate_ids": "missing", "include_benchmark": False}, 400),
        ({"candidate_ids": ",".join(["candidate"] * 9)}, 413),
    ],
)
def test_committed_metrics_series_matches_live_worker(
    committed_metrics_gateway: tuple[Gateway, Path], query: dict[str, str | int | bool], status: int,
) -> None:
    gateway, _ = committed_metrics_gateway
    path = "/api/app/metrics/20261208_8e2cf154a723/series"
    if query:
        path += "?" + urlencode(query)
    _assert_live_read_parity(gateway, path, native=True, expected_status=status)


def test_changed_metrics_series_shard_preserves_conflict(
    committed_metrics_gateway: tuple[Gateway, Path],
) -> None:
    gateway, app_root = committed_metrics_gateway
    run = "20261208_8e2cf154a723"
    directory = app_root / "chart_payloads" / run
    overview = json.loads((directory / "metrics_overview_payload.json").read_bytes())
    candidate = overview["series"][0]
    shard = directory / "shared_series" / f"{candidate['data_ref']['series_id']}.json"
    path = f"/api/app/metrics/{run}/series?" + urlencode({"candidate_ids": candidate["backtest_id"]})
    _assert_live_read_parity(gateway, path, native=True)
    original = shard.read_bytes()
    shard.write_bytes(original + b" ")
    try:
        _assert_live_read_parity(gateway, path, native=False, expected_status=409)
    finally:
        shard.write_bytes(original)


@pytest.mark.parametrize("include_benchmark", [True, False])
def test_committed_cash_series_matches_live_worker(gateway: Gateway, include_benchmark: bool) -> None:
    run = "20261208_122e164f6771"
    package = REPO_ROOT / "outputs/app/result_packages" / f"{run}.json"
    if not package.is_file() or not any(
        item["artifact_type"] == "metrics_overview_payload_json"
        for item in json.loads(package.read_bytes())["artifacts"]
    ):
        pytest.skip("Committed real cash overview index is unavailable")
    query = urlencode({
        "candidate_ids": "voo_gld_momentum90_sma250_rotation_yfinance_example:single_backtest:fixed",
        "point_limit": 100,
        "include_benchmark": include_benchmark,
    })
    _wait_for_worker(gateway)
    _assert_live_read_parity(gateway, f"/api/app/metrics/{run}/series?{query}", native=True)


def test_copilot_models_run_natively_without_python(
    gateway_without_python: Gateway, tmp_path: Path
) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api.copilot import build_copilot_router
    from app.copilot.secret_store import CopilotSecretStore
    from app.copilot.service import CopilotService

    gateway = gateway_without_python
    path = "/api/app/copilot/models"
    key = "catalog-test-secret"
    app = FastAPI()
    store = CopilotSecretStore(tmp_path / "copilot")
    copilot = CopilotService(repo_root=REPO_ROOT, secret_store=store)
    app.include_router(build_copilot_router(repo_root=REPO_ROOT, copilot_service=copilot))
    requests: list[tuple[str, str | None, str | None, str | None]] = []

    class Provider(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            requests.append((
                self.path, self.headers.get("Authorization"),
                self.headers.get("x-api-key"), self.headers.get("anthropic-version"),
            ))
            responses = {
                "/v1/models": (200, {"data": [
                    {"id": "text-embedding-3", "created": 900},
                    {"id": "whisper-2", "created": 800},
                    {"id": "gpt-9-chat", "created": 500},
                    {"id": "gpt-10-chat", "created": 500},
                    {"id": "gpt-8-chat", "created": 400},
                    {"id": key},
                ]}),
                "/anthropic/models": (200, {"data": [
                    {"id": "claude-9", "display_name": f"echo {key}", "created_at": "2025-01-01T00:00:00Z"},
                    {"id": "claude-10", "display_name": "Claude", "created_at": "2026-01-01T00:00:00Z"},
                ]}),
                "/api/tags": (200, {"models": [
                    {"name": "local-embed", "modified_at": "2026-02-01T00:00:00Z"},
                    {"name": "local-chat-2", "modified_at": "2025-01-01T00:00:00Z"},
                    {"name": "local-chat-3", "modified_at": "2026-01-01T00:00:00Z"},
                ]}),
                "/empty/api/tags": (200, {"models": []}),
                "/fallback/v1/models": (200, {"data": [{"id": "fallback"}]}),
                "/redirect/models": (302, {"message": key}),
            }
            status, value = responses.get(self.path, (404, {"message": key}))
            body = json.dumps(value).encode()
            self.send_response(status)
            if status == 302:
                self.send_header("Location", "/v1/models")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    def check(payload: dict[str, str], status: int = 200) -> dict:
        native_status, _, raw = _request(gateway.port, path, method="POST", payload=payload)
        assert native_status == status, raw
        assert key.encode() not in raw
        python = TestClient(app).post(path, json=payload)
        assert python.status_code == status
        assert key not in python.text
        result = json.loads(raw)
        if status == 200:
            assert result == python.json()
        return result

    assert check({"provider_id": "openai"}) == {
        "ok": False,
        "requires_key": True,
        "provider_id": "openai",
        "models": [],
        "source": "unconfigured",
        "message": "Enter API key to detect available models.",
    }
    check({"provider_id": "custom", "base_url": "file:///test", "api_key": key}, 400)
    check({"provider_id": key, "api_key": key}, 400)
    check({"provider_id": "openai", "api_key": key * 40}, 422)
    try:
        store.set_api_key("openai", key)
    except OSError as exc:
        if sys.platform != "win32" or str(exc) != "Windows DPAPI CryptProtectData failed":
            raise
        store.config_dir.mkdir(parents=True, exist_ok=True)
        (store.config_dir / "copilot-secrets.json").write_text(json.dumps({"openai": {
            "scheme": "file_0600_b64_v1",
            "ciphertext": base64.b64encode(key.encode()).decode(),
        }}), encoding="utf-8")

    with http.server.ThreadingHTTPServer((HOST, 0), Provider) as provider:
        service = Thread(target=provider.serve_forever, daemon=True)
        service.start()
        origin = f"http://{HOST}:{provider.server_port}"
        try:
            openai = check({"provider_id": "openai", "base_url": f"{origin}/v1"})
            assert [model["id"] for model in openai["models"]] == [
                "gpt-10-chat", "gpt-9-chat", "gpt-8-chat", "text-embedding-3", "whisper-2",
            ]
            assert check({"provider_id": "anthropic", "base_url": f"{origin}/anthropic", "api_key": key})[
                "models"
            ] == [{"id": "claude-10", "label": "Claude"}, {"id": "claude-9", "label": "claude-9"}]
            ollama = check({"provider_id": "ollama", "base_url": f"{origin}/v1"})
            assert [model["id"] for model in ollama["models"]] == [
                "local-chat-3", "local-chat-2", "local-embed",
            ]
            empty = check({"provider_id": "ollama", "base_url": f"{origin}/empty/v1"})
            assert empty["source"] == "live" and empty["models"] == []
            assert check({"provider_id": "ollama", "base_url": f"{origin}/fallback/v1"})[
                "models"
            ] == [{"id": "fallback", "label": "fallback"}]
            assert check({"provider_id": "custom", "base_url": f"{origin}/fallback/v1"})[
                "models"
            ] == [{"id": "fallback", "label": "fallback"}]
            unavailable = check({"provider_id": "custom", "base_url": f"{origin}/redirect", "api_key": key})
            assert unavailable["source"] == "unavailable" and unavailable["models"] == []
        finally:
            provider.shutdown()
            service.join(timeout=5)
    assert requests.count(("/v1/models", f"Bearer {key}", None, None)) == 2
    assert requests.count(("/anthropic/models", None, key, "2023-06-01")) == 2
    assert requests.count(("/api/tags", None, None, None)) == 2
    assert requests.count(("/empty/api/tags", None, None, None)) == 2
    assert requests.count(("/fallback/api/tags", None, None, None)) == 2
    assert requests.count(("/fallback/v1/models", None, None, None)) == 4
    assert requests.count(("/redirect/models", f"Bearer {key}", None, None)) == 2
    assert len(requests) == 16
    assert json.loads(_request(gateway.port, HEALTH)[2])["python_worker_ready"] is False
    assert not _python_children(gateway.pid)


def test_copilot_chat_validates_natively(gateway_without_python: Gateway, gateway: Gateway) -> None:
    from app.mcp.server import TOOLS_SCHEMA, _validate_strategy_config_locally

    config_path = "backtester/contracts/strategy/examples/strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json"
    expected = _validate_strategy_config_locally(config_path=config_path, repo_root=REPO_ROOT)
    assert expected["valid"] is True
    requests: list[tuple[str, str | None, dict[str, object]]] = []

    class Provider(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((self.path, self.headers.get("User-Agent"), payload))
            if len(requests) == 1:
                message = {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "type": "function",
                            "id": "validate_1",
                            "function": {
                                "name": "lo2cin4bt_validate_config",
                                "arguments": json.dumps({"config_path": config_path}),
                            },
                        }
                    ],
                }
            else:
                message = {"role": "assistant", "content": "Validation finished."}
            body = json.dumps({"choices": [{"message": message}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with http.server.ThreadingHTTPServer((HOST, 0), Provider) as provider:
        service = Thread(target=provider.serve_forever, daemon=True)
        service.start()
        try:
            config = {"provider_id": "custom", "base_url": f"http://{HOST}:{provider.server_port}/v1"}
            status, _, body = _request(
                gateway_without_python.port, COPILOT_CONFIG, method="PUT", payload=config,
            )
            assert status == 200 and json.loads(body)["model"] == "", body
            for action, payload in (
                ("test", {}),
                ("chat", {"messages": [{"role": "user", "content": "Hello"}]}),
            ):
                status, _, body = _request(
                    gateway_without_python.port, f"/api/app/copilot/{action}", method="POST", payload=payload,
                )
                assert status == 400, body
                assert json.loads(body)["detail"] == "Please detect or enter a model ID first."
            assert not requests
            status, _, body = _request(
                gateway_without_python.port, COPILOT_CONFIG, method="PUT",
                payload={**config, "model": "test-chat"},
            )
            assert status == 200, body
            status, _, body = _request(
                gateway_without_python.port,
                "/api/app/copilot/chat",
                method="POST",
                payload={"messages": [{"role": "user", "content": "Validate the built-in strategy"}]},
            )
            assert status == 200, body
        finally:
            provider.shutdown()
            service.join(timeout=5)

    result = json.loads(body)
    assert result["reply"] == "Validation finished."
    assert result["tool_events"][0]["ok"] is True, result
    assert len(requests) == 2
    assert all(path == "/v1/chat/completions" for path, _, _ in requests)
    assert all(agent == "lo2cin4bt/2.4.0 (byok-copilot)" for _, agent, _ in requests)
    assert requests[0][2]["tools"] == [
        {
            "type": "function",
            "function": {
                "name": tool["name"],
                "description": tool["description"],
                "parameters": tool["inputSchema"],
            },
        }
        for tool in TOOLS_SCHEMA
    ]
    second_payload = requests[1][2]
    messages = second_payload["messages"]
    assert isinstance(messages, list)
    assert messages[-1]["tool_call_id"] == "validate_1"
    assert json.loads(messages[-1]["content"]) == expected
    _wait_for_worker(gateway)
    for path in ("/api/app/internal/copilot/validate-config", "/api/app/internal/%63opilot/validate-config"):
        assert _request(
            gateway.port,
            path,
            method="POST",
            payload={"config_path": config_path},
            headers={"x-lo2cin4bt-worker-tool": "validate-config"},
        )[0] == 404
def test_native_benchmark_import_exact_files_without_python(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tests.test_composition_benchmark_import import retained_certificate

    root = tmp_path / "repo"
    app_root = root / "outputs/app"
    envelope, _ = retained_certificate(app_root)
    path = "/api/app/compositions/benchmarks/import"
    catalog = path.removesuffix("import") + "catalog"
    monkeypatch.setenv("CARGO_TARGET_DIR", str(REPO_ROOT.parent / ".cache/rust-target"))
    invalid = [b"{", b"{} ", json.dumps({"schema_version": "unrecognized"}).encode(),
               b" " * (12 * 1024 * 1024), b" " * (12 * 1024 * 1024 + 1)]
    _write_isolated_worker(root)
    with _start_gateway(_ephemeral_ports(), tmp_path / "reference", repo_root=root) as gateway:
        _wait_for_worker(gateway)
        worker = gateway.worker_port
        expected = _request(worker, path, method="POST", payload=envelope)
        assert expected[0] == 200, expected[2]
        benchmark_id = json.loads(expected[2])["benchmark"]["benchmark_id"]
        select = path.removesuffix("import") + benchmark_id + "/selection"
        package_dir = app_root / "benchmark_imports" / benchmark_id
        artifact = package_dir / "canonical.parquet"
        expected_catalog, expected_selection = [_request(worker, endpoint) for endpoint in (catalog, select)]
        expected_errors = [_request(worker, path, method="POST", payload=payload) for payload in invalid]
        python_ms = []
        for _ in range(7):
            started = time.perf_counter()
            assert _request(worker, path, method="POST", payload=envelope) == expected
            python_ms.append((time.perf_counter() - started) * 1000)
        original = artifact.read_bytes()
        try:
            artifact.write_bytes(original + b"tampered")
            tampered = _request(worker, path, method="POST", payload=envelope)
            assert tampered[0] == 409
        finally:
            artifact.write_bytes(original)
    reference_files = {file.name: file.read_bytes() for file in package_dir.iterdir()}
    package_dir.rename(tmp_path / "fastapi-reference")
    ports = _ephemeral_ports()
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path, worker_blocked=True, repo_root=root) as gateway:
            assert not json.loads(gateway.health_body)["python_worker_ready"]
            def submit(_: int) -> tuple[int, str, bytes]:
                headers: dict[str, str] = {}
                result = _request(gateway.port, path, method="POST", payload=envelope, response_headers=headers)
                assert headers[READ_SIDE_HEADER] == "native"
                return result

            with ThreadPoolExecutor(max_workers=2) as pool:
                imports = list(pool.map(submit, range(2)))
            for status, _, body in imports:
                assert (status, json.loads(body)) == (expected[0], json.loads(expected[2]))
            assert {file.name: file.read_bytes() for file in package_dir.iterdir()} == reference_files
            for endpoint, reference in [(catalog, expected_catalog), (select, expected_selection)]:
                status, _, body = _request(gateway.port, endpoint)
                assert (status, json.loads(body)) == (reference[0], json.loads(reference[2]))
            for payload, reference in zip(invalid, expected_errors, strict=True):
                status, _, body = _request(gateway.port, path, method="POST", payload=payload)
                assert (status, json.loads(body)) == (reference[0], json.loads(reference[2]))
            rust_ms = []
            for _ in range(7):
                started = time.perf_counter()
                status, _, body = _request(gateway.port, path, method="POST", payload=envelope)
                assert (status, json.loads(body)) == (200, json.loads(expected[2]))
                rust_ms.append((time.perf_counter() - started) * 1000)
            print(f"Mission 22 benchmark warm dedup | FastAPI {median(python_ms):.3f} ms | Rust {median(rust_ms):.3f} ms")
            artifact.write_bytes(original + b"tampered")
            status, _, body = _request(gateway.port, path, method="POST", payload=envelope)
            assert (status, json.loads(body)) == (tampered[0], json.loads(tampered[2]))
            assert artifact.read_bytes() == original + b"tampered"


@pytest.mark.parametrize("provider", ["csv", "parquet"])
def test_unified_market_data_ingress_cli_matches_app_contracts(tmp_path: Path, provider: str) -> None:
    import pandas as pd
    from jsonschema import Draft202012Validator

    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    manifest = json.loads(
        (REPO_ROOT / "backtester/contracts/runtime/examples/market-data-bundle-v3.example.json").read_bytes()
    )
    manifest["reference_streams"] = []
    manifest["calendars"].pop("XKRX")
    manifest["tables"]["session_windows"].pop("XKRX")
    manifest["tables"]["reference_rows"] = {}
    manifest["tables"]["eligibility_mapping"] = None
    manifest["lineage"]["references"] = {}
    manifest["lineage"]["source_units"] = {
        key: manifest["lineage"]["source_units"][key] for key in ("execution_rows", "session_windows.XNYS")
    }
    connector = f"{provider}_rust_v1"
    manifest["execution_stream"].update(
        provider_id=provider, connector_id=connector, symbols=["AAA"], price_basis="raw",
        timestamp_semantics={"timestamp_convention": "bar_close", "interval_boundary": "left_open_right_closed",
                             "availability_policy": "bar_close"},
    )
    manifest["lineage"]["execution"]["connector_id"] = connector
    field_paths = {}
    dates = ["2024-03-08", "2024-03-11", "2024-07-03", "2024-07-05"]
    for name, value in {"open": 100., "high": 110., "low": 90., "close": 105., "volume": 1000.}.items():
        path = tmp_path / f"{name}.{provider}"
        frame = pd.DataFrame({"Time": dates, "AAA": [value] * len(dates)})
        if provider == "csv":
            frame.to_csv(path, index=False)
        else:
            frame.to_parquet(path, index=False)
        field_paths[name] = {"path": str(path), "format": provider, "time_column": "Time"}
    calendar = manifest["calendars"]["XNYS"]
    result = _ENGINE_SERVICE_CLIENT.request(
        "execute",
        {
            "schema_version": "desktop_market_data_ingress.v1",
            "run_id": "mission24-ingress",
            "module": "autorunner",
            "output_dir": str(tmp_path / "published"),
            "batch_rows": 2,
            "draft_manifest": manifest,
            "session_window_authority": {
                "calendar_id": "XNYS",
                "rules_version": calendar["rules_version"],
                "logical_rows_hash": calendar["logical_rows_hash"],
                "table_path": str(REPO_ROOT / "tests/fixtures/v230/cross-market-replay-v1/tables/session_windows_xnys.parquet"),
            },
            "source": {
                "provider": provider,
                "request": {
                    "schema_version": f"{provider}_market_data_ingress_request.v1",
                    "source_identity": {"source_id": "execution_1d", "provider_id": provider, "connector_id": connector},
                    "mode": "wide_ohlcv",
                    "field_paths": field_paths,
                    "max_decoded_batch_bytes": 64 * 1024 * 1024,
                    "cancellation": {"token_id": "mission24-ingress", "checkpoint": "between_batches"},
                },
            },
        },
        operation="desktop_market_data_ingress",
        timeout=30,
    )
    assert result["status"] == "completed"
    for key, filename in [
        ("dataloader_health", "dataloader-health-v1.schema.json"),
        ("data_lineage_manifest", "data-lineage-manifest-v1.schema.json"),
    ]:
        schema = json.loads((REPO_ROOT / "app/contracts" / filename).read_bytes())
        Draft202012Validator(schema).validate(json.loads(Path(result[key]).read_bytes()))
    lineage = json.loads(Path(result["data_lineage_manifest"]).read_bytes())
    for link in [lineage["consumed_data_snapshot"], *lineage["linked_artifacts"]]:
        assert link["content_hash"] == "sha256:" + hashlib.sha256(Path(link["path"]).read_bytes()).hexdigest()
    bundle = json.loads((Path(result["bundle_root"]) / "manifest.json").read_bytes())
    assert bundle["seal"]["content_hash"] == result["content_hash"]
    assert bundle["tables"]["execution_rows"]["row_count"] == len(dates)


@pytest.mark.parametrize(
    ("feature", "code"),
    [("python_extension", "python_extension"), ("broker_sdk", "broker_sdk"),
     ("unsupported_provider", "provider_contract"), ("rolling", "workflow_contract")],
)
def test_desktop_backtest_worker_boundary(feature: str, code: str) -> None:
    from runtime_transport.engine_service_client import EngineServiceError
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    config = json.loads(
        (REPO_ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json").read_bytes()
    )
    if feature == "python_extension":
        config["data"]["provider"] = "csv"
        config["computed_fields"][0]["op"] = "extension.dual-threshold.confirm"
    elif feature == "broker_sdk":
        config["data"]["provider"] = "ibkr"
    elif feature == "rolling":
        config["data"]["provider"] = "csv"
        config["platform"]["workflow_id"] = "rolling_validation"
    else:
        config["data"]["provider"] = "unsupported"
    if feature in {"unsupported_provider", "rolling"}:
        with pytest.raises(EngineServiceError, match=code):
            _ENGINE_SERVICE_CLIENT.request(
                "execute", {"content": json.dumps(config)}, operation="desktop_backtest_execute",
            )
        return
    result = _ENGINE_SERVICE_CLIENT.request(
        "execute", {"content": json.dumps(config)}, operation="desktop_backtest_execute",
    )
    assert result["status"] == "fallback_required"
    assert result["code"] == code
    assert result["reason"]


def test_bundled_candidate_order_matches_python_compiler() -> None:
    from autorunner.ConfigLoader_autorunner import ConfigLoader
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester

    runner = UnifiedBacktestRunnerBacktester()
    examples = REPO_ROOT / "backtester/contracts/strategy/examples"
    prefix = "btcusdt_binance_1m_sma_wide_matrix_example:parameter_matrix:"
    sma = json.loads((examples / "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json").read_bytes())
    monthly = json.loads((examples / "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json").read_bytes())

    def candidate_ids(config):
        prepared = ConfigLoader().prepare_native_strategy(config, "bundled-order.json")
        request = prepared.engine_request
        variants = runner._portfolio_variants_for_workflow(
            portfolio_config=runner._portfolio_config_from_normalized(config), raw_config=config,
        )
        return [item["strategy"]["strategy_id"] for item in runner._resolved_engine_requests_for_variants(
            engine_request=request, variants=variants,
        )]

    assert candidate_ids(sma) == [f"{prefix}long_ma_200_short_ma_10"]
    del sma["combo_limits"]["execution_selection"]
    assert candidate_ids(sma) == [f"{prefix}long_ma_{long}_short_ma_{short}"
                                  for short in range(10, 101, 10) for long in range(200, 301, 10)]
    request = build_engine_request(monthly)
    assert request["data_requirements"]["provider"] == "coinbase"
    assert request["simulation"]["account"]["account_type"] == "cash"
    assert candidate_ids(monthly) == ["btcusd_monthly_nth_weekday_same_session_coinbase_example:parameter_matrix:month_week_1_weekday_monday"]
    expected_counts = {
        "btcusdt_binance_1m_drop_hold": 2,
        "btcusdt_binance_1m_sma_wide_matrix_example": 1,
        "btcusd_monthly_nth_weekday_same_session_coinbase_example": 1,
        "kospi_sndk_yfinance_daily_same_session_example": 1,
        "qqq_tlt_gld_monthly_hedge_overlay_yfinance_example": 1,
        "qqq_daily_sma_cross_yfinance_example": 20,
        "spy_qqq_monthly_pair_spread_yfinance_example": 1,
        "us_etf_selection_timing_momentum_sma_yfinance_example": 1,
        "us_sector_etf_monthly_12_1_long_short_rotation_example": 1,
        "voo_gld_momentum90_sma250_rotation_yfinance_example": 1,
        "vti_avuv_vxus_sgol_dbmf_fixed_weights_yearly_rebalance_yfinance_example": 1,
    }
    matrix_suffixes = {
        "btcusdt_binance_1m_drop_hold": [f"entry_drop_pct_1p0_hold_bars_{bars}" for bars in (1, 20)],
        "btcusdt_binance_1m_sma_wide_matrix_example": ["long_ma_200_short_ma_10"],
        "btcusd_monthly_nth_weekday_same_session_coinbase_example": ["month_week_1_weekday_monday"],
        "qqq_daily_sma_cross_yfinance_example": [
            f"long_ma_{long}_short_ma_{short}"
            for short in (20, 30, 40, 50)
            for long in (120, 150, 180, 210, 240)
        ],
    }
    counts = {}
    for path in sorted(examples.glob("strategy-run-*.json")):
        config = json.loads(path.read_bytes())
        base = config["metadata"]["strategy_id"]
        ids = candidate_ids(config)
        counts[base] = len(ids)
        if config["platform"]["workflow_id"] == "single_backtest":
            assert ids == [f"{base}:single_backtest:fixed"]
        else:
            assert ids == [f"{base}:parameter_matrix:{suffix}" for suffix in matrix_suffixes[base]]
    assert counts == expected_counts


@contextmanager
def _mock_cash_market_data(pause, *, price_cycle=71) -> Iterator[str]:
    from datetime import UTC, timedelta
    from urllib.parse import parse_qs, unquote, urlsplit

    import exchange_calendars as xcals
    import pandas as pd

    calendars = {name: xcals.get_calendar(name) for name in ("XNYS", "XKRX")}

    class CashHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_args):
            pass

        def do_GET(self):
            pause.block_if_enabled()
            request = urlsplit(self.path)
            query = {key: values[0] for key, values in parse_qs(request.query).items()}
            if request.path == "/products/BTC-USD/candles":
                start, end = (datetime.fromisoformat(query[key]) for key in ("start", "end"))
                assert query["granularity"] == "86400"
                candles = []
                for day in range((end - start).days):
                    timestamp = start + timedelta(days=day)
                    close = 45_000 + timestamp.toordinal() % 200
                    candles.append([int(timestamp.timestamp()), close - 20, close + 20, close - 2, close, 100])
                result = list(reversed(candles))
            else:
                assert request.path.startswith("/v8/finance/chart/")
                symbol = unquote(request.path.rsplit("/", 1)[-1])
                assert query["events"] == "div,splits" and query["interval"] == "1d"
                start, end = (datetime.fromtimestamp(int(query[key]), UTC) for key in ("period1", "period2"))
                calendar = calendars["XKRX" if symbol == "^KS11" else "XNYS"]
                timezone = "Asia/Seoul" if symbol == "^KS11" else "America/New_York"
                dates = calendar.sessions_in_range(pd.Timestamp(start.date()), pd.Timestamp(end.date()))
                opens = [calendar.session_open(day) for day in dates]
                opens = [stamp for stamp in opens if start <= stamp < end]
                seed = sum(map(ord, symbol)) % 17
                prices = [100 + seed + (stamp.date().toordinal() % price_cycle) for stamp in opens]
                timestamps = [int(stamp.timestamp()) for stamp in opens]
                dividends = {str(timestamp): {"date": timestamp, "amount": 0.25}
                             for timestamp, stamp in zip(timestamps, opens, strict=True)
                             if symbol != "^KS11" and stamp.date().isoformat() == "2025-03-03"}
                result = {"chart": {"error": None, "result": [{
                    "meta": {"symbol": symbol, "currency": "KRW" if symbol == "^KS11" else "USD",
                             "exchangeTimezoneName": timezone},
                    "timestamp": timestamps,
                    "indicators": {"quote": [{"open": prices, "high": [p + 2 for p in prices],
                                              "low": [p - 2 for p in prices], "close": prices,
                                              "volume": [1_000_000] * len(prices)}],
                                   "adjclose": [{"adjclose": prices}]},
                    "events": {"dividends": dividends, "splits": {}},
                }]}}
            body = json.dumps(result).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

    with http.server.ThreadingHTTPServer((HOST, 0), CashHandler) as server:
        assert server.server_port not in {2424, 2425}
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://{HOST}:{server.server_port}"
        finally:
            server.shutdown()
            thread.join(timeout=5)


@pytest.mark.parametrize(("scenario", "example"), [
    ("yahoo", "us-etf-yfinance-daily-selection-timing-momentum-sma"),
    ("qqq-matrix", "qqq-yfinance-daily-sma-cross-matrix"),
    ("coinbase", "btcusdt-binance-monthly-nth-weekday-same-session-matrix"),
    ("cross-exchange", "kospi-sndk-yfinance-daily-same-session"),
])
def test_cold_native_cash_matches_python_autorunner(tmp_path, monkeypatch, scenario, example):
    from threading import Event

    import pyarrow.parquet as pq
    from websockets.sync.client import connect

    from app.api.service import AppAPIService
    from app.runtime.result_package import ResultPackageStore
    from app.runtime.runtime import AppRuntimeService
    from app.runtime.runtime_support import _autorunner_data_loader_cls
    from backtester.EngineRequest_backtester import engine_request_hash
    from dataloader.market_data_bundle import MarketDataBundleV3
    from dataloader.connectors import yfinance_connector
    from runtime_contracts.windows_path_io import io_path
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    original = REPO_ROOT / "backtester/contracts/strategy/examples" / f"strategy-run-{example}-example.json"
    config = json.loads(original.read_bytes())
    if scenario == "yahoo":
        config["data"].update(start_date="2024-01-02", end_date="2025-03-15")
    elif scenario == "qqq-matrix":
        config["data"].update(start_date="2024-01-02", end_date="2025-04-17")
    elif scenario == "coinbase":
        config["data"].update(start_date="2025-01-01", end_date="2025-05-01")
    repo = tmp_path / "native"
    workspace = repo / "workspace/runs"
    workspace.mkdir(parents=True)
    path = workspace / original.name
    path.write_text(json.dumps(config), encoding="utf-8")
    shutil.copytree(REPO_ROOT / "plotter/web/dist", repo / "plotter/web/dist")
    app = repo / "outputs/app"
    core = REPO_ROOT.parent / ".cache/rust-target"
    monkeypatch.setenv("CARGO_TARGET_DIR", str(core))
    monkeypatch.setenv("LO2CIN4BT_RUST_PROFILE", "release")
    release = REPO_ROOT.parent / ".cache/tauri-target" / WINDOWS_TARGET / "release/lo2cin4bt-desktop.exe"
    assert release.is_file()
    ports = _ephemeral_ports()
    class Pause:
        enabled = Event()
        reached = Event()
        resumed = Event()

        def block_if_enabled(self):
            if self.enabled.is_set():
                self.reached.set()
                self.resumed.wait(timeout=25)

    pause = Pause()
    cash_reports = {}
    benchmarks = {}
    price_charts = {}
    with _mock_cash_market_data(pause) as url, socket.socket() as blocked:
        blocked.bind((HOST, ports[1]))
        blocked.listen()
        monkeypatch.setenv("LO2CIN4BT_YAHOO_BASE_URL", url)
        monkeypatch.setenv("LO2CIN4BT_COINBASE_BASE_URL", url)
        with _start_gateway(ports, tmp_path / "cold", worker_blocked=True, repo_root=repo,
                            binary=release, no_script_runtimes=True) as gateway:
            assert json.loads(gateway.health_body)["python_worker_ready"] is False
            status, _, body = _request(gateway.port, "/api/app/batches", method="POST",
                                       payload={"module": "autorunner", "config_paths": [str(path)]})
            assert status == 200, body
            batch = json.loads(body)["batch_id"]
            origin = f"http://{HOST}:{gateway.port}"
            with connect(f"ws://{HOST}:{gateway.port}/api/app/batches/{batch}/stream", origin=origin) as stream:
                deadline = time.monotonic() + 120
                while time.monotonic() < deadline:
                    event = json.loads(stream.recv(timeout=30))
                    if event["type"] == "batch_status":
                        assert event["status"] not in {"failed", "canceled"}, (event, gateway.log.read_text(errors="replace"))
                    if event["type"] in {"job_finished", "job_failed", "job_canceled"}:
                        assert event["type"] == "job_finished", event
                        run = event["run_id"]
                        break
                else:
                    pytest.fail("Native cash batch did not finish")
            package = ResultPackageStore(app).load_committed(run)
            ids = [row["candidate_id"] for row in package["candidates"]]

            def native_read(route):
                headers = {}
                status, _, body = _request(gateway.port, route, response_headers=headers)
                assert status == 200 and headers.get(READ_SIDE_HEADER) == "native", (route, headers, body)
                return json.loads(body)

            native_overview = native_read(f"/api/app/metrics/{run}/overview")
            assert [row["backtest_id"] for row in native_overview["rows"]] == sorted(ids)
            selected = urlencode({"candidate_ids": ",".join(ids[:8])})
            assert native_read(f"/api/app/metrics/{run}/series?{selected}")["series"]
            assert native_read(f"/api/app/ai-readable/{run}")["run_id"] == run
            if scenario in {"coinbase", "qqq-matrix"}:
                native_matrix = native_read(f"/api/app/metrics/{run}/parameter-matrix")
                assert sorted(row["backtest_id"] for row in native_matrix["rows"]) == sorted(ids)
            else:
                assert native_read(f"/api/app/metrics/{run}/parameter-matrix")["source_row_count"] == 1
            for candidate in ids:
                detail = f"/api/app/backtests/{run}/{quote(candidate, safe='')}"
                assert native_read(detail)["backtest_id"] == candidate
                cash_reports[candidate] = native_read(detail + "/cash-analysis")
                assert cash_reports[candidate]["equity"]["available"]
                chart = native_read(detail + "/cash-price-chart")
                assert chart["price_chart"]["candidate_id"] == candidate
                assert chart["instruments"] == sorted(config["universe"]["symbols"])
                assert chart["price_chart"]["instrument"] == chart["instruments"][0]
                price_charts[candidate] = chart["price_chart"]
                assert native_read(detail + "/market-price-reference")["candidate_id"] == candidate
                benchmarks[candidate] = native_read(detail + "/account-benchmark-report")
                assert benchmarks[candidate]["available"]
            if scenario == "yahoo" and sys.platform == "win32":
                screenshot = _capture_native_screenshot(gateway, repo, run, ids[0])
                assert screenshot["files"]
            if scenario == "yahoo":
                pause.enabled.set()
                try:
                    status, _, body = _request(gateway.port, "/api/app/batches", method="POST",
                                               payload={"module": "autorunner", "config_paths": [str(path)]})
                    assert status == 200, body
                    pending = json.loads(body)["batch_id"]
                    assert pause.reached.wait(timeout=20), "Canceled run never reached its provider"
                    cancel = f"/api/app/batches/{pending}"
                    status, _, body = _request(gateway.port, cancel + "/cancel", method="POST", payload={})
                    assert status == 200, body
                finally:
                    pause.resumed.set()
                with connect(f"ws://{HOST}:{gateway.port}{cancel}/stream", origin=origin) as stream:
                    snapshot = json.loads(stream.recv(timeout=10))
                    if snapshot["batch"]["status"] != "canceled":
                        for _ in range(100):
                            event = json.loads(stream.recv(timeout=10))
                            if event["type"] == "batch_status" and event["status"] == "canceled":
                                break
                            if event["type"] in {"job_finished", "job_failed", "job_canceled"}:
                                assert event["type"] == "job_canceled", event
                                break
                        else:
                            pytest.fail("Running cash cancellation had no terminal event")
                for committed in ("run_registry", "result_packages", "artifact_manifests", "stage_status"):
                    assert {item.stem for item in (app / committed).glob("*.json")} == {run}
                assert {item.name for item in (app / "run_snapshots").iterdir()} == {run}
            assert not _python_children(gateway.pid)

    registry = json.loads((app / "run_registry" / f"{run}.json").read_bytes())
    sealed = Path(registry["market_data_bundle_manifest"])
    source = json.loads(Path(io_path(sealed)).read_bytes())
    assert source["tables"]["cash_execution_evidence"]["row_count"] == source["tables"]["execution_rows"]["row_count"]
    if scenario == "cross-exchange":
        assert set(source["calendars"]) == {"XNYS", "XKRX"}
        assert source["tables"]["reference_rows"]["kospi_close"]["row_count"] > 0
    python_repo = tmp_path / "python"
    service = AppRuntimeService(python_repo, product_root=REPO_ROOT)
    python_path = service.workspace["runs"] / path.name
    python_path.write_bytes(path.read_bytes())
    native_bound = json.loads((app / "run_snapshots" / run / "bound_engine_request.json").read_bytes())
    native_request = native_bound[0] if isinstance(native_bound, list) else native_bound
    source_manifests = [(sealed, source)]
    source_prefix = f"run_snapshots/{run}/managed_artifacts/benchmark_accounts/source/market_data_bundle/"
    for record in package["artifacts"]:
        relative = record["relative_path"]
        if relative.startswith(source_prefix) and relative.endswith("/manifest.json"):
            manifest = app / relative
            source_manifests.append((manifest, json.loads(Path(io_path(manifest)).read_bytes())))

    def verify_mock_instrument(symbol, currency, timezone):
        path, manifest = next((path, item) for path, item in source_manifests
                              if item["execution_stream"]["symbols"] == [symbol])
        binding = manifest["tables"]["stock_basis_action_evidence"]["stock_price_basis_policy"]
        receipt, = binding["source_cache_units"]
        raw = Path(io_path(receipt["path"])).read_bytes()
        assert receipt["sha256"] == hashlib.sha256(raw).hexdigest()
        meta = json.loads(raw)["chart"]["result"][0]["meta"]
        assert (meta["symbol"], meta["currency"], meta["exchangeTimezoneName"]) == (symbol, currency, timezone)
        assert Path(io_path(path)).is_file()

    def replay(_loader, request, *, output_root, **_options):
        path, manifest = next((path, item) for path, item in source_manifests
                              if item["execution_stream"]["symbols"] == request["data_requirements"]["symbols"])
        dest = output_root / manifest["bundle_id"]
        shutil.copytree(io_path(path.parent), io_path(dest))
        capability = request["simulation"]["cash_quantity_capability"]
        if path == sealed:
            bound_capability = native_request["simulation"]["cash_quantity_capability"]
            for key in ("stock_price_basis_policy", "instrument_policies"):
                if key in bound_capability:
                    capability[key] = bound_capability[key]
        else:
            binding = manifest["tables"]["stock_basis_action_evidence"]["stock_price_basis_policy"]
            capability["stock_price_basis_policy"] = binding
            capability["instrument_policies"] = {
                symbol: {"stock_price_basis_policy": binding, "corporate_actions": capability["corporate_actions"]}
                for symbol in request["data_requirements"]["symbols"]
            }
        request["request_hash"] = engine_request_hash(request)
        bundle = MarketDataBundleV3.open(io_path(dest / "manifest.json"))
        bundle.validate_against_engine_request(request)
        return bundle

    with monkeypatch.context() as scoped:
        scoped.setattr(_autorunner_data_loader_cls(), "load_market_data_bundle", replay)
        scoped.setattr(yfinance_connector, "verify_benchmark_stock_identity", verify_mock_instrument)
        _ENGINE_SERVICE_CLIENT.close()
        try:
            baseline = service.run_autorunner_config(str(python_path), lambda *_: None)
            assert baseline["status"] == "completed", baseline
        finally:
            _ENGINE_SERVICE_CLIENT.close()
    oracle_root = python_repo / "outputs/app"
    oracle = ResultPackageStore(oracle_root).load_committed(baseline["run_id"])
    assert ids == [row["candidate_id"] for row in oracle["candidates"]]
    api = AppAPIService(python_repo, product_root=REPO_ROOT)
    expected_overview = api.metrics_overview(baseline["run_id"])
    headline = ("backtest_id", "total_return", "cagr", "sharpe", "sortino", "max_drawdown", "calmar")
    assert [{key: row.get(key) for key in headline} for row in native_overview["rows"]] == [
        {key: row.get(key) for key in headline} for row in expected_overview["rows"]
    ]
    if scenario in {"coinbase", "qqq-matrix"}:
        expected_matrix = api.parameter_matrix(baseline["run_id"])
        fields = (*headline, "params", "rank", "result_materialization")
        assert [{key: row.get(key) for key in fields} for row in native_matrix["rows"]] == [
            {key: row.get(key) for key in fields} for row in expected_matrix["rows"]
        ]
    for candidate in ids:
        for kind in ("cash_financial_events.v1", "cash_fill_lineage.v1", "cash_valuation_series.v1",
                     "metricstracker_parquet"):
            def artifact(root, manifest):
                matching = [row for row in manifest["artifacts"] if row["artifact_type"] == kind]
                owned = [row for row in matching if row.get("candidate_id") == candidate]
                if kind == "metricstracker_parquet" and not owned:
                    name = f"{candidate.replace(':', '_')}_metrics.parquet"
                    owned = matching if len(ids) == 1 else [
                        row for row in matching if Path(row["relative_path"]).name == name
                    ]
                record, = owned
                return Path(io_path(root / record["relative_path"]))

            left, right = artifact(app, package), artifact(oracle_root, oracle)
            assert pq.ParquetFile(left).read().equals(pq.ParquetFile(right).read(), check_metadata=True), kind
            assert left.read_bytes() == right.read_bytes(), kind
        expected = api.cash_analysis(baseline["run_id"], candidate)
        for population in ("equity", "trade"):
            actual = cash_reports[candidate][population]
            assert {**actual, **({"run_id": baseline["run_id"]} if "run_id" in actual else {})} == expected[population]
        if candidate == ids[0]:
            assert price_charts[candidate] == api.cash_price_chart(baseline["run_id"], candidate)["price_chart"]
        expected_benchmark = api.perpetual_benchmark_report(baseline["run_id"], candidate)
        for field in ("available", "benchmark_metrics", "excess", "information_ratio", "valuation_count", "display_points"):
            assert benchmarks[candidate][field] == expected_benchmark[field], field
        if scenario == "cross-exchange":
            journal, = [row for row in package["artifacts"] if row.get("candidate_id") == candidate
                        and row["artifact_type"] == "cash_account_journal.v1"]
            canonical_path = oracle_root / "run_snapshots" / baseline["run_id"] / "canonical_result_bundle.json"
            canonical = json.loads(canonical_path.read_bytes())
            saved, = [row for row in canonical["candidates"] if row["strategy_id"] == candidate]
            actual = Path(io_path(app / journal["relative_path"]))
            expected_path = Path(saved["table_paths"]["equity_curve"]).with_name("cash_financial_events.in_progress.sqlite3")
            assert actual.read_bytes() == Path(io_path(expected_path)).read_bytes()


@contextmanager
def _mock_binance_perpetual() -> Iterator[str]:
    from datetime import date, timedelta
    from io import BytesIO
    from urllib.parse import parse_qs, urlsplit
    from zipfile import ZIP_DEFLATED, ZipFile

    start = 1_735_689_600_000
    day, hour, minute = 86_400_000, 3_600_000, 60_000
    archives: dict[str, bytes] = {}

    def kline(time_ms, step, close):
        return [time_ms, "50000", "52000", "48000", str(close), "10000", time_ms + step - 1, "0", 1, "0", "0", "0"]

    def archive(directory, name, rows):
        stream = BytesIO()
        with ZipFile(stream, "w", ZIP_DEFLATED) as output:
            output.writestr(f"{name}.csv", "".join(",".join(map(str, row)) + "\n" for row in rows))
        path = f"/data/futures/um/{directory}/{name}.zip"
        archives[path] = stream.getvalue()
        archives[path + ".CHECKSUM"] = f"{hashlib.sha256(archives[path]).hexdigest()}  {name}.zip\n".encode()

    spot = []
    for offset in range(-1, 8):
        label = date(2025, 1, 1) + timedelta(days=offset)
        base = start + offset * day
        archive("daily/markPriceKlines/BTCUSDT/1h", f"BTCUSDT-1h-{label}",
                [kline(base + i * hour, hour, 50_000 + 100 * (offset % 5)) for i in range(24)])
        if offset < 0:
            continue
        daily_close = (49_000, 49_400, 51_000, 50_800, 49_300, 49_200, 51_100, 50_600)[offset]
        archive("daily/klines/BTCUSDT/1d", f"BTCUSDT-1d-{label}", [kline(base, day, daily_close)])
        bars = [kline(base + i * minute, minute, 49_000 if i % 37 == 10 or i == 478 else 50_000 + offset * 50)
                for i in range(1440)]
        archive("daily/klines/BTCUSDT/1m", f"BTCUSDT-1m-{label}", bars)
        spot.extend(bars)
    archive("monthly/fundingRate/BTCUSDT", "BTCUSDT-fundingRate-2025-01",
            [(start + offset * day + 8 * hour, 8, "0.0001") for offset in range(8)])

    class Handler(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def do_GET(self):
            target = urlsplit(self.path)
            body = archives.get(target.path)
            if target.path == "/api/v3/klines":
                params = parse_qs(target.query)
                lower, upper, limit = (int(params[field][0]) for field in ("startTime", "endTime", "limit"))
                assert params["symbol"] == ["BTCUSDT"] and params["interval"] == ["1m"]
                body = json.dumps([row for row in spot if lower <= row[0] < upper][:limit]).encode()
            if body is None:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with http.server.ThreadingHTTPServer((HOST, 0), Handler) as mock:
        port = mock.server_address[1]
        assert port not in {2424, 2425}
        worker = Thread(target=mock.serve_forever, daemon=True)
        worker.start()
        try:
            yield f"http://{HOST}:{port}"
        finally:
            mock.shutdown()
            worker.join()


@pytest.mark.parametrize("materialization", ["full", "summary_only"])
def test_cold_native_binance_perpetual_matches_python_autorunner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, materialization: str,
) -> None:
    from contextlib import closing
    import sqlite3

    import pyarrow.parquet as pq
    from websockets.sync.client import connect

    from app.api.service import AppAPIService
    from app.runtime.result_package import ResultPackageStore
    from app.runtime.runtime import AppRuntimeService
    from app.runtime.runtime_support import _autorunner_data_loader_cls
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from dataloader.market_data_bundle import MarketDataBundleV3
    from runtime_contracts.windows_path_io import io_path
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT

    repo = tmp_path / "native"
    folder = repo / "workspace/runs"
    folder.mkdir(parents=True)
    marker = repo / "python-started"
    (repo / "main.py").write_text(f"from pathlib import Path\nPath({str(marker)!r}).touch()\n", encoding="utf-8")
    if materialization == "full":
        name = "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json"
        config = json.loads((REPO_ROOT / "backtester/contracts/strategy/examples" / name).read_bytes())
        config["data"].update(start_date="2025-01-01T00:00:00Z", end_date="2025-01-03T00:00:00Z")
    else:
        config = json.loads((REPO_ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json").read_bytes())
        config["platform"]["workflow_id"] = "parameter_matrix"
        config["data"].update(end_date="2025-01-09")
        config["data"]["evaluation_window"]["score_end"] = "2025-01-08"
        config["parameter_domains"] = {"period": {"type": "set", "values": [2, 3]}}
        next(field for field in config["computed_fields"] if field["op"] == "indicator.sma")["period"] = {"param_ref": "period"}
    path = folder / "binance.json"
    raw = json.dumps(config).encode()
    path.write_bytes(raw)
    app_root = repo / "outputs/app"
    core_target = REPO_ROOT.parent / ".cache/rust-target"
    monkeypatch.setenv("CARGO_TARGET_DIR", str(core_target))
    monkeypatch.setenv("CARGO_NET_OFFLINE", "true")
    ports = _ephemeral_ports()
    runner = UnifiedBacktestRunnerBacktester()
    request = build_engine_request(config)
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=runner._portfolio_config_from_normalized(config), raw_config=config,
    )
    candidates = [item["strategy"]["strategy_id"] for item in runner._resolved_engine_requests_for_variants(
        engine_request=request, variants=variants,
    )]
    assert len(candidates) == 2

    def finish(gateway, batch_id):
        stream_url = f"ws://{HOST}:{gateway.port}/api/app/batches/{batch_id}/stream"
        with connect(stream_url, origin=f"http://{HOST}:{gateway.port}") as stream:
            deadline = time.monotonic() + 90
            while time.monotonic() < deadline:
                event = json.loads(stream.recv(timeout=30))
                if event["type"] in {"job_finished", "job_failed", "job_canceled"}:
                    assert event["type"] == "job_finished", event
                    return event["run_id"]
        raise AssertionError("Native batch did not finish")

    def get(gateway, endpoint):
        headers: dict[str, str] = {}
        status, _, response = _request(gateway.port, endpoint, response_headers=headers)
        assert status == 200 and headers.get(READ_SIDE_HEADER) == "native", (endpoint, headers, response)
        return json.loads(response)

    def artifact(app, package, kind, candidate=None):
        row, = [row for row in package["artifacts"] if row["artifact_type"] == kind and row.get("candidate_id") == candidate]
        return app / row["relative_path"]

    with _mock_binance_perpetual() as url, monkeypatch.context() as provider_env:
        provider_env.setenv("LO2CIN4BT_BINANCE_BASE_URL", url)
        with socket.socket() as blocked:
            blocked.bind((HOST, ports[1]))
            blocked.listen()
            with _start_gateway(ports, tmp_path / "cold", worker_blocked=True, repo_root=repo, no_script_runtimes=True) as gateway:
                assert not (repo / ".venv").exists()
                assert json.loads(gateway.health_body)["python_worker_ready"] is False
                status, _, body = _request(gateway.port, "/api/app/batches", method="POST",
                                           payload={"module": "autorunner", "config_paths": [str(path)]})
                assert status == 200, body
                run = finish(gateway, json.loads(body)["batch_id"])
                assert run in {row["run_id"] for row in get(gateway, "/api/app/command-center")["successful_runs"]}
                assert next(row for row in get(gateway, "/api/app/metrics/runs") if row["run_id"] == run)["candidate_count"] == len(candidates)
                overview = get(gateway, f"/api/app/metrics/{run}/overview")
                assert overview["result_type"] == "usdt_perpetual"
                assert {row["backtest_id"] for row in overview["rows"]} == set(candidates)
                series = get(gateway, f"/api/app/metrics/{run}/series?{urlencode({'candidate_ids': ','.join(candidates)})}")
                assert {row["backtest_id"] for row in series["series"]} == set(candidates)
                matrix = get(gateway, f"/api/app/metrics/{run}/parameter-matrix")
                assert get(gateway, f"/api/app/ai-readable/{run}")["run_id"] == run
                package = ResultPackageStore(app_root).load_committed(run)
                assert [row["candidate_id"] for row in package["candidates"]] == candidates
                registry = json.loads((app_root / "run_registry" / f"{run}.json").read_bytes())
                sealed = Path(registry["market_data_bundle_manifest"])
                sealed_manifest = json.loads(Path(io_path(sealed)).read_bytes())
                assert sealed_manifest["execution_stream"]["account_inputs"]["event_count"] > 0
                reports = {}
                for candidate in candidates:
                    prefix = f"/api/app/backtests/{run}/{quote(candidate, safe='')}"
                    assert get(gateway, prefix)["backtest_id"] == candidate
                    for name in ("trade", "equity", "benchmark"):
                        reports[candidate, name] = get(gateway, f"{prefix}/perpetual-{name}-report")
                if sys.platform == "win32":
                    shutil.copytree(REPO_ROOT / "plotter/web/dist", repo / "plotter/web/dist")
                    screenshot = _capture_native_screenshot(gateway, repo, run, candidates[0])
                    expected_file = "perpetual_summary_replay.png" if materialization == "summary_only" else "perpetual_summary.png"
                    assert expected_file in screenshot["files"]
                    if materialization == "full":
                        assert "perpetual_equity_curve.png" in screenshot["files"]
                if materialization == "summary_only":
                    status, _, response = _request(gateway.port, f"/api/app/runs/{run}/candidates/{quote(candidates[0], safe='')}/selected-replay", method="POST")
                    assert status == 200, response
                    finish(gateway, json.loads(response)["batch_id"])
                    assert get(gateway, f"/api/app/backtests/{run}/{quote(candidates[0], safe='')}/perpetual-equity-report")["available"]
                status, _, health = _request(gateway.port, HEALTH)
                assert status == 200 and json.loads(health)["python_worker_ready"] is False
                assert not _python_children(gateway.pid) and not marker.exists()

        _ENGINE_SERVICE_CLIENT.close()
        try:
            independent = _autorunner_data_loader_cls()().load_market_data_bundle(
                request, output_root=tmp_path / "python-ingress", config_file_path=str(path),
            )
        finally:
            _ENGINE_SERVICE_CLIENT.close()
        independent_manifest = independent.read_manifest()
        assert independent_manifest["tables"] == sealed_manifest["tables"]

        def account_inputs(manifest, bundle_root):
            descriptor = manifest["execution_stream"]["account_inputs"]
            data = json.loads(Path(io_path(bundle_root / descriptor["path"])).read_bytes())
            data.pop("retrieved_at_ms")
            return data

        assert account_inputs(independent_manifest, independent.manifest_path.parent) == account_inputs(sealed_manifest, sealed.parent)
        python_repo = tmp_path / "python"
        service = AppRuntimeService(python_repo, product_root=REPO_ROOT)
        python_path = service.workspace["runs"] / path.name
        python_path.write_bytes(raw)

        def replay_mock_bundle(_loader, request, *, output_root, **_options):
            # Reuse the exact mock response capture, including its retrieval
            # timestamp. That provenance participates in fill and journal IDs.
            destination = output_root / sealed_manifest["bundle_id"]
            shutil.copytree(io_path(sealed.parent), io_path(destination))
            bundle = MarketDataBundleV3.open(io_path(destination / "manifest.json"))
            bundle.validate_against_engine_request(request)
            return bundle

        with monkeypatch.context() as scoped:
            scoped.setattr(_autorunner_data_loader_cls(), "load_market_data_bundle", replay_mock_bundle)
            try:
                baseline = service.run_autorunner_config(str(python_path), lambda *_: None)
                assert baseline["status"] == "completed", baseline
            finally:
                _ENGINE_SERVICE_CLIENT.close()
    baseline_run = baseline["run_id"]
    python_app = python_repo / "outputs/app"
    python_package = ResultPackageStore(python_app).load_committed(baseline_run)
    assert [row["candidate_id"] for row in python_package["candidates"]] == candidates
    api = AppAPIService(python_repo, product_root=REPO_ROOT)
    native_api = AppAPIService(repo, product_root=REPO_ROOT)
    expected_matrix = api.parameter_matrix(baseline_run)
    fields = ("backtest_id", "params", "rank", "total_return", "cagr", "sharpe", "sortino", "calmar", "max_drawdown", "result_materialization")
    assert [{field: row.get(field) for field in fields} for row in matrix["rows"]] == [
        {field: row.get(field) for field in fields} for row in expected_matrix["rows"]
    ]
    if materialization == "full":
        kind = "metricstracker_parquet"
        left = pq.ParquetFile(io_path(artifact(app_root, package, kind))).read()
        right = pq.ParquetFile(io_path(artifact(python_app, python_package, kind))).read()
        assert left.equals(right, check_metadata=True)
    for candidate in candidates:
        kind = "perpetual_backtest_result.v1"
        left = json.loads(Path(io_path(artifact(app_root, package, kind, candidate))).read_bytes())
        right = json.loads(Path(io_path(artifact(python_app, python_package, kind, candidate))).read_bytes())
        assert left["summary"] == right["summary"]
        assert left["request_hash"] == right["request_hash"]
        assert left["source_content_hash"] == right["source_content_hash"]
        assert set(left["artifacts"]) == set(right["artifacts"])
        for role in left["artifacts"]:
            paths = [Path(result["artifacts"][role]["path"]) for result in (left, right)]
            native_table, python_table = (pq.ParquetFile(io_path(path)).read() for path in paths)
            assert native_table.equals(python_table, check_metadata=True), role
            assert Path(io_path(paths[0])).read_bytes() == Path(io_path(paths[1])).read_bytes(), role
        if materialization == "full":
            assert int(left["summary"]["terminal"]["funding_net"]) != 0
            kind = "perpetual_account_journal.v1"
            journal_paths = [Path(io_path(artifact(root, manifest, kind, candidate)))
                             for root, manifest in ((app_root, package), (python_app, python_package))]
            assert journal_paths[0].read_bytes() == journal_paths[1].read_bytes()
            with closing(sqlite3.connect(journal_paths[0])) as native_db, closing(
                sqlite3.connect(journal_paths[1])
            ) as python_db:
                query = "SELECT cursor, record FROM execution_journal_rows ORDER BY cursor"
                assert native_db.execute(query).fetchall() == python_db.execute(query).fetchall()
        for name in ("trade", "equity", "benchmark"):
            actual = reports[candidate, name]
            expected = getattr(api, f"perpetual_{name}_report")(baseline_run, candidate)
            if name == "benchmark" and materialization == "full":
                assert actual["available"] and expected["available"]
                relation = artifact(app_root, package, "tradable_benchmark_account_file.v1", candidate)
                assert actual["relation_hash"] == f"sha256:{hashlib.sha256(Path(io_path(relation)).read_bytes()).hexdigest()}"
                assert actual == native_api.perpetual_benchmark_report(run, candidate)
                binding = json.loads(Path(io_path(relation)).read_bytes())
                assert actual["primary_result_hash"] == binding["primary"]["result_hash"]
                assert actual["benchmark_result_hash"] == binding["benchmark"]["result_hash"]
                hold = json.loads(Path(io_path(binding["benchmark"]["native_result_path"])).read_bytes())
                bench_run = f"benchmark_{binding['signature']}"
                bench_package = ResultPackageStore(python_app).load_committed(bench_run)
                oracle_path = artifact(python_app, bench_package, "perpetual_backtest_result.v1", hold["candidate_id"])
                oracle_hold = json.loads(Path(io_path(oracle_path)).read_bytes())
                assert hold["summary"] == oracle_hold["summary"]
                assert hold["artifacts"].keys() == oracle_hold["artifacts"].keys()
                for role in hold["artifacts"]:
                    assert Path(io_path(hold["artifacts"][role]["path"])).read_bytes() == Path(
                        io_path(oracle_hold["artifacts"][role]["path"])
                    ).read_bytes()
                assert Path(io_path(hold["journal_path"])).read_bytes() == Path(io_path(oracle_hold["journal_path"])).read_bytes()
                # These signed identities cover absolute storage paths inside each App.
                actual = {**actual, **{key: expected[key] for key in ("relation_hash", "primary_result_hash", "benchmark_result_hash")}}
            assert {**actual, "run_id": baseline_run} == expected


@pytest.mark.parametrize(
    ("workflow", "explicit_selection"),
    [("single_backtest", False), ("parameter_matrix", False), ("parameter_matrix", True)],
    ids=["single", "single-axis", "explicit-grid"],
)
def test_cold_native_csv_matches_python_autorunner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, workflow: str, explicit_selection: bool,
) -> None:
    import pyarrow.parquet as pq
    from jsonschema import Draft202012Validator
    from websockets.sync.client import connect

    from app.api.service import AppAPIService
    from app.runtime.result_package import ResultPackageStore
    from app.runtime.runtime import AppRuntimeService
    from runtime_contracts.windows_path_io import io_path
    from tests.support.bounded_historical_candidate_fixture import _fixture_config, _write_csv_inputs

    root = tmp_path / "native"
    config_dir = root / "workspace/runs"
    config_dir.mkdir(parents=True)
    # The gateway recognizes a repository by main.py. Omit the configured
    # interpreter and leave a marker if any launcher reaches this script.
    marker = root / "python-started"
    (root / "main.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).touch()\n",
        encoding="utf-8",
    )
    fields, dates = _write_csv_inputs(config_dir, periods=85)
    config, path = _fixture_config(config_dir, fields, dates, filename="single.json")
    config["platform"].update(workflow_id=workflow, run_type="test")
    config.update(parameter_domains={}, combo_limits={})
    for field, period in zip(config["computed_fields"], (2, 9), strict=True):
        field["period"] = period
    suffixes = ["fixed"]
    if workflow == "parameter_matrix":
        config["parameter_domains"] = {"short_ma": {"type": "set", "values": [2, 5]}}
        config["computed_fields"][0]["period"] = {"param_ref": "short_ma"}
        suffixes = ["short_ma_2", "short_ma_5"]
    if explicit_selection:
        config["parameter_domains"]["long_ma"] = {"type": "set", "values": [8, 9]}
        config["computed_fields"][1]["period"] = {"param_ref": "long_ma"}
        config["combo_limits"]["execution_selection"] = [
            {"short_ma": 2, "long_ma": 8}, {"short_ma": 5, "long_ma": 9},
        ]
        suffixes = ["long_ma_8_short_ma_2", "long_ma_9_short_ma_5"]
    candidates = [f"{config['metadata']['strategy_id']}:{workflow}:{suffix}" for suffix in suffixes]
    raw = json.dumps(config).encode()
    path.write_bytes(raw)

    core_target = REPO_ROOT.parent / ".cache/rust-target"
    monkeypatch.setenv("CARGO_TARGET_DIR", str(core_target))
    monkeypatch.setenv("CARGO_NET_OFFLINE", "true")
    assert (core_target / "release/engine_service_cli.exe").is_file()
    assert not (root / ".venv").exists()
    ports = _ephemeral_ports()
    headers: dict[str, str] = {}
    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path / "cold", worker_blocked=True, repo_root=root) as gateway:
            assert json.loads(gateway.health_body)["python_worker_ready"] is False
            started = time.perf_counter()
            status, _, body = _request(
                gateway.port, "/api/app/batches", method="POST",
                payload={"module": "autorunner", "config_paths": [str(path)]},
                response_headers=headers,
            )
            assert status == 200 and headers[READ_SIDE_HEADER] == "native", body
            batch = json.loads(body)
            origin = f"http://{HOST}:{gateway.port}"
            stream_url = f"ws://{HOST}:{gateway.port}/api/app/batches/{batch['batch_id']}/stream"
            events = []
            deadline = time.monotonic() + 30
            with connect(stream_url, origin=origin) as stream:
                while time.monotonic() < deadline:
                    event = json.loads(stream.recv(timeout=10))
                    events.append(event)
                    if event["type"] in {"job_finished", "job_failed", "job_canceled"}:
                        break
            native_seconds = time.perf_counter() - started
            assert events[-1]["type"] == "job_finished", events
            assert events[-1]["status"] == "completed", events
            assert any(event.get("stage") == "backtester" for event in events), events
            if workflow == "parameter_matrix":
                progress = [event.get("progress") or {} for event in events]
                assert {1, 2} <= {event.get("candidate_completed") for event in progress}
                assert sum(event.get("step") == "market_data_ingress" for event in progress) == 1
            run = events[-1]["run_id"]
            status, _, body = _request(gateway.port, f"/api/app/batches/{batch['batch_id']}")
            assert status == 200, body
            completed = json.loads(body)
            assert completed["status"] == "completed" and completed["jobs"][0]["run_id"] == run
            app_root = root / "outputs/app"
            outs = {}
            endpoints = {
                "command": "/api/app/command-center",
                "selector": "/api/app/metrics/runs",
                "overview": f"/api/app/metrics/{run}/overview",
                "series": f"/api/app/metrics/{run}/series?{urlencode({'candidate_ids': ','.join(candidates)})}",
                **{f"detail_{i}": f"/api/app/backtests/{run}/{quote(candidate, safe='')}"
                   for i, candidate in enumerate(candidates)},
                "ai": f"/api/app/ai-readable/{run}",
            }
            if workflow == "parameter_matrix":
                endpoints["matrix"] = f"/api/app/metrics/{run}/parameter-matrix"
            for key, endpoint in endpoints.items():
                headers.clear()
                status, _, body = _request(gateway.port, endpoint, response_headers=headers)
                assert status == 200 and headers.get(READ_SIDE_HEADER) == "native", (endpoint, headers, body)
                outs[key] = json.loads(body)
            assert run in {row["run_id"] for row in outs["command"]["successful_runs"]}
            assert next(row for row in outs["selector"] if row["run_id"] == run)["candidate_count"] == len(candidates)
            assert {item["backtest_id"] for item in outs["series"]["series"]} == set(candidates)
            for i, candidate in enumerate(candidates):
                assert outs[f"detail_{i}"]["backtest_id"] == candidate
            assert outs["ai"]["run_id"] == run
            assert json.loads(_request(gateway.port, HEALTH)[2])["python_worker_ready"] is False
            assert not marker.exists()

    package = ResultPackageStore(app_root).load_committed(run)
    assert [row["candidate_id"] for row in package["candidates"]] == candidates
    canonical = json.loads(
        (app_root / "run_snapshots" / run / "canonical_result_bundle.json").read_bytes(),
    )
    schema = REPO_ROOT / "backtester/contracts/runtime/canonical-result-bundle-v1.schema.json"
    Draft202012Validator(json.loads(schema.read_bytes())).validate(canonical)

    python_root = tmp_path / "python"
    service = AppRuntimeService(python_root, product_root=REPO_ROOT)
    python_path = service.workspace["runs"] / path.name
    python_path.write_bytes(raw)
    started = time.perf_counter()
    baseline = service.run_autorunner_config(str(python_path), lambda *_: None)
    python_seconds = time.perf_counter() - started
    assert baseline["status"] == "completed", baseline
    python_app = python_root / "outputs/app"
    python_package = ResultPackageStore(python_app).load_committed(baseline["run_id"])

    def artifact_path(app: Path, package: dict, kind: str) -> Path:
        record, = [row for row in package["artifacts"] if row["artifact_type"] == kind]
        return app / record["relative_path"]

    key = "portfolio_matrix_summary_json"
    keys = ("total_return", "cagr", "max_drawdown", "sharpe", "trade_count", "final_equity")

    def stats(app, result_package):
        return {row["backtest_id"]: {name: row[name] for name in keys}
                for row in json.loads(artifact_path(app, result_package, key).read_bytes())["rows"]}

    native_stats = stats(app_root, package)
    assert native_stats == stats(python_app, python_package)
    if workflow == "parameter_matrix":
        expected = AppAPIService(python_root, product_root=REPO_ROOT).parameter_matrix(baseline["run_id"])
        matrix = outs["matrix"]
        for field in ("schema_version", "contract_id", "execution_counts", "ranking_config", "axis_values"):
            assert matrix[field] == expected[field], field
        matrix_fields = (
            *keys, "backtest_id", "params", "rank", "trade_outcome_basis", "result_materialization",
            "rebalance_count", "win_rate", "profit_factor", "local_plateau_score", "robust_score", "stability_score",
        )
        assert [{field: row[field] for field in matrix_fields} for row in matrix["rows"]] == [
            {field: row[field] for field in matrix_fields} for row in expected["rows"]
        ]
        native_index = Path(matrix["shared_artifact_metadata"]["index_path"])
        baseline_index = Path(expected["shared_artifact_metadata"]["index_path"])

        native_rows = pq.ParquetFile(io_path(native_index)).read().to_pylist()
        python_rows = pq.ParquetFile(io_path(baseline_index)).read().to_pylist()

        def index_facts(rows):
            return sorted((row["candidate_id"], row["table_name"], row["row_count"]) for row in rows)

        assert index_facts(native_rows) == index_facts(python_rows)
        for role in canonical["bundle_paths"]:
            native_path, = {row["path"] for row in native_rows if row["table_name"] == role}
            python_path, = {row["path"] for row in python_rows if row["table_name"] == role}
            native_result_table = pq.ParquetFile(io_path(Path(native_path))).read()
            python_result_table = pq.ParquetFile(io_path(Path(python_path))).read()
            assert native_result_table.equals(python_result_table, check_metadata=True), role
        python_canonical = json.loads(
            artifact_path(python_app, python_package, "canonical_result_bundle_json").read_bytes(),
        )
        assert canonical["result_hashes"] == python_canonical["result_hashes"]
        print(f"Exact result hashes and {len(canonical['bundle_paths'])} shared result Parquet tables")
    kind = "metricstracker_parquet"
    native_table = pq.ParquetFile(io_path(artifact_path(app_root, package, kind))).read()
    python_table = pq.ParquetFile(io_path(artifact_path(python_app, python_package, kind))).read()
    assert native_table.equals(python_table, check_metadata=True)
    print(f"{workflow} CSV: native={native_seconds:.6f}s python={python_seconds:.6f}s "
          f"ws_events={len(events)} native_reads={len(outs)} metrics_rows={native_table.num_rows} {native_stats}")


def _committed_composition_source(root: Path, run: str, candidate: str, registry: dict) -> dict:
    snapshot = root / "outputs/app/run_snapshots" / run
    bundle = json.loads((snapshot / "canonical_result_bundle.json").read_bytes())
    result, = [row for row in bundle["candidates"] if row["strategy_id"] == candidate]
    config_bytes = json.dumps(
        result["config"], sort_keys=True, ensure_ascii=False, separators=(",", ":"),
    ).encode()
    return {"identity": {
        "run_id": run,
        "candidate_id": candidate,
        "parameter_hash": hashlib.sha256(config_bytes).hexdigest(),
        "data_version": registry["market_data_bundle_id"],
        "result_hash": result["run_validation"]["result_validation"]["result_hash"].removeprefix("sha256:"),
    }, "weight_bps": 5000}


def test_cold_native_csv_backtests_compose_without_python(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from uuid import uuid4

    from websockets.sync.client import connect

    from tests.support.bounded_historical_candidate_fixture import _fixture_config, _write_csv_inputs

    root = tmp_path / "native"
    configs = root / "workspace/runs"
    configs.mkdir(parents=True)
    marker = root / "python-started"
    (root / "main.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).touch()\n", encoding="utf-8",
    )
    fields, dates = _write_csv_inputs(configs, periods=85)
    paths = []
    for short in (2, 5):
        config, path = _fixture_config(configs, fields, dates, filename=f"sma-{short}.json")
        config["metadata"]["strategy_id"] = f"chain_sma_{short}"
        config["platform"].update(workflow_id="single_backtest", run_type="test")
        config.update(parameter_domains={}, combo_limits={})
        for field, period in zip(config["computed_fields"], (short, 9), strict=True):
            field["period"] = period
        path.write_text(json.dumps(config), encoding="utf-8")
        paths.append(path)

    monkeypatch.setenv("CARGO_TARGET_DIR", str(REPO_ROOT.parent / ".cache/rust-target"))
    assert not (root / ".venv").exists()
    ports = _ephemeral_ports()

    def native(path, payload=None, headers=None):
        response_headers = {}
        status, content_type, body = _request(
            ports[0], path, method="GET" if payload is None else "POST", payload=payload,
            headers=headers, response_headers=response_headers,
        )
        assert (status, response_headers.get(READ_SIDE_HEADER)) == (200, "native"), (path, body)
        return json.loads(body) if "json" in content_type else body

    def complete(batch):
        url = f"{HOST}:{ports[0]}"
        with connect(f"ws://{url}/api/app/batches/{batch['batch_id']}/stream", origin=f"http://{url}") as stream:
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                event = json.loads(stream.recv(timeout=10))
                if event["type"] in {"job_finished", "job_failed", "job_canceled"}:
                    assert event["status"] == "completed", event
                    return event["run_id"]
        pytest.fail("Native workflow did not complete")

    with socket.socket() as blocked_worker:
        blocked_worker.bind((HOST, ports[1]))
        blocked_worker.listen()
        with _start_gateway(ports, tmp_path / "cold", worker_blocked=True, repo_root=root) as gateway:
            assert not json.loads(gateway.health_body)["python_worker_ready"]
            sources = []
            base = "/api/app/compositions"
            for path in paths:
                run = complete(native("/api/app/batches", {"module": "autorunner", "config_paths": [str(path)]}))
                candidates = native(f"{base}/sources/{run}/candidates")["rows"]
                candidate, = candidates
                registry = native(f"/api/app/ai-readable/{run}")["run_registry"]
                sources.append(_committed_composition_source(root, run, candidate["candidate_id"], registry))
            composition = complete(native(base, {
                "schema_version": "strategy_composition_job.v1",
                "name": "Native CSV equal weight SMA",
                "sources": sources,
                "config": {
                    "schema_version": "strategy_composition.v1",
                    "mode": "initial_only",
                    "rebalance_schedule": None,
                    "rebalance_fee_bps": 0,
                    "risk_free_rate_annual": 0.04,
                    "rolling_window": 5,
                    "rolling_pairs": [[0, 1]],
                    "valuation_mode": "unconverted_return_index",
                },
            }, headers={"Idempotency-Key": uuid4().hex}))
            result = f"{base}/{composition}"
            assert native(result)["weights_bps"] == [5000, 5000]
            assert native(result + "/charts")
            assert native(result + "/tables/composition_equity")["rows"][0]["equity"] == 100
            assert native(result + "/export")
            assert not json.loads(_request(ports[0], HEALTH)[2])["python_worker_ready"]
            assert not marker.exists()
            print(f"Chained composition {composition} completed with two committed CSV sources at 5000/5000 bps")


def test_selected_replay_native_admission_and_execution(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fastapi.testclient import TestClient
    from websockets.sync.client import connect

    from app.api.app import create_app
    from app.runtime.runtime import AppRuntimeService
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from tests.support.public_example_fixtures import seal_v3_bundle_for_request

    root = tmp_path / "repo"
    monkeypatch.setenv("CARGO_TARGET_DIR", str(REPO_ROOT.parent / ".cache/rust-target"))
    runtime = AppRuntimeService(root)
    run = "mission22-summary"
    managed = runtime.registry.build_run_paths(run)["snapshot_dir"] / "managed_artifacts"
    config = json.loads((REPO_ROOT / "tests/fixtures/perpetual/strategy-run-config-binding.json").read_bytes())
    config["data"]["end_date"] = "2025-04-01"
    config["data"]["evaluation_window"]["score_end"] = "2025-03-31"
    config["platform"]["workflow_id"] = "parameter_matrix"
    config["parameter_domains"] = {"period": {"type": "range", "start": 20, "end": 50, "step": 30}}
    next(field for field in config["computed_fields"] if field["op"] == "indicator.sma")["period"] = {"param_ref": "period"}
    request = build_engine_request(config)
    bundle = seal_v3_bundle_for_request(request, None, managed.parent / "synthetic-sealed")
    payload = UnifiedBacktestRunnerBacktester()._run_perpetual_v3(
        market_data_bundle=bundle, engine_request=request, strategy_config=config,
        export_config={"output_dir": str(managed), "rust_direct_artifacts": True},
    )
    results = payload["perpetual_backtest_results"]
    assert len(results) == 2
    assert all(result["result_materialization"] == "summary_only" for result in results)
    summary = runtime._write_portfolio_matrix_summary(run, payload)
    runtime._publish_result_package(run_id=run, workflow="backtest", artifacts=[summary],
                                    backtest_results=payload, artifact_manifest={"artifacts": []})
    runtime.registry.write_registry_entry({"run_id": run, "status": "completed",
                                          **runtime._replay_registry_metadata(payload["replay_inputs"])})

    def endpoint(run_id: str, candidate: str) -> str:
        return f"/api/app/runs/{quote(run_id, safe='')}/candidates/{quote(candidate, safe='')}/selected-replay"

    invalid = [endpoint(run, "../outside"), endpoint("missing-run", "missing"), endpoint(run, "missing"),
               endpoint("NUL", "missing"), endpoint(run, "x" * 257), endpoint("../outside", "missing")]
    candidate = results[0]["candidate_id"]
    replay_path = endpoint(run, candidate)
    app_root = runtime.registry.app_paths["root"]
    package_path = runtime.registry.result_packages.commit_path(run)
    original_package = package_path.read_bytes()

    def published_detail() -> tuple[dict, dict, list[dict], dict]:
        import pandas as pd

        from runtime_contracts.windows_path_io import io_path, read_bytes

        package = runtime.registry.result_packages.load_committed(run)
        records = {
            row["artifact_type"]: row for row in package["artifacts"]
            if row.get("candidate_id") == candidate
        }
        full_path = app_root / records["perpetual_backtest_result.v1"]["relative_path"]
        result = json.loads(read_bytes(full_path))
        assert result.get("result_materialization", "full") == "full"
        payloads = {}
        for kind, record in records.items():
            artifact = app_root / record["relative_path"]
            runtime.registry.result_packages.verify_artifact_path(run, artifact)
            if artifact.suffix in {".parquet", ".sqlite"}:
                payloads[kind] = (read_bytes(artifact), record["content_hash"], record["row_count"])
        result.pop("journal_path")
        result.pop("locator_path")
        for ref in result["artifacts"].values():
            ref.pop("path")

        active = next(row for row in package["artifacts"] if row["artifact_type"] == "portfolio_matrix_summary_json")
        metadata = json.loads(read_bytes(app_root / active["relative_path"]))
        index = metadata["shared_artifact_metadata"]
        index_path = Path(index.pop("index_path"))
        assert index.pop("index_content_hash") == "sha256:" + hashlib.sha256(read_bytes(index_path)).hexdigest()
        runtime.registry.result_packages.verify_artifact_path(run, index_path)
        index_frame = pd.read_parquet(io_path(index_path))
        index_frame["path"] = index_frame["path"].map(lambda path: Path(path).name)
        index_frame = index_frame.astype(object).where(index_frame.notna(), None)
        return result, payloads, index_frame.to_dict("records"), metadata

    _write_isolated_worker(root)
    with TestClient(create_app(root), base_url=f"http://{HOST}", client=(HOST, 50000)) as client:
        reference = [client.post(path) for path in invalid]
        started = time.perf_counter()
        response = client.post(replay_path)
        assert response.status_code == 200, response.text
        python_batch_path = f"/api/app/batches/{response.json()['batch_id']}"
        with client.websocket_connect(f"ws://{HOST}{python_batch_path}/stream", headers={"Origin": f"http://{HOST}"}) as stream:
            first = stream.receive_json()
            assert first["type"] == "batch_snapshot"
            terminal = first["batch"]["status"]
            while terminal in {"queued", "running"}:
                event = stream.receive_json()
                if event["type"] == "job_finished":
                    terminal = event["status"]
                elif event["type"] in {"job_failed", "job_canceled"}:
                    pytest.fail(str(event))
        assert terminal == "completed"
        python_ms = (time.perf_counter() - started) * 1000
        assert client.get(python_batch_path).json()["status"] == "completed"
        expected_detail = published_detail()
        expected_full = client.post(replay_path)
        assert expected_full.status_code == 409

    # Replay the same candidate and sealed bytes against the original commit.
    package_path.write_bytes(original_package)
    entry = runtime.registry.load_registry_entry(run)
    manifest_path = next(
        app_root / item["relative_path"] for item in entry["immutable_inputs"]
        if Path(item["relative_path"]).name == "manifest.json"
    )
    from runtime_contracts.windows_path_io import io_path, read_bytes

    original_manifest = read_bytes(manifest_path)
    ports = _ephemeral_ports()
    with socket.socket() as blocked:
        blocked.bind((HOST, ports[1]))
        blocked.listen()
        with _start_gateway(ports, tmp_path / "cold", worker_blocked=True, repo_root=root) as cold:
            assert not json.loads(cold.health_body)["python_worker_ready"]
            for path, expected in zip(invalid, reference, strict=True):
                headers: dict[str, str] = {}
                status, _, body = _request(cold.port, path, method="POST", response_headers=headers)
                assert (status, json.loads(body)) == (expected.status_code, expected.json())
                if status == 409:
                    assert headers[READ_SIDE_HEADER] == "native"
                else:
                    assert status == 405 and headers["allow"] == expected.headers["allow"]

            try:
                Path(io_path(manifest_path)).write_bytes(original_manifest + b" ")
                for code in ("immutable_input_mismatch", "immutable_input_unavailable"):
                    status, _, body = _request(cold.port, replay_path, method="POST")
                    assert status == 409 and json.loads(body)["error"]["code"] == code
                    assert package_path.read_bytes() == original_package
                    Path(io_path(manifest_path)).unlink(missing_ok=True)
            finally:
                Path(io_path(manifest_path)).write_bytes(original_manifest)

            canceled_path = endpoint(run, results[1]["candidate_id"])
            status, _, body = _request(cold.port, canceled_path, method="POST")
            assert status == 200, body
            cancel_batch_path = f"/api/app/batches/{json.loads(body)['batch_id']}"
            origin = f"http://{HOST}:{cold.port}"
            with connect(f"ws://{HOST}:{cold.port}{cancel_batch_path}/stream", origin=origin) as stream:
                first = json.loads(stream.recv(timeout=10))
                job = first["batch"]["jobs"][0]
                assert job["status"] in {"queued", "running"}
                if job["stage"] != "replay_engine":
                    for _ in range(250):
                        event = json.loads(stream.recv(timeout=90))
                        assert event["type"] != "batch_status", event
                        if event.get("stage") == "replay_engine":
                            break
                    else:
                        pytest.fail("Replay never reached native execution")
                status, _, body = _request(cold.port, cancel_batch_path + "/cancel", method="POST")
                assert status == 200 and json.loads(body)["jobs"][0]["cancel_requested"] is True
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                _, _, body = _request(cold.port, cancel_batch_path)
                canceled = json.loads(body)
                if canceled["status"] != "running":
                    break
                time.sleep(0.05)
            assert canceled["status"] == "canceled", canceled
            assert package_path.read_bytes() == original_package
            assert json.loads(_request(cold.port, canceled_path)[2])["status"] == "cancelled"

            started = time.perf_counter()
            headers = {}
            status, _, body = _request(cold.port, replay_path, method="POST", response_headers=headers)
            assert status == 200 and headers[READ_SIDE_HEADER] == "native", body
            batch = json.loads(body)
            assert batch["status"] == "queued"
            batch_path = f"/api/app/batches/{batch['batch_id']}"
            with connect(f"ws://{HOST}:{cold.port}{batch_path}/stream", origin=f"http://{HOST}:{cold.port}") as stream:
                first = json.loads(stream.recv(timeout=10))
                assert first["type"] == "batch_snapshot"
                assert first["batch"]["batch_id"] == batch["batch_id"]
                events = []
                while first["batch"]["status"] in {"queued", "running"}:
                    event = json.loads(stream.recv(timeout=90))
                    events.append(event)
                    if event["type"] == "batch_status":
                        assert event["status"] == "completed", _request(cold.port, batch_path)[2]
                        break
                assert any(event["type"] == "job_log" and event["stage"] == "replay_engine" for event in events)
                assert any(event["type"] == "job_finished" and event["status"] == "completed" for event in events)
            rust_ms = (time.perf_counter() - started) * 1000
            headers = {}
            status, _, body = _request(cold.port, replay_path, response_headers=headers)
            assert status == 200 and headers[READ_SIDE_HEADER] == "native"
            replay = json.loads(body)
            assert replay == {"status": "completed", "attempt_id": replay["attempt_id"], "batch_id": batch["batch_id"]}
            assert published_detail() == expected_detail
            status, _, body = _request(cold.port, replay_path, method="POST")
            assert (status, json.loads(body)) == (409, expected_full.json())
            assert json.loads(_request(cold.port, HEALTH)[2])["python_worker_ready"] is False
            print(f"Mission 24 selected replay POST to WebSocket completion | FastAPI {python_ms:.3f} ms | Rust {rust_ms:.3f} ms")


def test_native_composition_submissions_without_python(tmp_path: Path) -> None:
    import sqlite3
    from uuid import uuid4

    from websockets.sync.client import connect

    from app.runtime.composition_saved_results import SavedCompositionResults
    from app.runtime.registry import AppRegistry
    from tests.test_composition_saved_pipeline import job_for, save_source

    root = tmp_path / "repo"
    registry = AppRegistry(root)
    _write_isolated_worker(root)
    save_source(registry, "source-a", [0, 0.04, -0.025, 0.02, 0.01, 0])
    save_source(registry, "source-b", [0, -0.02, 0.04, 0.01, -0.01, 0], indexed=True)
    job = job_for(registry, ["source-a", "source-b"])
    path = "/api/app/compositions"
    catalog = path + "/catalog?kind=results"
    command = "/api/app/command-center"
    calculation = {
        "schema_version": "strategy_composition_analysis.v2",
        "risk_free_rate_annual": job["config"]["risk_free_rate_annual"],
        "minimum_acceptable_return_annual": 0,
        "interval_boundary": "left_open_right_closed",
        "initial_allocation_fee_policy": "no_initial_allocation_fee",
    }

    def request(port, url, *, payload=None, key=None, native=False):
        headers = {}
        status, content_type, body = _request(
            port, url, method="GET" if payload is None else "POST", payload=payload,
            headers={"Idempotency-Key": key} if key else None, response_headers=headers,
        )
        assert status == 200, (url, status, body)
        if native:
            assert headers.get(READ_SIDE_HEADER) == "native", (url, headers)
        return json.loads(body) if "json" in content_type else body

    def finish(port, endpoint, payload, *, native):
        key = uuid4().hex
        started = time.perf_counter()
        accepted = request(port, endpoint, payload=payload, key=key, native=native)
        batch = f"/api/app/batches/{accepted['batch_id']}"
        origin = f"http://{HOST}:{port}"
        with connect(f"ws://{HOST}:{port}{batch}/stream", origin=origin) as stream:
            snapshot = json.loads(stream.recv(timeout=10))
            assert snapshot["type"] == "batch_snapshot"
            stages = []
            terminal = {"completed", "failed", "canceled"}
            current = snapshot["batch"]
            while current["status"] not in terminal and time.perf_counter() - started < 30:
                try:
                    event = json.loads(stream.recv(timeout=.05))
                except TimeoutError:
                    event = {}
                if event.get("type") == "job_log":
                    stages.append(event["stage"])
                current = request(port, batch, native=native)
            elapsed = (time.perf_counter() - started) * 1000
            current = request(port, batch, native=native)
            assert any(event["type"] == "job_log" for event in current["events"])
            if native:
                assert stages or snapshot["batch"]["status"] in terminal or any(
                    event.get("type") == "job_log" and event["seq"] <= snapshot["cursor"]
                    for event in current["events"]
                )
        assert current["status"] == "completed", current
        assert request(port, endpoint, payload=payload, key=key, native=native) == current
        status, _, body = _request(port, endpoint, method="POST", payload=payload | {"name": "Conflicting name"},
                                   headers={"Idempotency-Key": key})
        assert status == 409, body
        assert json.loads(body)["error"]["code"].endswith("_submission_conflict")
        return current["jobs"][0]["run_id"], elapsed

    def analysis(run, port=None):
        selection = (SavedCompositionResults(registry).selection(run) if port is None else
                     request(port, f"{path}/analysis/sources/{run}/selection", native=True))
        return {
            "schema_version": "strategy_composition_job.v2", "name": "Saved analysis",
            "execution_mode": "analyze_saved", "saved_composition_identity": selection["saved_composition_identity"],
            "analysis_window": selection["available_window"], "calculation": calculation,
        }

    def result_views(port, run, *, native, role):
        base = f"{path}/{run}"
        suffixes = ["", "/saved-projection", "/charts", f"/tables/{role}",
                    f"/tables/{role}/download", "/export", "/ai-readable"]
        return {suffix: request(port, base + suffix, native=native) for suffix in suffixes}

    def sealed_records(run):
        root = registry.app_paths["root"]
        package = registry.result_packages.load_committed(run)
        return {record["artifact_type"]: (record, (root / record["relative_path"]).read_bytes())
                for record in package["artifacts"]}

    def normalized(value, run, parent):
        if isinstance(value, dict):
            return {k: normalized(v, run, parent) for k, v in value.items()
                    if k not in {"content_hash", "manifest_content_hash", "result_package_hash",
                                 "composition_output_hash",
                                 "report_id", "source_manifest_hash", "created_at", "completed_at"}}
        if isinstance(value, list):
            return [normalized(v, run, parent) for v in value]
        if isinstance(value, str):
            return value.replace(run, "<run>").replace(parent, "<parent>")
        return value

    with _start_gateway(_ephemeral_ports(), tmp_path / "fastapi", repo_root=root) as reference:
        _wait_for_worker(reference)
        py_initial, py_initial_ms = finish(reference.worker_port, path, job, native=False)
        py_analysis, py_analysis_ms = finish(reference.worker_port, path + "/analysis", analysis(py_initial), native=False)
        selection = _request(
            reference.worker_port, f"{path}/benchmarks/sources/source-a/selection?" +
            urlencode({"candidate_id": job["sources"][0]["identity"]["candidate_id"]}),
        )
        assert selection[0] == 200, selection[2]
        benchmark_job = {
            **job, "schema_version": "strategy_composition_job.v2", "execution_mode": "reconfigure_new",
            "calculation": calculation, "analysis_window": analysis(py_initial)["analysis_window"],
            "benchmark": json.loads(selection[2])["benchmark"],
        }
        py_benchmark, py_benchmark_ms = finish(reference.worker_port, path, benchmark_job, native=False)
        roles = ("composition_equity", "composition_analysis_equity", "composition_equity")
        baseline = [result_views(reference.worker_port, run, native=False, role=role)
                    for run, role in zip((py_initial, py_analysis, py_benchmark), roles)]
        baseline_command = {row["run_id"]: row for row in request(reference.worker_port, command)["successful_runs"]}

    ports = _ephemeral_ports()
    with socket.socket() as blocked:
        blocked.bind((HOST, ports[1]))
        blocked.listen()
        with _start_gateway(ports, tmp_path / "cold", worker_blocked=True, repo_root=root) as cold:
            assert json.loads(cold.health_body)["python_worker_ready"] is False
            assert request(cold.port, command, native=True)
            assert request(cold.port, catalog, native=True)
            for endpoint in (path, path + "/analysis"):
                for payload, expected in ((b" " * (128 * 1024 + 1), 413), (b"{", 422), (b" " * (128 * 1024), 422)):
                    headers = {}
                    status, _, body = _request(cold.port, endpoint, method="POST", payload=payload, response_headers=headers)
                    assert status == expected, body
                    assert headers.get(READ_SIDE_HEADER) == "native"
            invalid = {**job, "sources": [
                {**job["sources"][0], "identity": {**job["sources"][0]["identity"], "run_id": "../outside"}},
                job["sources"][1],
            ]}
            status, _, body = _request(cold.port, path, method="POST", payload=invalid, headers={"Idempotency-Key": "traversal"})
            assert (status, json.loads(body)["error"]["code"]) == (409, "source_identity_invalid")

            def assert_published(run, reference_run):
                assert run in {row["run_id"] for row in request(cold.port, catalog, native=True)["rows"]}
                rows = request(cold.port, command, native=True)["successful_runs"]
                row, = [item for item in rows if item["run_id"] == run]
                expected = baseline_command[reference_run]
                assert row.keys() == expected.keys()
                variable = {"run_id", "registry_path", "created_at", "completed_at", "owner_pid", "owner_process_started_at",
                            "display_label", "selector_label", "canonical_stem", "identity"}
                assert {k: v for k, v in row.items() if k not in variable} == {
                    k: v for k, v in expected.items() if k not in variable
                }

            native_initial, native_initial_ms = finish(cold.port, path, job, native=True)
            assert_published(native_initial, py_initial)
            native_analysis, native_analysis_ms = finish(
                cold.port, path + "/analysis", analysis(native_initial, cold.port), native=True,
            )
            assert_published(native_analysis, py_analysis)
            native_benchmark, native_benchmark_ms = finish(cold.port, path, benchmark_job, native=True)
            assert_published(native_benchmark, py_benchmark)
            print(f"composition submit-to-terminal ms FastAPI={py_initial_ms:.2f} Rust={native_initial_ms:.2f}")
            print(f"analysis submit-to-terminal ms FastAPI={py_analysis_ms:.2f} Rust={native_analysis_ms:.2f}")
            print(f"reconfigure with benchmark submit-to-terminal ms FastAPI={py_benchmark_ms:.2f} Rust={native_benchmark_ms:.2f}")
            for native_run, py_run, expected, role in zip(
                (native_initial, native_analysis, native_benchmark), (py_initial, py_analysis, py_benchmark), baseline, roles,
            ):
                views = result_views(cold.port, native_run, native=True, role=role)
                for suffix, value in views.items():
                    assert normalized(value, native_run, native_initial) == normalized(
                        expected[suffix], py_run, py_initial,
                    ), suffix
                actual_files, expected_files = sealed_records(native_run), sealed_records(py_run)
                assert actual_files.keys() == expected_files.keys()
                for name, (record, content) in actual_files.items():
                    expected_record, expected_content = expected_files[name]
                    assert record["content_hash"] == "sha256:" + hashlib.sha256(content).hexdigest()
                    assert record["schema_version"] == expected_record["schema_version"]
                    assert record["row_count"] == expected_record["row_count"]
                    if record["relative_path"].endswith(".parquet"):
                        assert content == expected_content, name
                    else:
                        assert normalized(json.loads(content), native_run, native_initial) == normalized(
                            json.loads(expected_content), py_run, py_initial,
                        ), name
            # Hold the production reservation lock so the first job occupies
            # the native lane until cancellation and the stream are ready.
            dependency_db = sqlite3.connect(registry.result_dependencies.path, isolation_level=None)
            try:
                dependency_db.execute("BEGIN IMMEDIATE")
                held = request(cold.port, path, payload=job, key="hold-fifo", native=True)
                hold_path = f"/api/app/batches/{held['batch_id']}"
                queued = request(cold.port, path, payload=job, key="queued-cancel", native=True)
                assert queued["status"] == "queued"
                cancel_path = f"/api/app/batches/{queued['batch_id']}/cancel"
                status, _, body = _request(cold.port, cancel_path, method="POST")
                assert status == 200, body
                canceled = json.loads(body)
                assert canceled["status"] == "canceled", canceled
                assert canceled["jobs"][0]["run_id"] is None
                assert request(cold.port, path, payload=job, key="queued-cancel", native=True) == canceled
                streamed = request(cold.port, path, payload=job, key="queued-stream", native=True)
                batch_path = f"/api/app/batches/{streamed['batch_id']}"
                origin = f"http://{HOST}:{cold.port}"
                with connect(f"ws://{HOST}:{cold.port}{batch_path}/stream", origin=origin) as stream:
                    snapshot = json.loads(stream.recv(timeout=10))
                    assert snapshot["batch"]["status"] == "queued"
                    dependency_db.execute("ROLLBACK")
                    started = time.monotonic()
                    events = []
                    while time.monotonic() - started < 30:
                        event = json.loads(stream.recv(timeout=10))
                        events.append(event)
                        if event["type"] == "job_finished":
                            break
                    assert any(event["type"] == "job_log" and event.get("progress") for event in events)
                    assert events[-1]["type"] == "job_finished"
                    assert request(cold.port, batch_path, native=True)["status"] == "completed"
                    assert request(cold.port, hold_path, native=True)["status"] == "completed"
            finally:
                dependency_db.close()
            assert json.loads(_request(cold.port, HEALTH)[2])["python_worker_ready"] is False
