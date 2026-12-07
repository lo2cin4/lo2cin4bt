"""Exercise the built Rust gateway against the repository's Python API."""

import http.client
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urljoin

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
HOST = "127.0.0.1"
HEALTH = "/api/app/health"
FOCUS = "/api/app/ui/focus"
WINDOWS_TARGET = "x86_64-pc-windows-msvc"


@dataclass(frozen=True)
class Gateway:
    port: int
    health_status: int
    health_body: bytes
    health_seconds: float
    log: Path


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
            if 2424 not in ports:
                return ports


def _request(
    port: int,
    path: str,
    *,
    method: str = "GET",
    payload: Mapping[str, object] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = 60,
) -> tuple[int, str, bytes]:
    connection = http.client.HTTPConnection(HOST, port, timeout=timeout)
    try:
        request_headers = dict(headers or {})
        if payload is not None:
            request_headers["Content-Type"] = "application/json"
        connection.request(
            method,
            path,
            json.dumps(payload) if payload is not None else None,
            headers=request_headers,
        )
        with connection.getresponse() as response:
            return (
                response.status,
                response.getheader("Content-Type", ""),
                response.read(),
            )
    finally:
        connection.close()


def _cold_health(process: subprocess.Popen[bytes], port: int, log: Path) -> Gateway:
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
                    port, response.status, body, time.perf_counter() - started, log
                )
        finally:
            connection.close()
    raise AssertionError(
        f"Gateway did not listen on port {port} (exit={process.poll()})\n"
        + log.read_text(encoding="utf-8", errors="replace")
    )


def _stop_gateway(process: subprocess.Popen[bytes], ports: tuple[int, int]) -> None:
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


@pytest.fixture(scope="module")
def gateway(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Gateway]:
    binary = _desktop_binary()
    ports = _ephemeral_ports()
    port, worker_port = ports
    env = {
        **os.environ,
        "LO2CIN4BT_HOST": HOST,
        "LO2CIN4BT_PORT": str(port),
        "LO2CIN4BT_PYTHON_PORT": str(worker_port),
        "LO2CIN4BT_REPO_ROOT": str(REPO_ROOT),
        "CARGO_NET_OFFLINE": "true",
    }
    log = tmp_path_factory.mktemp("rust-gateway") / "gateway.log"
    with log.open("wb") as output:
        process = subprocess.Popen(
            [binary, "--headless"],
            cwd=REPO_ROOT,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            start_new_session=os.name != "nt",
            creationflags=subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0,
        )
        try:
            yield _cold_health(process, port, log)
        finally:
            _stop_gateway(process, ports)


def test_cold_health(gateway: Gateway) -> None:
    assert gateway.health_status == 200, gateway.health_body
    assert json.loads(gateway.health_body)["gateway"] == "rust_in_process_v1"
    assert gateway.health_seconds < 0.2, (
        f"First health response took {gateway.health_seconds * 1000:.1f} ms"
    )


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


def test_run_lists_and_config_catalog_match_python(gateway: Gateway) -> None:
    from app.api.service import AppAPIService

    deadline = time.monotonic() + 60
    while True:
        status, _, body = _request(gateway.port, HEALTH, timeout=5)
        assert status == 200, body
        if json.loads(body)["python_worker_ready"]:
            break
        assert time.monotonic() < deadline, (
            "Python worker did not become ready.\n"
            + gateway.log.read_text(encoding="utf-8", errors="replace")
        )
        time.sleep(0.1)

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
