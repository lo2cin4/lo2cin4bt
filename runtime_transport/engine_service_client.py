"""Neutral transport client for the single persistent Rust engine service."""

from __future__ import annotations

import queue
import os
import signal
import subprocess
import tempfile
import threading
import time
import uuid
from collections import deque
from typing import Any, Callable, Dict, List, Mapping, Optional

DEFAULT_IDLE_HEARTBEAT_TIMEOUT_SECONDS = 120

# These operations inspect saved data. Their UI deadlines must not terminate
# unrelated execution requests multiplexed through the same engine process.
REQUEST_SCOPED_TIMEOUT_OPERATIONS = frozenset({
    "market_data_bundle_v3_replay",
    "market_price_reference",
    "plot_bundle",
    "cash_price_source",
    "backtest_detail_bundle",
    "perpetual_trade_report",
    "perpetual_equity_report",
    "perpetual_benchmark_report",
    "cash_analysis",
})

class EngineServiceError(RuntimeError):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        retryable: bool = False,
        context: Optional[Mapping[str, Any]] = None,
    ):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.retryable = retryable
        self.context = dict(context or {})


class EngineServiceTimeoutError(subprocess.TimeoutExpired):
    """Typed client timeout retaining subprocess.TimeoutExpired compatibility."""

    def __init__(
        self,
        command: str,
        timeout: int | None = None,
        *,
        context: Optional[Mapping[str, Any]] = None,
    ) -> None:
        super().__init__(command, timeout)
        self.code = "client_timeout"
        self.message = f"{command} timed out after {timeout} seconds"
        self.retryable = True
        self.context = dict(context or {})


class EngineServiceClient:
    protocol_version = "engine_service.v1"

    def __init__(
        self,
        process_factory: Callable[[], subprocess.Popen[str]],
        *,
        availability_check: Callable[[], bool],
        readiness_timeout: int | None = None,
    ) -> None:
        self._process_factory = process_factory
        self._availability_check = availability_check
        self._readiness_timeout = readiness_timeout
        self._lifecycle_lock = threading.RLock()
        self._write_lock = threading.Lock()
        self._pending_lock = threading.Lock()
        self._process: Optional[subprocess.Popen[str]] = None
        self._pending: Dict[str, tuple[subprocess.Popen[str], queue.Queue[Dict[str, Any]]]] = {}
        self._active_worker_requests: set[str] = set()
        self._recent_stderr: deque[str] = deque(maxlen=100)
        self._write_trace: deque[Dict[str, Any]] = deque(maxlen=100)
        self._read_trace: deque[Dict[str, Any]] = deque(maxlen=100)

    @property
    def recent_stderr(self) -> tuple[str, ...]:
        return tuple(self._recent_stderr)

    @property
    def write_trace(self) -> tuple[Dict[str, Any], ...]:
        return tuple(self._write_trace)

    @property
    def read_trace(self) -> tuple[Dict[str, Any], ...]:
        return tuple(self._read_trace)

    @property
    def process(self) -> Optional[subprocess.Popen[str]]:
        with self._lifecycle_lock:
            return self._process

    def start(self) -> subprocess.Popen[str]:
        if not self._availability_check():
            raise RuntimeError(
                "Rust core is unavailable; cargo or crate directory is missing"
            )
        with self._lifecycle_lock:
            process = self._process
            if process is not None and process.poll() is None:
                return process
            if process is not None:
                self._process = None
                self._fail_pending(process, "service_exited", "Rust engine service exited")
            process = self._process_factory()
            if process.stdout is None or process.stdin is None:
                self._terminate_process(process)
                raise RuntimeError(
                    "Rust engine service requires stdin and stdout pipes"
                )
            self._process = process
            startup_stderr: deque[str] = deque(maxlen=12)
            stderr = getattr(process, "stderr", None)
            if stderr is not None:
                threading.Thread(
                    target=self._stderr_loop,
                    args=(stderr, startup_stderr),
                    name="lo2cin4bt-engine-service-stderr",
                    daemon=True,
                ).start()
            threading.Thread(
                target=self._reader_loop,
                args=(process,),
                name="lo2cin4bt-engine-service-reader",
                daemon=True,
            ).start()
            if self._readiness_timeout is not None:
                try:
                    self._await_readiness(process, timeout=self._readiness_timeout, startup_stderr=startup_stderr)
                except Exception:
                    if self._process is process:
                        self._process = None
                    self._terminate_process(process)
                    raise
            return process

    def _await_readiness(self, process: subprocess.Popen[str], *, timeout: int, startup_stderr: deque[str] | None = None) -> None:
        timeout_seconds = max(1, int(timeout))
        started = time.monotonic()
        request_id = f"python-readiness-{uuid.uuid4().hex}"
        response_queue: queue.Queue[Dict[str, Any]] = queue.Queue()
        self._register_pending(process, request_id, response_queue)
        envelope = {
            "protocol_version": self.protocol_version,
            "request_id": request_id,
            "command": "health",
            "operation": None,
            "payload": {},
            "deadline_unix_ms": int(time.time() * 1000) + timeout_seconds * 1000,
            "resource_budget": {"max_operation_ms": timeout_seconds * 1000},
        }
        try:
            self._write(process, envelope)
            try:
                response = response_queue.get(timeout=timeout_seconds)
            except queue.Empty as exc:
                args = getattr(process, "args", None)
                executable = args[0] if isinstance(args, (list, tuple)) and args else args
                mode = "cargo" if executable and os.path.basename(str(executable)).lower() in {"cargo", "cargo.exe"} else "direct_or_unknown"
                tail = " | ".join(list(startup_stderr or ())[-2:])[:400] or "unavailable"
                raise subprocess.TimeoutExpired(
                    f"engine_service_cli readiness (mode={mode}, elapsed={time.monotonic()-started:.1f}s, service_started=unknown, stderr={tail})", timeout_seconds
                ) from exc
            status = str(response.get("status") or "")
            if status == "error":
                raw_error = response.get("error")
                error = raw_error if isinstance(raw_error, dict) else {}
                raise EngineServiceError(
                    str(error.get("code") or "service_start_failed"),
                    str(error.get("message") or "Rust engine service failed readiness"),
                    retryable=bool(error.get("retryable")),
                )
            if status != "ok":
                raise RuntimeError(
                    f"Rust engine service readiness returned status={status or '<missing>'}"
                )
        finally:
            self._remove_pending(process, request_id)

    def execute(
        self,
        operation: str,
        payload: Dict[str, Any],
        *,
        timeout: Optional[int],
        request_id: Optional[str] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
        max_payload_bytes: Optional[int] = None,
    ) -> Dict[str, Any]:
        result = self.request(
            "execute",
            payload,
            timeout=timeout,
            operation=operation,
            request_id=request_id,
            progress_callback=progress_callback,
            max_payload_bytes=max_payload_bytes,
        )
        if not isinstance(result, dict):
            raise RuntimeError("Rust engine service result must be an object")
        return result

    def execute_engine_request(
        self,
        engine_request: Dict[str, Any],
        market_data_bundle: Dict[str, Any],
        *,
        market_data_bundle_root: str,
        timeout: int | None = None,
        artifact_output_dir: Optional[str] = None,
        artifact_run_id: Optional[str] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
        idle_heartbeat_timeout: int | None = DEFAULT_IDLE_HEARTBEAT_TIMEOUT_SECONDS,
    ) -> Dict[str, Any]:
        result = self.request(
            "execute_engine_request",
            {
                "engine_request": engine_request,
                "market_data_bundle": market_data_bundle,
                "market_data_bundle_root": market_data_bundle_root,
                "artifact_output_dir": artifact_output_dir,
                "artifact_run_id": artifact_run_id,
            },
            timeout=timeout,
            progress_callback=progress_callback,
            idle_heartbeat_timeout=idle_heartbeat_timeout,
            max_payload_bytes=8 * 1024 * 1024,
        )
        if not isinstance(result, dict):
            raise RuntimeError("Rust EngineRequest result must be an object")
        return result

    def execute_engine_request_batch(
        self,
        engine_requests: List[Dict[str, Any]],
        market_data_bundle: Dict[str, Any],
        *,
        market_data_bundle_root: str,
        timeout: int | None = None,
        artifact_output_dir: Optional[str] = None,
        artifact_run_id: Optional[str] = None,
        result_materialization: str = "full",
        candidate_artifact_run_ids: Optional[Mapping[str,str]] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
        workload_plan: Optional[Mapping[str, Any]] = None,
        idle_heartbeat_timeout: int | None = DEFAULT_IDLE_HEARTBEAT_TIMEOUT_SECONDS,
    ) -> Dict[str, Any]:
        workload_context = (
            {"workload_plan": dict(workload_plan)} if workload_plan is not None else {}
        )
        request_kwargs: Dict[str, Any] = {
            "timeout": timeout,
            "progress_callback": progress_callback,
            "idle_heartbeat_timeout": idle_heartbeat_timeout,
            "max_payload_bytes": 8 * 1024 * 1024,
        }
        if workload_context:
            request_kwargs["workload_context"] = workload_context
        result = self.request(
            "execute_engine_request_batch",
            {
                "engine_requests": engine_requests,
                **({"candidate_artifact_run_ids":dict(candidate_artifact_run_ids)} if candidate_artifact_run_ids is not None else {}),
                "market_data_bundle": market_data_bundle,
                "market_data_bundle_root": market_data_bundle_root,
                "artifact_output_dir": artifact_output_dir,
                "artifact_run_id": artifact_run_id,
                "result_materialization": result_materialization,
                "workload_plan": (
                    dict(workload_plan) if workload_plan is not None else None
                ),
            },
            **request_kwargs,
        )
        if not isinstance(result, dict):
            raise RuntimeError("Rust EngineRequest batch result must be an object")
        return result

    def request(
        self,
        command: str,
        payload: Any,
        *,
        timeout: int | None = None,
        operation: Optional[str] = None,
        request_id: Optional[str] = None,
        progress_callback: Optional[Callable[[Dict[str, Any]], None]] = None,
        max_payload_bytes: Optional[int] = None,
        workload_context: Optional[Mapping[str, Any]] = None,
        idle_heartbeat_timeout: int | None = None,
        cancel_on_timeout: bool = True,
        _expected_process: Optional[subprocess.Popen[str]] = None,
    ) -> Any:
        process = self.start() if _expected_process is None else _expected_process
        def abort_timed_out_request(request_id: str) -> None:
            if command == "execute" and operation in REQUEST_SCOPED_TIMEOUT_OPERATIONS:
                self._cancel_request_best_effort(request_id, process=process)
            else:
                self._abort_timed_out_request(request_id, process=process)

        resolved_request_id = request_id or f"python-{uuid.uuid4().hex}"
        response_queue: queue.Queue[Dict[str, Any]] = queue.Queue()
        self._register_pending(
            process, resolved_request_id, response_queue,
            worker=command in {
                "execute", "execute_engine_request", "execute_engine_request_batch",
                "validate_engine_request", "compile_strategy_config", "prepare", "bind_sealed",
            },
        )

        envelope = {
            "protocol_version": self.protocol_version,
            "request_id": resolved_request_id,
            "command": command,
            "operation": operation,
            "payload": payload,
            "resource_budget": {
                **(
                    {"max_payload_bytes": max_payload_bytes}
                    if max_payload_bytes is not None
                    else {}
                ),
            },
        }
        timeout_seconds = None if timeout is None else max(1, int(timeout))
        if timeout_seconds is not None:
            envelope["deadline_unix_ms"] = int(time.time() * 1000) + timeout_seconds * 1000
            envelope["resource_budget"]["max_operation_ms"] = timeout_seconds * 1000
        try:
            if max_payload_bytes is None:
                self._write(process, envelope)
            else:
                self._write(
                    process, envelope, max_payload_bytes=max_payload_bytes
                )
            deadline = (
                time.monotonic() + timeout_seconds
                if timeout_seconds is not None
                else None
            )
            idle_deadline = None
            idle_seconds = None
            if idle_heartbeat_timeout is not None:
                idle_seconds = max(1, int(idle_heartbeat_timeout))
                idle_deadline = time.monotonic() + idle_seconds
            while True:
                remaining = (
                    deadline - time.monotonic() if deadline is not None else None
                )
                if remaining is not None and remaining <= 0:
                    if cancel_on_timeout:
                        abort_timed_out_request(resolved_request_id)
                    raise EngineServiceTimeoutError(
                        "engine_service_cli",
                        int(timeout_seconds),
                        context=workload_context,
                    )
                wait_timeout = remaining
                if idle_deadline is not None:
                    idle_remaining = idle_deadline - time.monotonic()
                    if idle_remaining <= 0:
                        if cancel_on_timeout:
                            abort_timed_out_request(resolved_request_id)
                        timeout_context = {
                            **dict(workload_context or {}),
                            "timeout_kind": "idle_heartbeat",
                        }
                        raise EngineServiceTimeoutError(
                            "engine_service_cli",
                            int(timeout_seconds or idle_seconds or 1),
                            context=timeout_context,
                        )
                    wait_timeout = (
                        idle_remaining
                        if wait_timeout is None
                        else min(wait_timeout, idle_remaining)
                    )
                try:
                    if wait_timeout is None:
                        response = response_queue.get()
                    else:
                        response = response_queue.get(timeout=wait_timeout)
                except queue.Empty as exc:
                    if cancel_on_timeout:
                        abort_timed_out_request(resolved_request_id)
                    timeout_context = dict(workload_context or {})
                    if idle_deadline is not None and (
                        idle_deadline - time.monotonic() <= 0
                    ):
                        timeout_context["timeout_kind"] = "idle_heartbeat"
                    raise EngineServiceTimeoutError(
                        "engine_service_cli",
                        int(timeout_seconds or idle_seconds or 1),
                        context=timeout_context,
                    ) from exc
                status = str(response.get("status") or "")
                if status == "progress":
                    progress = response.get("result")
                    if progress_callback is not None and isinstance(progress, dict):
                        progress_callback(progress)
                    if idle_deadline is not None:
                        idle_deadline = time.monotonic() + max(
                            1, int(idle_heartbeat_timeout or 1)
                        )
                    continue
                if status == "error":
                    raw_error = response.get("error")
                    error = raw_error if isinstance(raw_error, dict) else {}
                    context = dict(workload_context or {})
                    result = response.get("result")
                    if isinstance(result, dict) and isinstance(result.get("diagnostics"), list):
                        context["diagnostics"] = result["diagnostics"]
                    raise EngineServiceError(
                        str(error.get("code") or "operation_failed"),
                        str(
                            error.get("message")
                            or "Rust engine service operation failed"
                        ),
                        retryable=bool(error.get("retryable")),
                        context=context,
                    )
                if status not in {"ok", "shutting_down"}:
                    raise RuntimeError(f"unknown Rust engine service status: {status}")
                return response.get("result")
        finally:
            self._remove_pending(process, resolved_request_id)

    def cancel_request(self, request_id: str, *, timeout: int = 2, _expected_process=None) -> bool:
        target = str(request_id or "").strip()
        if not target:
            return False
        try:
            result = self.request(
                "cancel",
                {"target_request_id": target},
                timeout=timeout,
                cancel_on_timeout=False,
                _expected_process=_expected_process,
            )
        except Exception:
            return False
        return isinstance(result, dict) and bool(result.get("accepted"))

    def _cancel_request_best_effort(self, request_id: str, *, process=None) -> None:
        self.cancel_request(request_id, timeout=2, _expected_process=process)

    def _abort_timed_out_request(self, request_id: str, *, process) -> None:
        """Cancel and terminate only the service that owned the stalled request."""
        self._cancel_request_best_effort(request_id, process=process)
        with self._lifecycle_lock:
            if self._process is process:
                self._process = None
        self._terminate_process(process)

    def cancel_all(self, *, timeout: int = 2) -> list[str]:
        with self._pending_lock:
            targets = sorted(self._active_worker_requests)
        accepted: list[str] = []
        for target in targets:
            if self.cancel_request(target, timeout=timeout):
                accepted.append(target)
        return accepted

    def close(self, *, graceful: bool = False) -> None:
        process = self.process
        if process is None:
            return
        if graceful and process.poll() is None:
            try:
                self.request("shutdown", {}, timeout=2)
            except Exception:
                pass
        with self._lifecycle_lock:
            if self._process is process:
                self._process = None
        self._terminate_process(process)

    def _write(
        self,
        process: subprocess.Popen[str],
        envelope: Dict[str, Any],
        *,
        max_payload_bytes: Optional[int] = None,
    ) -> None:
        import json

        serialization_started = time.perf_counter()
        byte_count = 0
        spool_memory_limit = 8 * 1024 * 1024
        encoded = tempfile.SpooledTemporaryFile(
            max_size=spool_memory_limit,
            mode="w+",
            encoding="utf-8",
            newline="",
        )
        encoder = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"))
        try:
            if envelope.get("operation") == "market_price_reference" and max_payload_bytes is not None:
                # Only this source-row-bounded operation opts into whole encoding.
                text = json.dumps(envelope, ensure_ascii=False, separators=(",", ":"))
                byte_count = len(text.encode("utf-8"))
                if byte_count > max_payload_bytes:
                    raise EngineServiceError(
                        "request_payload_too_large",
                        "engine service request exceeds the local payload budget",
                        context={"max_payload_bytes": int(max_payload_bytes),
                                 "observed_payload_bytes": byte_count},
                    )
                encoded.write(text)
                del text
            # Batch small JSON tokens without changing the streaming byte budget.
            pending_fragments: list[str] = []
            pending_bytes = 0
            fragments = () if byte_count else encoder.iterencode(envelope)
            for fragment in fragments:
                fragment_bytes = len(fragment.encode("utf-8"))
                byte_count += fragment_bytes
                if max_payload_bytes is not None and byte_count > max_payload_bytes:
                    raise EngineServiceError(
                        "request_payload_too_large",
                        "engine service request exceeds the local payload budget",
                        context={
                            "max_payload_bytes": int(max_payload_bytes),
                            "observed_payload_bytes": byte_count,
                        },
                    )
                pending_fragments.append(fragment)
                pending_bytes += fragment_bytes
                if pending_bytes >= 64 * 1024:
                    encoded.write("".join(pending_fragments))
                    pending_fragments.clear()
                    pending_bytes = 0
            if pending_fragments:
                encoded.write("".join(pending_fragments))
            encoded.seek(0)
            serialization_ms = (time.perf_counter() - serialization_started) * 1000.0
            write_started = time.perf_counter()
            with self._write_lock:
                if process.poll() is not None or process.stdin is None:
                    raise RuntimeError("Rust engine service is not running")
                if byte_count <= spool_memory_limit:
                    process.stdin.write(encoded.read() + "\n")
                else:
                    while True:
                        chunk = encoded.read(64 * 1024)
                        if not chunk:
                            break
                        process.stdin.write(chunk)
                    process.stdin.write("\n")
                process.stdin.flush()
        finally:
            encoded.close()
        if os.environ.get("LO2CIN4BT_ENGINE_PHASE_TIMINGS"):
            self._write_trace.append(
                {
                    "request_id": str(envelope.get("request_id") or ""),
                    "command": str(envelope.get("command") or ""),
                    "payload_bytes": byte_count,
                    "serialization_ms": round(serialization_ms, 3),
                    "write_flush_ms": round((time.perf_counter() - write_started) * 1000.0, 3),
                }
            )

    def _reader_loop(self, process: subprocess.Popen[str]) -> None:
        import json

        stdout = process.stdout
        if stdout is None:
            return
        try:
            for line in stdout:
                decode_started = time.perf_counter()
                try:
                    response = json.loads(line)
                except json.JSONDecodeError:
                    self._fail_pending(
                        process,
                        "invalid_service_response",
                        "Rust engine service emitted invalid JSON",
                    )
                    break
                if not isinstance(response, dict):
                    self._fail_pending(
                        process,
                        "invalid_service_response",
                        "Rust engine service response must be a JSON object",
                    )
                    break
                if os.environ.get("LO2CIN4BT_ENGINE_PHASE_TIMINGS"):
                    self._read_trace.append(
                        {
                            "request_id": str(response.get("request_id") or ""),
                            "status": str(response.get("status") or ""),
                            "payload_bytes": len(line.encode("utf-8")),
                            "decode_ms": round(
                                (time.perf_counter() - decode_started) * 1000.0, 3
                            ),
                        }
                    )
                request_id = str(response.get("request_id") or "")
                with self._pending_lock:
                    target = self._pending.get(request_id)
                if target is not None and target[0] is process:
                    target[1].put(response)
        finally:
            try:
                self._terminate_process(process)
            finally:
                # Readiness can be waiting while start() owns the lifecycle lock.
                self._fail_pending(process, "service_exited", "Rust engine service exited")
                with self._lifecycle_lock:
                    if self._process is process:
                        self._process = None


    def _stderr_loop(self, stderr: Any, startup_stderr: deque[str] | None = None) -> None:
        try:
            for line in stderr:
                message = str(line).rstrip("\r\n")
                if message:
                    self._recent_stderr.append(message)
                    if startup_stderr is not None:
                        startup_stderr.append(message)
        except (OSError, ValueError):
            return

    def _register_pending(self, process, request_id, response_queue, *, worker=False) -> None:
        with self._lifecycle_lock:
            if self._process is not process or process.poll() is not None:
                raise EngineServiceError("service_exited", "Rust engine service exited", retryable=True)
            with self._pending_lock:
                if request_id in self._pending:
                    raise ValueError(f"duplicate engine request_id: {request_id}")
                self._pending[request_id] = (process, response_queue)
                if worker:
                    self._active_worker_requests.add(request_id)

    def _remove_pending(self, process, request_id) -> None:
        with self._pending_lock:
            entry = self._pending.get(request_id)
            if entry is not None and entry[0] is process:
                self._pending.pop(request_id)
                self._active_worker_requests.discard(request_id)

    def _fail_pending(self, process, code: str, message: str) -> None:
        with self._pending_lock:
            targets = [target for owner, target in self._pending.values() if owner is process]
        frame = {
            "status": "error",
            "error": {"code": code, "message": message, "retryable": True},
        }
        for target in targets:
            target.put(frame)

    @staticmethod
    def _terminate_process(process: subprocess.Popen[str]) -> None:
        terminate_process_tree(process)


def _close_process_pipes(process: subprocess.Popen[str]) -> None:
    for stream_name in ("stdin", "stdout", "stderr"):
        stream = getattr(process, stream_name, None)
        if stream is not None:
            try:
                stream.close()
            except Exception:
                pass


def _signal_posix_process_group(process: subprocess.Popen[str], sig: int) -> bool:
    pid = getattr(process, "pid", None)
    killpg = getattr(os, "killpg", None)
    getpgid = getattr(os, "getpgid", None)
    if not (isinstance(pid, int) and pid > 0 and callable(killpg) and callable(getpgid)):
        return False
    try:
        pgid = getpgid(pid)
        killpg(pgid, sig)
        return True
    except (ProcessLookupError, PermissionError, OSError):
        return False


def terminate_process_tree(process: Optional[subprocess.Popen[str]]) -> None:
    if process is None:
        return
    try:
        poll = getattr(process, "poll", None)
        if callable(poll) and poll() is not None:
            return
        pid = getattr(process, "pid", None)
        if os.name == "nt" and isinstance(pid, int) and pid > 0:
            # The service may be started through `cargo run`; terminating only
            # that wrapper leaves engine_service_cli alive.  Kill the owned
            # process tree so Golden/test timeouts cannot leak a Rust child.
            try:
                result = subprocess.run(
                    ["taskkill", "/PID", str(pid), "/T", "/F"],
                    check=False,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            except OSError:
                result = None
            if (result is None or result.returncode != 0) and process.poll() is None:
                import psutil

                # Restricted hosts can deny taskkill even when the original
                # subprocess handle still permits terminating the owned child.
                try:
                    descendants = psutil.Process(pid).children(recursive=True)
                except psutil.Error:
                    descendants = []
                for descendant in reversed(descendants):
                    try:
                        descendant.kill()
                    except psutil.Error:
                        pass
                try:
                    process.kill()
                except OSError:
                    pass
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass
            return
        sigterm = getattr(signal, "SIGTERM", 15)
        sigkill = getattr(signal, "SIGKILL", 9)
        if not _signal_posix_process_group(process, sigterm):
            try:
                process.terminate()
            except OSError:
                pass
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            if not _signal_posix_process_group(process, sigkill):
                try:
                    process.kill()
                except OSError:
                    pass
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                pass
    finally:
        _close_process_pipes(process)
