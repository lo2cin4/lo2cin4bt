from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from threading import Thread
import io
import mimetypes
import os
import subprocess
from pathlib import Path
from typing import Any, Dict, List, Literal
from urllib.parse import urlsplit

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket, WebSocketDisconnect
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field
from starlette.background import BackgroundTask
from runtime_contracts.windows_path_io import io_path

from .service import AppAPIService
from .shared_chart_series import ResponseBudgetExceededError
from .composition_routes import composition_router
from .composition_export_routes import composition_export_router
from .ui_focus import ui_focus_router
from .copilot import build_copilot_router
from .candidate_detail_contract import CandidateDetailContractError
from app.runtime.result_package import ResultPackageError
from runtime_contracts.candidate_detail_locator import CandidateDetailLocatorError
from runtime_transport.engine_service_client import EngineServiceError, EngineServiceTimeoutError
from .backtest_detail_contract import BacktestDetailUnavailableError
from .cash_financial_detail_contract import CashFinancialDetailError
from .result_response_projection import CsvProjectionResponse, ResultProjectionRoute


class _CopilotValidationRequest(BaseModel):
    config_path: str | None = None
    config_json: dict[str, Any] | None = None


class _OwnedDownloadResponse(FileResponse):
    """Release only this response's exclusive scratch file, including send errors."""
    async def __call__(self, scope, receive, send):
        cleanup, self.background = self.background, None
        try:
            await super().__call__(scope, receive, send)
        finally:
            if cleanup is not None:
                await cleanup()


class BatchRequest(BaseModel):
    module: str = Field(pattern="^(autorunner|wfa|statanalyser|mixed)$")
    config_paths: List[str]


class _SelectedReplayExecutionRequest(BaseModel):
    run_id: str
    candidate_id: str


class StrategyConfigEditRequest(BaseModel):
    config_path: str
    content: str
    expected_current_sha256: str | None = None


class WorkspaceOpenRequest(BaseModel):
    target: str = Field(pattern="^[a-zA-Z0-9_-]+$")


class ParameterMatrixReviewPreviewRequest(BaseModel):
    acceptance: Dict[str, Any] | None = None
    ranking: Dict[str, Any] | None = None


class ParameterReviewTemplateRequest(BaseModel):
    name: str
    acceptance: Dict[str, Any] | None = None
    ranking: Dict[str, Any] | None = None


class ParameterReviewTemplateDeleteRequest(BaseModel):
    name: str


class ScreenshotBundleRequest(BaseModel):
    run_id: str
    backtest_id: str
    mosaic: bool = False


class LateBoundStaticFiles(StaticFiles):
    async def check_config(self) -> None:
        self.config_checked = True


_LOCAL_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_MUTATING_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
_CONTENT_SECURITY_POLICY = "; ".join(
    (
        "default-src 'self'",
        "object-src 'none'",
        "base-uri 'self'",
        "frame-ancestors 'none'",
        "img-src 'self' data: blob:",
        "style-src 'self' 'unsafe-inline'",
        "font-src 'self' data:",
        "connect-src 'self' ws: wss:",
    )
)


_HOST_FORBIDDEN_CHARS = frozenset("@/?#\\ \t\r\n")


def _parse_host_header(host_header: str) -> tuple[str, int | None] | None:
    if not host_header or any(ch in _HOST_FORBIDDEN_CHARS for ch in host_header):
        return None
    try:
        parsed = urlsplit(f"//{host_header}")
        hostname = parsed.hostname
        port = parsed.port
    except ValueError:
        return None
    if (
        not hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
    ):
        return None
    if port is not None and not (1 <= port <= 65535):
        return None
    return hostname.casefold(), port


def _request_hostname(host_header: str) -> str | None:
    parsed = _parse_host_header(host_header)
    return parsed[0] if parsed is not None else None


def _is_trusted_local_host(host_header: str, client_host: str | None) -> bool:
    hostname = _request_hostname(host_header)
    if hostname in _LOCAL_HOSTS:
        return True
    return hostname == "testserver" and client_host == "testclient"


def _is_same_origin(origin: str, host_header: str) -> bool:
    if not origin or _parse_host_header(host_header) is None:
        return False
    try:
        parsed = urlsplit(origin)
        _ = parsed.port
        hostname = parsed.hostname
    except ValueError:
        return False
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or not hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.path
        or parsed.query
        or parsed.fragment
    ):
        return False
    return parsed.netloc.casefold() == host_header.casefold()


def _resolve_screenshot_base_url(request: Request) -> str:
    host_header = request.headers.get("host", "")
    parsed_host = _parse_host_header(host_header)
    if parsed_host is None:
        raise HTTPException(status_code=400, detail="Invalid Host header for screenshot capture.")
    _hostname, host_port = parsed_host
    scheme = request.url.scheme if request.url.scheme in {"http", "https"} else "http"
    default_port = 443 if scheme == "https" else 80
    effective_host_port = host_port if host_port is not None else default_port

    configured_origin = getattr(request.app.state, "server_origin", None)
    if isinstance(configured_origin, str) and configured_origin.strip():
        origin_clean = configured_origin.strip().rstrip("/")
        origin_parsed = urlsplit(origin_clean)
        origin_default = 443 if origin_parsed.scheme == "https" else 80
        expected_port = origin_parsed.port or origin_default
        if effective_host_port != expected_port:
            raise HTTPException(
                status_code=400,
                detail="Screenshot capture rejected: Host port does not match server listening port.",
            )
        return origin_clean

    server = request.scope.get("server")
    if isinstance(server, (tuple, list)) and len(server) == 2 and server[0]:
        server_host = str(server[0])
        server_port = int(server[1]) if server[1] is not None else default_port
        if effective_host_port != server_port:
            raise HTTPException(
                status_code=400,
                detail="Screenshot capture rejected: Host port does not match server listening port.",
            )
        if server_host == "testserver":
            return str(request.base_url).rstrip("/")
        host_part = f"[{server_host}]" if ":" in server_host else server_host
        return f"{scheme}://{host_part}:{server_port}"

    return str(request.base_url).rstrip("/")


def _apply_browser_security_headers(response: Any) -> Any:
    response.headers["Content-Security-Policy"] = _CONTENT_SECURITY_POLICY
    response.headers["X-Content-Type-Options"] = "nosniff"
    response.headers["X-Frame-Options"] = "DENY"
    response.headers["Referrer-Policy"] = "no-referrer"
    response.headers["Cross-Origin-Opener-Policy"] = "same-origin"
    return response


def _http_error_code(status_code: int) -> str:
    return {
        400: "invalid_request",
        401: "unauthorized",
        403: "forbidden",
        404: "not_found",
        409: "conflict",
        422: "request_validation_failed",
    }.get(status_code, "internal_error" if status_code >= 500 else "request_failed")


def _typed_error_response(status_code: int, code: str, message: str) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={
            "error": {"code": code, "message": message},
            # Kept during the v2.3 UI migration; new consumers use ``error``.
            "detail": message,
        },
    )


def create_app(
    repo_root: Path,
    *,
    product_root: Path | None = None,
    frontend_dist: Path | None = None,
) -> FastAPI:
    repo_root = Path(repo_root).resolve()
    mimetypes.add_type("font/ttf", ".ttf")
    mimetypes.add_type("font/woff2", ".woff2")
    service = AppAPIService(repo_root, product_root=product_root)
    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        Thread(
            target=service.prewarm_metrics_selector,
            name="metrics-selector-prewarm",
            daemon=True,
        ).start()
        yield

    app = FastAPI(title="lo2cin4bt App API", version="2.3.0", lifespan=lifespan)
    app.state.app_service = service
    app.router.route_class = ResultProjectionRoute
    app.include_router(composition_router(service))
    app.include_router(composition_export_router(service))
    app.include_router(ui_focus_router())
    app.include_router(build_copilot_router(repo_root=repo_root))
    if os.getenv("LO2CIN4BT_DESKTOP_WORKER") == "1":
        from app.mcp.server import _validate_strategy_config_locally

        @app.post("/api/app/internal/scheduler/{batch_id}", include_in_schema=False)
        def execute_desktop_batch(
            batch_id: str, payload: BatchRequest, request: Request
        ) -> dict[str, Any]:
            if request.headers.get("x-lo2cin4bt-worker-tool") != "execute-batch":
                raise HTTPException(status_code=404, detail="Not Found")
            try:
                return service.scheduler.submit_batch(
                    payload.module, payload.config_paths, batch_id=batch_id
                )
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc

        @app.post("/api/app/internal/scheduler/{batch_id}/selected-replay", include_in_schema=False)
        def execute_desktop_selected_replay(
            batch_id: str, payload: _SelectedReplayExecutionRequest, request: Request
        ) -> dict[str, Any]:
            if request.headers.get("x-lo2cin4bt-worker-tool") != "execute-batch":
                raise HTTPException(status_code=404, detail="Not Found")
            try:
                return service.scheduler.submit_selected_replay(
                    payload.run_id, payload.candidate_id, batch_id=batch_id,
                )
            except ValueError as exc:
                raise HTTPException(status_code=409, detail={
                    "code": getattr(exc, "code", "selected_replay_invalid"),
                    "message": str(exc),
                }) from exc

        @app.post("/api/app/internal/copilot/validate-config", include_in_schema=False)
        def validate_copilot_config(
            payload: _CopilotValidationRequest, request: Request
        ) -> dict[str, Any]:
            if request.headers.get("x-lo2cin4bt-worker-tool") != "validate-config":
                raise HTTPException(status_code=404, detail="Not Found")
            try:
                return _validate_strategy_config_locally(
                    config_path=payload.config_path,
                    config_json=payload.config_json,
                    repo_root=repo_root,
                )
            except FileNotFoundError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            except ValueError as exc:
                raise HTTPException(status_code=400, detail=str(exc)) from exc
    app.add_middleware(GZipMiddleware, minimum_size=1024, compresslevel=5)

    @app.exception_handler(HTTPException)
    async def typed_http_exception(
        _request: Request, exc: HTTPException
    ) -> JSONResponse:
        if (
            isinstance(exc.detail, dict)
            and "code" in exc.detail
            and "message" in exc.detail
        ):
            code = str(exc.detail["code"])
            message = str(exc.detail["message"])
        else:
            code = _http_error_code(exc.status_code)
            message = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
        return _typed_error_response(exc.status_code, code, message)

    @app.exception_handler(RequestValidationError)
    async def typed_request_validation(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return _typed_error_response(
            422,
            "request_validation_failed",
            "Request payload does not match the API contract.",
        )

    @app.middleware("http")
    async def local_app_security_boundary(request: Request, call_next):
        host = request.headers.get("host", "")
        client_host = request.client.host if request.client is not None else None
        if not _is_trusted_local_host(host, client_host):
            return _apply_browser_security_headers(
                JSONResponse(
                    status_code=421,
                    content={
                        "error": {
                            "code": "untrusted_host",
                            "message": "The local app accepts loopback hosts only.",
                        }
                    },
                )
            )
        origin = request.headers.get("origin")
        if (
            request.method in _MUTATING_METHODS
            and origin is not None
            and not _is_same_origin(origin, host)
        ):
            return _apply_browser_security_headers(
                JSONResponse(
                    status_code=403,
                    content={
                        "error": {
                            "code": "cross_origin_request_forbidden",
                            "message": "State-changing requests must be same-origin.",
                        }
                    },
                )
            )
        response = await call_next(request)
        if (
            request.url.path.startswith("/api/")
            or request.url.path.startswith("/assets/")
            or "text/html" in request.headers.get("accept", "")
        ):
            response.headers["Cache-Control"] = "no-store, max-age=0"
            response.headers["Pragma"] = "no-cache"
            response.headers["Expires"] = "0"
        return _apply_browser_security_headers(response)

    @app.get("/api/app/health")
    def health() -> Dict[str, Any]:
        return {
            "status": "ok",
            "server_session_id": service.server_session_id,
            "server_started_at": service.server_started_at,
        }

    @app.get("/api/app/live-status")
    def live_status(request: Request) -> Dict[str, Any]:
        if request.headers.get("x-lo2cin4bt-read-projection") == "live":
            return service.live_status(include_rust_batch_services=True)
        return service.live_status()

    @app.get("/api/app/command-center")
    def command_center(request: Request) -> Dict[str, Any]:
        if request.headers.get("x-lo2cin4bt-read-projection") == "publish":
            return service.command_center(publish_read_side=True)
        return service.command_center()

    @app.get("/api/app/run-center/configs")
    def run_center_configs() -> Dict[str, Any]:
        return service.run_center_configs()

    @app.get("/api/app/run-center/strategy-config")
    def read_strategy_config(config_path: str) -> Dict[str, Any]:
        import hashlib
        from scripts.strategy_config import _target
        try:
            from app.runtime.builtin_configs import builtin_configs

            requested = Path(config_path).resolve()
            if requested == builtin_configs(service.product_root, "autorunner").get(requested.name):
                path = requested
            else:
                path = _target(Path(config_path), runs_root=Path(repo_root) / "workspace" / "runs")
            content = path.read_bytes()
            return {"config_path": str(path), "content": content.decode("utf-8"), "content_sha256": hashlib.sha256(content).hexdigest()}
        except (OSError, UnicodeError, ValueError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/app/run-center/strategy-config/preflight")
    def preflight_strategy_config(payload: StrategyConfigEditRequest) -> Dict[str, Any]:
        from scripts.strategy_config import _target, check_content
        try:
            return check_content(_target(Path(payload.config_path), runs_root=Path(repo_root) / "workspace" / "runs"), payload.content.encode("utf-8"))
        except (OSError, UnicodeError, ValueError, RuntimeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/app/run-center/strategy-config/save")
    def save_strategy_config(payload: StrategyConfigEditRequest) -> Dict[str, Any]:
        from scripts.strategy_config import save_content
        if not payload.expected_current_sha256:
            raise HTTPException(status_code=400, detail="Opened CONFIG hash is required")
        try:
            return save_content(Path(payload.config_path), payload.content.encode("utf-8"), expected_current_sha256=payload.expected_current_sha256, runs_root=Path(repo_root) / "workspace" / "runs")
        except (OSError, UnicodeError, ValueError, RuntimeError) as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/api/app/workspace/open")
    def open_workspace(payload: WorkspaceOpenRequest) -> Dict[str, Any]:
        try:
            return service.open_workspace_target(payload.target)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except OSError as exc:
            raise HTTPException(
                status_code=500, detail=f"Unable to open workspace: {exc}"
            ) from exc

    @app.post("/api/app/folders/open")
    def open_folder(payload: WorkspaceOpenRequest) -> Dict[str, Any]:
        try:
            return service.open_local_folder_target(payload.target)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except OSError as exc:
            raise HTTPException(
                status_code=500, detail=f"Unable to open local folder: {exc}"
            ) from exc

    @app.post("/api/app/batches")
    def create_batch(payload: BatchRequest) -> Dict[str, Any]:
        if not payload.config_paths:
            raise HTTPException(status_code=400, detail="config_paths cannot be empty")
        try:
            return service.scheduler.submit_batch(payload.module, payload.config_paths)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/app/batches/{batch_id}")
    def get_batch(batch_id: str) -> Dict[str, Any]:
        try:
            return service.scheduler.get_batch(batch_id)
        except KeyError as exc:
            raise HTTPException(
                status_code=404, detail=f"Unknown batch: {batch_id}"
            ) from exc

    @app.post('/api/app/runs/{run_id}/candidates/{candidate_id:path}/selected-replay')
    def selected_replay(run_id: str, candidate_id: str) -> Dict[str, Any]:
        try:
            return service.scheduler.submit_selected_replay(run_id, candidate_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail={'code':getattr(exc, 'code', 'selected_replay_invalid'), 'message':str(exc)}) from exc

    @app.get('/api/app/runs/{run_id}/candidates/{candidate_id:path}/selected-replay')
    def selected_replay_status(run_id: str, candidate_id: str) -> Dict[str, Any]:
        try:
            return service.scheduler.selected_replay_status(run_id, candidate_id)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/api/app/batches/{batch_id}/cancel")
    def cancel_batch(batch_id: str) -> Dict[str, Any]:
        try:
            return service.scheduler.cancel_batch(batch_id)
        except KeyError as exc:
            raise HTTPException(
                status_code=404, detail=f"Unknown batch: {batch_id}"
            ) from exc

    @app.websocket("/api/app/batches/{batch_id}/stream")
    async def batch_stream(websocket: WebSocket, batch_id: str) -> None:
        host = websocket.headers.get("host", "")
        client_host = websocket.client.host if websocket.client is not None else None
        origin = websocket.headers.get("origin", "")
        if not _is_trusted_local_host(host, client_host) or not _is_same_origin(
            origin, host
        ):
            await websocket.close(code=1008, reason="same-origin WebSocket required")
            return
        await websocket.accept()
        async def publish_events() -> None:
            cursor = None
            while True:
                try:
                    page = service.scheduler.get_events_since(batch_id, cursor)
                except KeyError:
                    return
                if page["snapshot"] is not None:
                    await websocket.send_json({
                        "type": "batch_resync" if page["resync"] else "batch_snapshot",
                        "batch": page["snapshot"], "cursor": page["next_cursor"],
                    })
                for event in page["events"]:
                    await websocket.send_json(event)
                cursor = page["next_cursor"]
                await asyncio.sleep(0.35)

        async def receive_disconnect() -> None:
            while True:
                message = await websocket.receive()
                if message["type"] == "websocket.disconnect":
                    return

        tasks = {asyncio.create_task(publish_events()), asyncio.create_task(receive_disconnect())}
        try:
            completed, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in completed:
                await task
        except WebSocketDisconnect:
            return
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    @app.get("/api/app/metrics/runs")
    def metrics_runs(request: Request) -> List[Dict[str, Any]]:
        if request.headers.get("x-lo2cin4bt-read-projection") == "publish":
            return service.metrics_runs(publish_read_side=True)
        return service.metrics_runs()

    @app.post("/api/app/screenshots")
    def capture_screenshot_bundle(
        payload: ScreenshotBundleRequest, request: Request
    ) -> Dict[str, Any]:
        base_url = _resolve_screenshot_base_url(request)
        try:
            return service.capture_screenshot_bundle(
                run_id=payload.run_id,
                backtest_id=payload.backtest_id,
                base_url=base_url,
                mosaic=payload.mosaic,
            )
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
            raise HTTPException(status_code=500, detail=str(exc)) from exc

    @app.get("/api/app/wfa/runs")
    def wfa_runs(request: Request) -> List[Dict[str, Any]]:
        if request.headers.get("x-lo2cin4bt-read-projection") == "publish":
            return service.wfa_runs(publish_read_side=True)
        return service.wfa_runs()

    @app.get("/api/app/statanalyser/runs")
    def stat_runs(request: Request) -> List[Dict[str, Any]]:
        if request.headers.get("x-lo2cin4bt-read-projection") == "publish":
            return service.stat_runs(publish_read_side=True)
        return service.stat_runs()

    @app.get("/api/app/metrics/{run_id}/overview", response_model=None)
    def metrics_overview(run_id: str, projection: Literal["header", "full"] = "full"):
        try:
            return JSONResponse(service.metrics_overview(run_id, projection=projection))
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get(
        "/api/app/metrics/{run_id}/portfolio-runs/{candidate_id}",
        response_model=None,
    )
    def metrics_portfolio_run(run_id: str, candidate_id: str):
        try:
            return JSONResponse(service.metrics_portfolio_run(run_id, candidate_id))
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/api/app/metrics/{run_id}/series", response_model=None)
    def metrics_series(
        run_id: str,
        candidate_ids: str = Query(default=""),
        include_benchmark: bool = Query(default=True),
        point_limit: int = Query(default=2000, ge=1, le=10000),
    ):
        requested = [value.strip() for value in candidate_ids.split(",") if value.strip()]
        try:
            return JSONResponse(
                service.metrics_series(
                    run_id,
                    candidate_ids=requested,
                    include_benchmark=include_benchmark,
                    point_limit=point_limit,
                )
            )
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ResultPackageError as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )
        except ResponseBudgetExceededError as exc:
            return JSONResponse(
                status_code=413,
                content={
                    "error": {
                        "code": "metrics_response_budget_exceeded",
                        "message": str(exc),
                    }
                },
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get(
        "/api/app/metrics/{run_id}/parameter-matrix/candidates/{candidate_id}/detail"
    )
    def parameter_matrix_candidate_detail(run_id: str, candidate_id: str):
        try:
            return service.parameter_matrix_candidate_detail(run_id, candidate_id)
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.reason_code, "message": str(exc)}},
            )
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except CandidateDetailContractError as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )

    @app.get(
        "/api/app/metrics/{run_id}/parameter-matrix/candidates/{candidate_id}/detail/raw"
    )
    def parameter_matrix_candidate_detail_raw(run_id: str, candidate_id: str):
        try:
            path, descriptor = service.parameter_matrix_candidate_detail_download(
                run_id, candidate_id
            )
            headers = {
                "X-Candidate-Id": str(descriptor.get("candidate_id") or candidate_id),
                "X-Request-Id": str(descriptor.get("request_id") or ""),
                "X-Request-Hash": str(descriptor.get("request_hash") or ""),
                "X-Artifact-Content-Hash": str(descriptor.get("content_hash") or ""),
                "X-Artifact-Byte-Count": str(descriptor.get("byte_count") or ""),
            }
            return FileResponse(
                io_path(path),
                media_type="application/json",
                filename=f"{candidate_id}.candidate-detail.json",
                headers=headers,
            )
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.reason_code, "message": str(exc)}},
            )
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except CandidateDetailContractError as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )

    @app.get("/api/app/metrics/{run_id}/parameter-matrix")
    def parameter_matrix(run_id: str, include_benchmark: bool = Query(default=True), projection: Literal["basic", "full"] = "full") -> Dict[str, Any]:
        try:
            return service.parameter_matrix(run_id, include_benchmark=include_benchmark, projection=projection)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.post("/api/app/metrics/{run_id}/parameter-matrix/review-preview")
    def parameter_matrix_review_preview(
        run_id: str, payload: ParameterMatrixReviewPreviewRequest
    ) -> Dict[str, Any]:
        try:
            return service.parameter_matrix_review_preview(run_id, payload.model_dump())
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/app/parameter-review/templates")
    def list_parameter_review_templates() -> Dict[str, Any]:
        return service.list_parameter_review_templates()

    @app.post("/api/app/parameter-review/templates")
    def save_parameter_review_template(
        payload: ParameterReviewTemplateRequest,
    ) -> Dict[str, Any]:
        try:
            return service.save_parameter_review_template(payload.model_dump())
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.delete("/api/app/parameter-review/templates")
    def delete_parameter_review_template(
        payload: ParameterReviewTemplateDeleteRequest,
    ) -> Dict[str, Any]:
        try:
            return service.delete_parameter_review_template(payload.name)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.put("/api/app/parameter-review/templates/default")
    def set_default_parameter_review_template(
        payload: ParameterReviewTemplateDeleteRequest,
    ) -> Dict[str, Any]:
        try:
            return service.set_default_parameter_review_template(payload.name)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/app/wfa/{run_id}/dashboard")
    def wfa_dashboard(run_id: str, request: Request) -> Dict[str, Any]:
        try:
            if request.headers.get("x-lo2cin4bt-read-projection") == "publish":
                return service.wfa_dashboard(run_id, publish_read_side=True)
            return service.wfa_dashboard(run_id)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/api/app/backtests/{run_id}/{backtest_id}")
    def backtest_detail(
        run_id: str,
        backtest_id: str,
        projection: Literal["summary", "full"] = "full",
    ):
        try:
            return JSONResponse(
                service.backtest_detail_initial(run_id, backtest_id, summary_only=projection == "summary")
            )
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(
                status_code=409,
                content={
                    "error": {
                        "code": exc.reason_code,
                        "message": str(exc),
                    }
                },
            )
        except (EngineServiceError, EngineServiceTimeoutError) as exc:
            return JSONResponse(
                status_code=504 if isinstance(exc, EngineServiceTimeoutError) else 502,
                content={"error": {"code": exc.code, "message": exc.message}},
            )
        except (CandidateDetailContractError, CandidateDetailLocatorError, ResultPackageError) as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )
        except FileNotFoundError as exc:
            return JSONResponse(
                status_code=404,
                content={"error": {"code": "artifact_not_found", "message": str(exc)}},
            )

    @app.get('/api/app/backtests/{run_id}/{backtest_id}/perpetual-trade-report')
    def perpetual_trade_report(run_id: str, backtest_id: str):
        try:
            return JSONResponse(service.perpetual_trade_report(run_id, backtest_id))
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.reason_code, 'message': str(exc)}})
        except (CandidateDetailContractError, CashFinancialDetailError) as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.code, 'message': str(exc)}})
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': getattr(exc, 'code', 'perpetual_trade_report_invalid'), 'message': str(exc)}})

    @app.get('/api/app/backtests/{run_id}/{backtest_id}/perpetual-equity-report')
    def perpetual_equity_report(run_id: str, backtest_id: str):
        try:
            return JSONResponse(service.perpetual_equity_report(run_id, backtest_id))
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.reason_code, 'message': str(exc)}})
        except (CandidateDetailContractError, CashFinancialDetailError) as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.code, 'message': str(exc)}})
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': getattr(exc, 'code', 'perpetual_equity_report_invalid'), 'message': str(exc)}})

    @app.get('/api/app/backtests/{run_id}/{backtest_id}/account-benchmark-report')
    @app.get('/api/app/backtests/{run_id}/{backtest_id}/perpetual-benchmark-report')
    def perpetual_benchmark_report(run_id: str, backtest_id: str):
        try:
            return JSONResponse(service.perpetual_benchmark_report(run_id, backtest_id))
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.reason_code, 'message': str(exc)}})
        except (CandidateDetailContractError, CashFinancialDetailError) as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.code, 'message': str(exc)}})
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': getattr(exc, 'code', 'perpetual_benchmark_report_invalid'), 'message': str(exc)}})

    @app.get('/api/app/backtests/{run_id}/{backtest_id}/market-price-reference')
    def market_price_reference(run_id: str, backtest_id: str):
        try:
            return JSONResponse(service.market_price_reference(run_id, backtest_id))
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.reason_code, 'message': str(exc)}})
        except (CandidateDetailContractError, CashFinancialDetailError) as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.code, 'message': str(exc)}})
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': getattr(exc, 'code', 'market_price_reference_invalid'), 'message': str(exc)}})

    @app.get('/api/app/backtests/{run_id}/{backtest_id}/cash-analysis')
    def cash_analysis(run_id: str, backtest_id: str, view: str = "full"):
        if view not in ("full", "summary"):
            raise HTTPException(status_code=422, detail="cash analysis view must be full or summary")
        try:
            return JSONResponse(service.cash_analysis(run_id, backtest_id, view=view))
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.reason_code, 'message': str(exc)}})
        except (CandidateDetailContractError, CashFinancialDetailError, ResultPackageError) as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.code, 'message': str(exc)}})
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            return JSONResponse(status_code=409, content={'error': {
                'code': getattr(exc, 'code', 'cash_analysis_invalid'), 'message': str(exc)}})

    @app.get('/api/app/backtests/{run_id}/{backtest_id}/cash-price-chart')
    def cash_price_chart(run_id: str, backtest_id: str, symbol: str | None = None):
        try:
            return JSONResponse(service.cash_price_chart(run_id, backtest_id, symbol))
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.reason_code, 'message': str(exc)}})
        except (CandidateDetailContractError, CashFinancialDetailError, ResultPackageError) as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.code, 'message': str(exc)}})
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            return JSONResponse(status_code=409, content={'error': {
                'code': getattr(exc, 'code', 'cash_price_chart_invalid'), 'message': str(exc)}})

    @app.get('/api/app/backtests/{run_id}/{backtest_id}/perpetual-price-chart')
    def perpetual_price_chart(run_id: str, backtest_id: str):
        try:
            return JSONResponse(service.perpetual_price_chart(run_id, backtest_id))
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.reason_code, 'message': str(exc)}})
        except CashFinancialDetailError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': exc.code, 'message': str(exc)}})
        except ValueError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': getattr(exc, 'code', 'perpetual_chart_invalid'), 'message': str(exc)}})
        except FileNotFoundError as exc:
            return JSONResponse(status_code=409, content={'error': {'code': 'perpetual_chart_invalid', 'message': str(exc)}})

    @app.get("/api/app/backtests/{run_id}/{backtest_id}/sections/{section}")
    def backtest_detail_section(
        run_id: str,
        backtest_id: str,
        section: str,
        page: int = Query(default=1, ge=1),
        page_size: int = Query(default=50, ge=1, le=500),
        cursor: str | None = Query(default=None),
        order_id: str | None = Query(default=None),
        cycle_id: str | None = Query(default=None),
        time_ns: str | None = Query(default=None),
        fill_id: str | None = Query(default=None),
        side: str | None = Query(default=None),
        completed: str | None = Query(default=None),
        entry_from_ns: str | None = Query(default=None),
        entry_to_ns: str | None = Query(default=None),
        min_net_realized_atoms: str | None = Query(default=None),
        sort_by: str | None = Query(default=None),
    ):
        try:
            section_kwargs = {"page": page, "page_size": page_size}
            if cursor is not None:
                section_kwargs["cursor"] = cursor
            if fill_id is not None:
                section_kwargs['fill_id'] = fill_id
            section_kwargs.update({key:value for key,value in dict(side=side, completed=completed,
                entry_from_ns=entry_from_ns, entry_to_ns=entry_to_ns,
                min_net_realized_atoms=min_net_realized_atoms, sort_by=sort_by).items() if value is not None})
            if section in service.perpetual_detail_contract.SECTIONS:
                section_kwargs.update(order_id=order_id, cycle_id=cycle_id, time_ns=time_ns)
            return JSONResponse(
                service.backtest_detail_section(
                    run_id,
                    backtest_id,
                    section,
                    **section_kwargs,
                )
            )
        except BacktestDetailUnavailableError as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.reason_code, "message": str(exc)}},
            )
        except (CandidateDetailContractError, CashFinancialDetailError, ResultPackageError) as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ResponseBudgetExceededError as exc:
            return JSONResponse(
                status_code=413,
                content={
                    "error": {
                        "code": "backtest_detail_response_budget_exceeded",
                        "message": str(exc),
                    }
                },
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/api/app/backtests/{run_id}/{backtest_id}/export.csv")
    def export_backtest_csv(run_id: str, backtest_id: str):
        try:
            frame, filename = service.export_backtest_csv(run_id, backtest_id)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        buffer = io.StringIO()
        frame.to_csv(buffer, index=False)
        headers = {"Content-Disposition": f'attachment; filename="{filename}"'}
        return CsvProjectionResponse(
            buffer, media_type="text/csv; charset=utf-8", headers=headers
        )

    @app.get("/api/app/backtests/{run_id}/{backtest_id}/export.raw")
    def export_backtest_raw(run_id: str, backtest_id: str):
        try:
            path, filename, cleanup = service.backtest_detail_raw_download(
                run_id, backtest_id
            )
        except CandidateDetailContractError as exc:
            return JSONResponse(
                status_code=409,
                content={"error": {"code": exc.code, "message": str(exc)}},
            )
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            return JSONResponse(
                status_code=413,
                content={
                    "error": {
                        "code": "backtest_detail_download_invalid",
                        "message": str(exc),
                    }
                },
            )
        background = BackgroundTask(path.unlink, missing_ok=True) if cleanup else None
        response_type = _OwnedDownloadResponse if cleanup else FileResponse
        return response_type(
            path,
            media_type="application/zip" if filename.endswith(".zip") else "application/json",
            filename=filename,
            background=background,
        )

    @app.get("/api/app/statanalyser/{run_id}")
    def statanalyser_summary(run_id: str) -> Dict[str, Any]:
        try:
            return service.statanalyser_summary(run_id)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/api/app/ai-readable/{run_id}")
    def ai_readable_output(run_id: str) -> Dict[str, Any]:
        try:
            return service.ai_readable_output(run_id)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    dist_dir = frontend_dist or service.product_root / "plotter" / "web" / "dist"
    assets_dir = dist_dir / "assets"
    app.mount(
        "/assets",
        LateBoundStaticFiles(directory=assets_dir, check_dir=False),
        name="app-assets",
    )
    fonts_dir = dist_dir / "fonts"
    app.mount(
        "/fonts",
        LateBoundStaticFiles(directory=fonts_dir, check_dir=False),
        name="app-fonts",
    )

    @app.get("/{full_path:path}", response_model=None)
    async def spa(full_path: str):
        if full_path.startswith("api/"):
            raise HTTPException(status_code=404, detail="Not found")
        index_path = dist_dir / "index.html"
        if index_path.exists():
            return FileResponse(
                index_path,
                headers={
                    "Cache-Control": "no-store, max-age=0",
                    "Pragma": "no-cache",
                    "Expires": "0",
                },
            )
        return JSONResponse(
            {
                "message": "App web frontend is not built yet.",
                "expected_dist": str(index_path),
                "next_steps": [
                    "cd plotter/web",
                    "npm ci",
                    "npm run build",
                    "cd ../..",
                    "uv run --locked --exact python main.py",
                ],
                "note": "This is expected after a fresh GitHub clone or source checkout because dist/ is a generated build artifact.",
            },
            status_code=503,
        )

    return app
