"""Local UI focus bridge allowing MCP/CLI tools to navigate the open app safely."""

from __future__ import annotations

import asyncio
import json
import threading
from datetime import datetime, timezone
from typing import Any, Dict

from fastapi import APIRouter, HTTPException
from fastapi.responses import StreamingResponse
from pydantic import AliasChoices, BaseModel, Field

ALLOWED_UI_ROUTES = frozenset(
    {
        "/",
        "/run-center",
        "/metrics",
        "/metrics/parameter-matrix",
        "/metrics/backtests",
        "/wfa",
        "/compositions",
    }
)
ALLOWED_SEARCH_KEYS = frozenset({"runId", "backtestId", "tab", "candidateId"})


class UiFocusRequest(BaseModel):
    path: str = Field(validation_alias=AliasChoices("path", "route"))
    search: Dict[str, str] = Field(default_factory=dict)
    reason: str = ""


def validate_ui_focus(path: str, search: Dict[str, str] | None = None) -> Dict[str, Any]:
    """Validate an internal SPA navigation target (fail-closed against open redirects)."""
    normalized_path = path.strip()
    if normalized_path not in ALLOWED_UI_ROUTES:
        raise ValueError(
            f"Unsupported UI route {path!r}. Allowed routes: {sorted(ALLOWED_UI_ROUTES)}"
        )
    cleaned_search: Dict[str, str] = {}
    if search and "run_id" in search and "runId" in search:
        raise ValueError("Specify only one run ID.")
    for key, value in (search or {}).items():
        if key == "run_id":
            key = "runId"
        if key not in ALLOWED_SEARCH_KEYS:
            raise ValueError(
                f"Unsupported search parameter {key!r}. Allowed keys: {sorted(ALLOWED_SEARCH_KEYS)}"
            )
        text = str(value).strip()
        if len(text) > 512 or any(ch in text for ch in ("\r", "\n", "\x00")):
            raise ValueError(f"Invalid value for search parameter {key!r}")
        if text:
            cleaned_search[key] = text
    return {"path": normalized_path, "search": cleaned_search}


class UiFocusHub:
    """In-memory monotonic focus state shared between HTTP callers and SSE clients."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._seq = 0
        self._latest: Dict[str, Any] | None = None

    def publish(self, path: str, search: Dict[str, str] | None = None, reason: str = "") -> Dict[str, Any]:
        validated = validate_ui_focus(path, search)
        trimmed_reason = str(reason or "").strip()[:240]
        now = datetime.now(timezone.utc).isoformat()
        with self._lock:
            self._seq += 1
            event = {
                "seq": self._seq,
                "type": "focus",
                "path": validated["path"],
                "search": validated["search"],
                "reason": trimmed_reason,
                "updated_at": now,
            }
            self._latest = event
            return dict(event)

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "seq": self._seq,
                "latest": dict(self._latest) if self._latest is not None else None,
            }


def ui_focus_router(hub: UiFocusHub | None = None) -> APIRouter:
    focus_hub = hub or UiFocusHub()
    router = APIRouter(prefix="/api/app/ui")

    @router.get("/focus")
    def get_ui_focus() -> Dict[str, Any]:
        return focus_hub.snapshot()

    @router.post("/focus")
    def set_ui_focus(payload: UiFocusRequest) -> Dict[str, Any]:
        try:
            return focus_hub.publish(
                path=payload.path,
                search=payload.search,
                reason=payload.reason,
            )
        except ValueError as exc:
            raise HTTPException(status_code=422, detail=str(exc)) from exc

    @router.get("/events")
    async def stream_ui_events() -> StreamingResponse:
        async def event_stream():
            initial = focus_hub.snapshot()
            last_seq = initial["seq"]
            yield f"event: ready\ndata: {json.dumps({'seq': last_seq})}\n\n"
            heartbeat_ticks = 0
            while True:
                await asyncio.sleep(0.35)
                snap = focus_hub.snapshot()
                if snap["seq"] > last_seq and snap["latest"] is not None:
                    last_seq = snap["seq"]
                    heartbeat_ticks = 0
                    yield f"event: focus\ndata: {json.dumps(snap['latest'])}\n\n"
                else:
                    heartbeat_ticks += 1
                    if heartbeat_ticks >= 40:
                        heartbeat_ticks = 0
                        yield ": keepalive\n\n"

        return StreamingResponse(
            event_stream(),
            media_type="text/event-stream",
            headers={
                "Cache-Control": "no-cache",
                "Connection": "keep-alive",
                "X-Accel-Buffering": "no",
            },
        )

    return router
