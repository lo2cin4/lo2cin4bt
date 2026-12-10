"""FastAPI router for the BYOK AI Copilot sidebar."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from fastapi import APIRouter, HTTPException
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field

from app.copilot import CopilotProviderError, CopilotService


class _CopilotRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def handle(request):
            try:
                return await handler(request)
            except RequestValidationError:
                raise HTTPException(
                    status_code=422, detail="Request payload does not match the API contract."
                ) from None

        return handle


class CopilotModelsRequest(BaseModel):
    provider_id: str = Field(..., min_length=1, max_length=64)
    base_url: str | None = Field(default=None, max_length=512)
    api_key: str | None = Field(default=None, max_length=512, repr=False)


class CopilotConfigUpdateRequest(CopilotModelsRequest):
    model: str | None = Field(
        default=None,
        max_length=256,
        description="An empty model ID clears the selection. Omit to keep it for the same provider.",
    )
    temperature: float | None = Field(default=0.2, ge=0.0, le=1.5)
    clear_api_key: bool = False


class CopilotMessageInput(BaseModel):
    role: str
    content: str


class CopilotChatRequest(BaseModel):
    messages: list[CopilotMessageInput] = Field(..., min_length=1, max_length=40)
    active_route: str | None = Field(default="/", max_length=256)
    language: str = Field(default="zh-Hant", max_length=32)


def build_copilot_router(
    *,
    repo_root: Path,
    local_api_base: str = "http://127.0.0.1:2424",
    copilot_service: CopilotService | None = None,
) -> APIRouter:
    router = APIRouter(prefix="/api/app/copilot", tags=["copilot"], route_class=_CopilotRoute)
    service = copilot_service or CopilotService(
        repo_root=repo_root,
        base_url=os.getenv("LO2CIN4BT_PUBLIC_BASE_URL") or local_api_base,
    )

    @router.get("/config")
    def get_copilot_config() -> dict[str, Any]:
        return service.get_public_config()

    @router.post("/models")
    async def get_copilot_models(payload: CopilotModelsRequest) -> dict[str, Any]:
        try:
            return await service.list_models(**payload.model_dump())
        except CopilotProviderError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

    @router.put("/config")
    def put_copilot_config(payload: CopilotConfigUpdateRequest) -> dict[str, Any]:
        try:
            return service.update_config(
                provider_id=payload.provider_id,
                base_url=payload.base_url,
                model=payload.model,
                temperature=payload.temperature,
                api_key=payload.api_key,
                clear_api_key=payload.clear_api_key,
            )
        except CopilotProviderError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

    @router.post("/test")
    def post_copilot_test() -> dict[str, Any]:
        try:
            return service.test_connection()
        except CopilotProviderError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

    @router.post("/chat")
    def post_copilot_chat(payload: CopilotChatRequest) -> dict[str, Any]:
        try:
            return service.chat(
                messages=[{"role": m.role, "content": m.content} for m in payload.messages],
                active_route=payload.active_route,
                language=payload.language,
            )
        except CopilotProviderError as exc:
            raise HTTPException(status_code=exc.status_code, detail=str(exc)) from exc

    return router
