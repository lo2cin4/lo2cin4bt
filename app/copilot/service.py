"""Bounded BYOK AI Copilot orchestrator wired directly to lo2cin4bt's MCP toolset."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any, Callable

from app.mcp.server import TOOLS_SCHEMA as MCP_TOOLS, Lo2cin4btMcpServer

from .providers import (
    PROVIDER_PRESETS,
    CopilotProviderError,
    NormalizedCompletion,
    complete_anthropic,
    complete_openai_compatible,
    discover_models,
    get_preset,
    validate_base_url,
)
from .secret_store import CopilotConfig, CopilotSecretStore, mask_api_key

MAX_TOOL_ROUNDS = 5
MAX_TOOL_RESULT_CHARS = 12_000
MAX_HISTORY_MESSAGES = 24
MODEL_REQUIRED = "Please detect or enter a model ID first."

SYSTEM_PROMPT = (
    "You are the built-in quantitative research Copilot inside the lo2cin4bt Desktop Workbench. "
    "Help users inspect configs, validate strategy JSON files, launch local backtests/WFA via the "
    "official Run Center queue, inspect verified KPI summaries, and navigate the live workbench UI.\n\n"
    "Hard rules:\n"
    "1. Local historical research simulation only. Never claim to execute live broker orders.\n"
    "2. Never invent or guess backtest KPIs, Sharpe, CAGR, drawdown, or run IDs — always read them "
    "from the official tools (`lo2cin4bt_list_runs`, `lo2cin4bt_get_run_summary`, `lo2cin4bt_list_configs`).\n"
    "3. When you finish inspecting or running a backtest that the user wants to view, call "
    "`lo2cin4bt_focus_app_view` so the workbench automatically opens the exact results page.\n"
    "4. Reply concisely in the same language the user writes in (Traditional Chinese or English)."
)

CompletionFn = Callable[..., NormalizedCompletion]


class CopilotService:
    """High-level BYOK Copilot service bridging LLM providers to local workbench tools."""

    def __init__(
        self,
        *,
        repo_root: Path,
        base_url: str = "http://127.0.0.1:2424",
        secret_store: CopilotSecretStore | None = None,
        openai_completer: CompletionFn = complete_openai_compatible,
        anthropic_completer: CompletionFn = complete_anthropic,
    ) -> None:
        self._repo_root = repo_root
        self._local_api_base = base_url.rstrip("/")
        self._store = secret_store or CopilotSecretStore()
        self._mcp = Lo2cin4btMcpServer(base_url=self._local_api_base, repo_root=self._repo_root)
        self._openai_completer = openai_completer
        self._anthropic_completer = anthropic_completer

    def get_public_config(self) -> dict[str, Any]:
        cfg = self._store.load_config()
        preset = get_preset(cfg.provider_id) if cfg.provider_id in {p.id for p in PROVIDER_PRESETS} else get_preset("openai")
        api_key = self._store.get_api_key(cfg.provider_id)
        key_status_by_provider = {
            p.id: bool(self._store.get_api_key(p.id)) for p in PROVIDER_PRESETS
        }
        return {
            "provider_id": cfg.provider_id,
            "protocol": preset.protocol,
            "base_url": cfg.base_url,
            "model": cfg.model,
            "temperature": cfg.temperature,
            "has_api_key": bool(api_key),
            "api_key_preview": mask_api_key(api_key),
            "requires_api_key": preset.requires_api_key,
            "storage_backend": self._store.storage_backend_label(),
            "key_status_by_provider": key_status_by_provider,
            "presets": [p.to_dict() for p in PROVIDER_PRESETS],
        }

    def update_config(
        self,
        *,
        provider_id: str,
        base_url: str | None = None,
        model: str | None = None,
        temperature: float | None = None,
        api_key: str | None = None,
        clear_api_key: bool = False,
    ) -> dict[str, Any]:
        preset = get_preset(provider_id)
        resolved_base = validate_base_url(base_url or preset.default_base_url)
        if model is None:
            current = self._store.load_config()
            model = current.model if current.provider_id == preset.id else ""
        resolved_temp = 0.2 if temperature is None else max(0.0, min(1.5, float(temperature)))

        if clear_api_key:
            self._store.delete_api_key(preset.id)
        elif api_key is not None and api_key.strip():
            self._store.set_api_key(preset.id, api_key.strip())
        self._store.save_config(
            CopilotConfig(
                provider_id=preset.id,
                base_url=resolved_base,
                model=model.strip(),
                temperature=resolved_temp,
            )
        )
        return self.get_public_config()

    async def list_models(
        self, *, provider_id: str, base_url: str | None, api_key: str | None
    ) -> dict[str, Any]:
        try:
            preset = get_preset(provider_id)
        except CopilotProviderError:
            raise CopilotProviderError("Unsupported provider.", status_code=400) from None
        base = validate_base_url(base_url or preset.default_base_url)
        key = (api_key or "").strip() or await asyncio.to_thread(self._store.get_api_key, preset.id)
        if preset.requires_api_key and not key:
            return {
                "ok": False, "requires_key": True, "provider_id": preset.id,
                "models": [], "source": "unconfigured",
                "message": "Enter API key to detect available models.",
            }
        try:
            models = await discover_models(preset, base, key)
        except CopilotProviderError:
            return {
                "ok": False, "requires_key": False, "provider_id": preset.id,
                "models": [], "source": "unavailable",
                "message": "Could not load the provider's model list. Enter a model ID.",
            }
        return {
            "ok": True, "provider_id": preset.id, "source": "live",
            "models": models, "count": len(models),
        }

    def test_connection(self) -> dict[str, Any]:
        cfg = self._store.load_config()
        if not cfg.model:
            raise CopilotProviderError(MODEL_REQUIRED, status_code=400)
        preset = get_preset(cfg.provider_id)
        api_key = self._store.get_api_key(cfg.provider_id)
        if preset.requires_api_key and not api_key:
            raise CopilotProviderError(
                f"{preset.label} requires an API key. Please save your key in AI Settings first.",
                status_code=400,
            )
        probe_messages = [{"role": "user", "content": "Reply with exactly: OK"}]
        if preset.protocol == "anthropic":
            completion = self._anthropic_completer(
                base_url=cfg.base_url,
                api_key=api_key,
                model=cfg.model,
                system_prompt="Connection test.",
                messages=probe_messages,
                tools=[],
                temperature=0.0,
            )
        else:
            completion = self._openai_completer(
                base_url=cfg.base_url,
                api_key=api_key,
                model=cfg.model,
                system_prompt="Connection test.",
                messages=probe_messages,
                tools=[],
                temperature=0.0,
                provider_id=cfg.provider_id,
            )
        return {
            "ok": True,
            "provider_id": cfg.provider_id,
            "model": cfg.model,
            "reply_preview": completion.text[:80],
        }

    def chat(
        self,
        *,
        messages: list[dict[str, str]],
        active_route: str | None = None,
        language: str = "zh-Hant",
    ) -> dict[str, Any]:
        cfg = self._store.load_config()
        if not cfg.model:
            raise CopilotProviderError(MODEL_REQUIRED, status_code=400)
        preset = get_preset(cfg.provider_id)
        api_key = self._store.get_api_key(cfg.provider_id)
        if preset.requires_api_key and not api_key:
            raise CopilotProviderError(
                f"尚未設定 {preset.label} API Key，請先點擊右上角設定輸入 Key，或切換為免 Key 的 Ollama 本地模型。",
                status_code=400,
            )

        sanitized: list[dict[str, Any]] = []
        for item in messages[-MAX_HISTORY_MESSAGES:]:
            role = str(item.get("role") or "").strip()
            content = str(item.get("content") or "").strip()
            if role in {"user", "assistant"} and content:
                sanitized.append({"role": role, "content": content})
        if not sanitized or sanitized[-1]["role"] != "user":
            raise CopilotProviderError("Chat requires at least one user message.", status_code=400)

        context_note = (
            f"\nCurrent workbench route: {active_route or '/'} | Preferred UI language: {language}"
        )
        system_prompt = SYSTEM_PROMPT + context_note
        tool_events: list[dict[str, Any]] = []

        if preset.protocol == "anthropic":
            reply = self._run_anthropic_loop(
                cfg=cfg,
                api_key=api_key,
                system_prompt=system_prompt,
                messages=sanitized,
                tool_events=tool_events,
            )
        else:
            reply = self._run_openai_loop(
                cfg=cfg,
                api_key=api_key,
                system_prompt=system_prompt,
                messages=sanitized,
                tool_events=tool_events,
            )

        return {
            "reply": reply,
            "tool_events": tool_events,
            "provider_id": cfg.provider_id,
            "model": cfg.model,
        }

    def _execute_tool(
        self,
        name: str,
        arguments: dict[str, Any],
        tool_events: list[dict[str, Any]],
    ) -> str:
        try:
            result = self._mcp.handle_tool(name, arguments)
            ok = True
            serialized = json.dumps(result, ensure_ascii=False, default=str)
        except Exception as exc:  # noqa: BLE001
            ok = False
            serialized = json.dumps({"error": str(exc)}, ensure_ascii=False)

        if len(serialized) > MAX_TOOL_RESULT_CHARS:
            serialized = serialized[:MAX_TOOL_RESULT_CHARS] + "...(truncated)"

        tool_events.append(
            {
                "tool": name,
                "arguments": arguments,
                "ok": ok,
                "summary": serialized[:280],
            }
        )
        return serialized

    def _run_openai_loop(
        self,
        *,
        cfg: CopilotConfig,
        api_key: str | None,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tool_events: list[dict[str, Any]],
    ) -> str:
        convo: list[dict[str, Any]] = list(messages)
        for _ in range(MAX_TOOL_ROUNDS):
            completion = self._openai_completer(
                base_url=cfg.base_url,
                api_key=api_key,
                model=cfg.model,
                system_prompt=system_prompt,
                messages=convo,
                tools=MCP_TOOLS,
                temperature=cfg.temperature,
                provider_id=cfg.provider_id,
            )
            if not completion.tool_calls:
                return completion.text or "（已完成）"
            convo.append(completion.raw_assistant_message)
            for call in completion.tool_calls:
                tool_output = self._execute_tool(call.name, call.arguments, tool_events)
                convo.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.id,
                        "content": tool_output,
                    }
                )
        return "已達到單輪最大工具調用次數（5 次），請檢視上方執行紀錄並繼續追問。"

    def _run_anthropic_loop(
        self,
        *,
        cfg: CopilotConfig,
        api_key: str | None,
        system_prompt: str,
        messages: list[dict[str, Any]],
        tool_events: list[dict[str, Any]],
    ) -> str:
        convo: list[dict[str, Any]] = list(messages)
        for _ in range(MAX_TOOL_ROUNDS):
            completion = self._anthropic_completer(
                base_url=cfg.base_url,
                api_key=api_key,
                model=cfg.model,
                system_prompt=system_prompt,
                messages=convo,
                tools=MCP_TOOLS,
                temperature=cfg.temperature,
            )
            if not completion.tool_calls:
                return completion.text or "（已完成）"
            convo.append(completion.raw_assistant_message)
            result_blocks = []
            for call in completion.tool_calls:
                tool_output = self._execute_tool(call.name, call.arguments, tool_events)
                result_blocks.append(
                    {
                        "type": "tool_result",
                        "tool_use_id": call.id,
                        "content": tool_output,
                    }
                )
            convo.append({"role": "user", "content": result_blocks})
        return "已達到單輪最大工具調用次數（5 次），請檢視上方執行紀錄並繼續追問。"
