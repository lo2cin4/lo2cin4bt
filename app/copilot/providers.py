"""Two universal LLM protocol adapters covering OpenAI-compatible and Anthropic APIs.

Instead of adding a separate SDK per model vendor, lo2cin4bt supports:
1. `openai_compatible`: OpenAI, Google Gemini (OpenAI endpoint), OpenRouter,
   DeepSeek, Groq, Ollama (local), LM Studio (local), and any custom endpoint.
2. `anthropic`: Anthropic Claude Messages API (`/v1/messages`).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
import json
from typing import Any, Literal
import urllib.error
import urllib.parse
import urllib.request

import aiohttp

ProtocolKind = Literal["openai_compatible", "anthropic"]
DEFAULT_TIMEOUT_SECONDS = 75.0


@dataclass(frozen=True)
class ProviderPreset:
    id: str
    label: str
    protocol: ProtocolKind
    default_base_url: str
    default_model: str
    suggested_models: tuple[str, ...]
    requires_api_key: bool
    key_placeholder: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "label": self.label,
            "protocol": self.protocol,
            "default_base_url": self.default_base_url,
            "default_model": self.default_model,
            "suggested_models": list(self.suggested_models),
            "requires_api_key": self.requires_api_key,
            "key_placeholder": self.key_placeholder,
        }


PROVIDER_PRESETS: tuple[ProviderPreset, ...] = (
    ProviderPreset(
        id="openai",
        label="OpenAI",
        protocol="openai_compatible",
        default_base_url="https://api.openai.com/v1",
        default_model="gpt-4.1-mini",
        suggested_models=("gpt-4.1-mini", "gpt-4.1", "o4-mini"),
        requires_api_key=True,
        key_placeholder="sk-...",
    ),
    ProviderPreset(
        id="anthropic",
        label="Anthropic Claude",
        protocol="anthropic",
        default_base_url="https://api.anthropic.com",
        default_model="claude-sonnet-4-20250514",
        suggested_models=("claude-sonnet-4-20250514", "claude-3-5-haiku-latest"),
        requires_api_key=True,
        key_placeholder="sk-ant-...",
    ),
    ProviderPreset(
        id="gemini",
        label="Google Gemini",
        protocol="openai_compatible",
        default_base_url="https://generativelanguage.googleapis.com/v1beta/openai",
        default_model="gemini-2.5-flash",
        suggested_models=("gemini-2.5-flash", "gemini-2.5-pro"),
        requires_api_key=True,
        key_placeholder="AIza...",
    ),
    ProviderPreset(
        id="openrouter",
        label="OpenRouter (All Models)",
        protocol="openai_compatible",
        default_base_url="https://openrouter.ai/api/v1",
        default_model="anthropic/claude-sonnet-4",
        suggested_models=(
            "anthropic/claude-sonnet-4",
            "openai/gpt-4.1-mini",
            "google/gemini-2.5-flash",
            "deepseek/deepseek-chat",
        ),
        requires_api_key=True,
        key_placeholder="sk-or-...",
    ),
    ProviderPreset(
        id="deepseek",
        label="DeepSeek",
        protocol="openai_compatible",
        default_base_url="https://api.deepseek.com/v1",
        default_model="deepseek-chat",
        suggested_models=("deepseek-chat", "deepseek-reasoner"),
        requires_api_key=True,
        key_placeholder="sk-...",
    ),
    ProviderPreset(
        id="ollama",
        label="Ollama (Local Free)",
        protocol="openai_compatible",
        default_base_url="http://127.0.0.1:11434/v1",
        default_model="qwen2.5:14b",
        suggested_models=("qwen2.5:14b", "llama3.2", "deepseek-r1:14b"),
        requires_api_key=False,
        key_placeholder="Optional (not needed locally)",
    ),
    ProviderPreset(
        id="custom",
        label="Custom OpenAI-Compatible",
        protocol="openai_compatible",
        default_base_url="http://127.0.0.1:1234/v1",
        default_model="local-model",
        suggested_models=("local-model",),
        requires_api_key=False,
        key_placeholder="Optional API key",
    ),
)

PRESETS_BY_ID: dict[str, ProviderPreset] = {preset.id: preset for preset in PROVIDER_PRESETS}


class CopilotProviderError(RuntimeError):
    """Raised when an upstream LLM provider call fails or violates schema."""

    def __init__(self, message: str, *, status_code: int = 502) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class NormalizedToolCall:
    id: str
    name: str
    arguments: dict[str, Any]


@dataclass(frozen=True)
class NormalizedCompletion:
    text: str
    tool_calls: tuple[NormalizedToolCall, ...]
    raw_assistant_message: dict[str, Any]


def get_preset(provider_id: str) -> ProviderPreset:
    preset = PRESETS_BY_ID.get(provider_id.strip())
    if preset is None:
        raise CopilotProviderError(
            f"Unsupported provider '{provider_id}'. Supported: {', '.join(PRESETS_BY_ID)}",
            status_code=400,
        )
    return preset


def validate_base_url(base_url: str) -> str:
    cleaned = base_url.strip().rstrip("/")
    try:
        parsed = urllib.parse.urlsplit(cleaned)
        port = parsed.port
        if (
            cleaned.startswith(("http://", "https://"))
            and parsed.hostname
            and "%" not in parsed.hostname
            and (port is None or 0 <= port <= 65535)
            and parsed.username is None
            and not any(
                ch.isspace() or ord(ch) < 32 or 127 <= ord(ch) <= 159 or ch in "\\?#"
                for ch in cleaned
            )
        ):
            return cleaned
    except ValueError:
        pass
    raise CopilotProviderError(
        "Base URL must be a valid http:// or https:// endpoint.",
        status_code=400,
    )


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_PROVIDER_HTTP = urllib.request.build_opener(_NoRedirect)


async def discover_models(
    preset: ProviderPreset, base: str, api_key: str | None
) -> list[dict[str, str]]:
    headers = {"Accept": "application/json", "User-Agent": "lo2cin4bt/2.4.0 (byok-copilot)"}
    if preset.protocol == "anthropic":
        headers.update({"x-api-key": api_key or "", "anthropic-version": "2023-06-01"})
        base = base.removesuffix("/messages")
        if base == preset.default_base_url:
            base += "/v1"
    elif api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    endpoints = [(f"{base}/models", "data", "id", 10)]
    if preset.id == "ollama":
        endpoints = [
            (f"{base.removesuffix('/v1')}/api/tags", "models", "name", 5),
            (f"{base}/models", "data", "id", 5),
        ]

    def clean(value: Any) -> str:
        value = value.strip() if isinstance(value, str) else ""
        if len(value) > 256 or any(ord(ch) < 32 or 127 <= ord(ch) <= 159 for ch in value):
            return ""
        return "" if api_key and api_key in value else value

    limit = 2 * 1024 * 1024
    async with aiohttp.ClientSession(headers=headers) as client:
        for url, field, id_field, timeout in endpoints:
            try:
                async with asyncio.timeout(timeout), client.get(url, allow_redirects=False) as response:
                    if not 200 <= response.status < 300:
                        continue
                    raw = bytearray()
                    async for chunk in response.content.iter_chunked(65536):
                        raw.extend(chunk)
                        if len(raw) > limit:
                            break
                payload = json.loads(raw) if len(raw) <= limit else None
                rows = payload.get(field) if isinstance(payload, dict) else None
                if not isinstance(rows, list):
                    continue
            except (aiohttp.ClientError, OSError, ValueError):
                continue
            catalog = {}
            for row in rows:
                if not isinstance(row, dict) or not (model_id := clean(row.get(id_field))):
                    continue
                label = clean(row.get("display_name")) if preset.protocol == "anthropic" else ""
                catalog.setdefault(model_id, label or model_id)
            recommended = dict.fromkeys((preset.default_model, *preset.suggested_models))
            ranked = [model_id for model_id in recommended if model_id in catalog]
            ranked.extend(sorted(catalog.keys() - recommended.keys()))
            return [{"id": model_id, "label": catalog[model_id]} for model_id in ranked[:200]]
    raise CopilotProviderError("Could not load the provider's model list.")


def _http_post_json(
    url: str,
    payload: dict[str, Any],
    headers: dict[str, str],
    *,
    timeout: float = DEFAULT_TIMEOUT_SECONDS,
) -> dict[str, Any]:
    encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=encoded,
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "lo2cin4bt/2.4.0 (byok-copilot)",
            **headers,
        },
        method="POST",
    )
    try:
        with _PROVIDER_HTTP.open(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")[:320]
        raise CopilotProviderError(
            f"Provider HTTP {exc.code}: {body}",
            status_code=502 if exc.code >= 500 else 400,
        ) from exc
    except urllib.error.URLError as exc:
        raise CopilotProviderError(
            f"Could not reach provider endpoint ({url}): {exc.reason}",
            status_code=502,
        ) from exc
    except TimeoutError as exc:
        raise CopilotProviderError(
            f"Provider request timed out after {int(timeout)}s.",
            status_code=504,
        ) from exc

    try:
        parsed = json.loads(raw)
    except ValueError as exc:
        raise CopilotProviderError("Provider returned non-JSON response.", status_code=502) from exc
    if not isinstance(parsed, dict):
        raise CopilotProviderError("Provider returned unexpected payload shape.", status_code=502)
    return parsed


def _parse_tool_arguments(raw_args: Any) -> dict[str, Any]:
    if isinstance(raw_args, dict):
        return raw_args
    if isinstance(raw_args, str):
        text = raw_args.strip()
        if not text:
            return {}
        try:
            decoded = json.loads(text)
            if isinstance(decoded, dict):
                return decoded
        except ValueError:
            return {}
    return {}


def complete_openai_compatible(
    *,
    base_url: str,
    api_key: str | None,
    model: str,
    system_prompt: str,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]],
    temperature: float,
    provider_id: str = "openai",
) -> NormalizedCompletion:
    endpoint = f"{validate_base_url(base_url)}/chat/completions"
    headers: dict[str, str] = {}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    if provider_id == "openrouter":
        headers["HTTP-Referer"] = "https://github.com/lo2cin4/lo2cin4bt"
        headers["X-Title"] = "lo2cin4bt Workbench"

    openai_messages: list[dict[str, Any]] = [{"role": "system", "content": system_prompt}, *messages]
    payload: dict[str, Any] = {
        "model": model,
        "messages": openai_messages,
        "temperature": temperature,
    }
    if tools:
        payload["tools"] = [
            {
                "type": "function",
                "function": {
                    "name": tool["name"],
                    "description": tool["description"],
                    "parameters": tool["inputSchema"],
                },
            }
            for tool in tools
        ]
        payload["tool_choice"] = "auto"

    data = _http_post_json(endpoint, payload, headers)
    choices = data.get("choices")
    if not isinstance(choices, list) or not choices:
        raise CopilotProviderError("Provider response missing choices.", status_code=502)
    message = choices[0].get("message")
    if not isinstance(message, dict):
        raise CopilotProviderError("Provider response missing message object.", status_code=502)

    content = message.get("content")
    text = content if isinstance(content, str) else ""
    raw_calls = message.get("tool_calls") or []
    tool_calls: list[NormalizedToolCall] = []
    if isinstance(raw_calls, list):
        for idx, item in enumerate(raw_calls):
            if not isinstance(item, dict):
                continue
            fn = item.get("function") or {}
            name = str(fn.get("name") or "").strip()
            if not name:
                continue
            call_id = str(item.get("id") or f"call_{idx}")
            tool_calls.append(
                NormalizedToolCall(
                    id=call_id,
                    name=name,
                    arguments=_parse_tool_arguments(fn.get("arguments")),
                )
            )
    return NormalizedCompletion(
        text=text.strip(),
        tool_calls=tuple(tool_calls),
        raw_assistant_message=message,
    )


def complete_anthropic(
    *,
    base_url: str,
    api_key: str | None,
    model: str,
    system_prompt: str,
    messages: list[dict[str, Any]],
    tools: list[dict[str, Any]],
    temperature: float,
) -> NormalizedCompletion:
    if not api_key:
        raise CopilotProviderError("Anthropic requires an API key.", status_code=400)
    clean_base = validate_base_url(base_url)
    endpoint = clean_base if clean_base.endswith("/v1/messages") else f"{clean_base}/v1/messages"
    headers = {
        "x-api-key": api_key,
        "anthropic-version": "2023-06-01",
    }
    payload: dict[str, Any] = {
        "model": model,
        "max_tokens": 2048,
        "system": system_prompt,
        "messages": messages,
        "temperature": temperature,
    }
    if tools:
        payload["tools"] = [
            {
                "name": tool["name"],
                "description": tool["description"],
                "input_schema": tool["inputSchema"],
            }
            for tool in tools
        ]

    data = _http_post_json(endpoint, payload, headers)
    blocks = data.get("content")
    if not isinstance(blocks, list):
        raise CopilotProviderError("Anthropic response missing content blocks.", status_code=502)

    text_parts: list[str] = []
    tool_calls: list[NormalizedToolCall] = []
    for idx, block in enumerate(blocks):
        if not isinstance(block, dict):
            continue
        btype = block.get("type")
        if btype == "text" and isinstance(block.get("text"), str):
            text_parts.append(block["text"])
        elif btype == "tool_use":
            name = str(block.get("name") or "").strip()
            if name:
                tool_calls.append(
                    NormalizedToolCall(
                        id=str(block.get("id") or f"toolu_{idx}"),
                        name=name,
                        arguments=_parse_tool_arguments(block.get("input")),
                    )
                )

    return NormalizedCompletion(
        text="\n".join(part for part in text_parts if part.strip()).strip(),
        tool_calls=tuple(tool_calls),
        raw_assistant_message={"role": "assistant", "content": blocks},
    )
