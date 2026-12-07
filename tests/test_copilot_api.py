"""Tests for M4 BYOK AI Copilot backend (2 universal adapters + OS secret store + tool loop)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.copilot import build_copilot_router
from app.copilot.providers import NormalizedCompletion, NormalizedToolCall
from app.copilot.secret_store import CopilotSecretStore, mask_api_key
from app.copilot.service import CopilotService

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_secret_store_protects_and_masks_keys_outside_repo(tmp_path: Path) -> None:
    store = CopilotSecretStore(config_dir=tmp_path)
    secret = "sk-test-super-secret-value-9876"
    store.set_api_key("openai", secret)

    assert store.get_api_key("openai") == secret
    assert mask_api_key(secret) == "sk-t…9876"

    # On Windows DPAPI encrypts the key so plaintext must not appear on disk.
    raw_disk = (tmp_path / "copilot-secrets.json").read_text(encoding="utf-8")
    assert secret not in raw_disk

    store.delete_api_key("openai")
    assert store.get_api_key("openai") is None


def test_copilot_config_api_never_exposes_raw_key_and_supports_ollama(tmp_path: Path) -> None:
    store = CopilotSecretStore(config_dir=tmp_path)
    svc = CopilotService(repo_root=REPO_ROOT, secret_store=store)
    app = FastAPI()
    app.include_router(build_copilot_router(repo_root=REPO_ROOT, copilot_service=svc))
    client = TestClient(app)

    put_resp = client.put(
        "/api/app/copilot/config",
        json={
            "provider_id": "openai",
            "model": "gpt-4.1-mini",
            "api_key": "sk-live-secret-123456",
        },
    )
    assert put_resp.status_code == 200
    body = put_resp.json()
    assert body["has_api_key"] is True
    assert body["api_key_preview"] == "sk-l…3456"
    assert "sk-live-secret-123456" not in put_resp.text

    # Switch to Ollama (local free, no key required)
    ollama_resp = client.put(
        "/api/app/copilot/config",
        json={
            "provider_id": "ollama",
            "model": "qwen2.5:14b",
        },
    )
    assert ollama_resp.status_code == 200
    assert ollama_resp.json()["requires_api_key"] is False
    assert ollama_resp.json()["base_url"] == "http://127.0.0.1:11434/v1"

    # Reject bad URL fail-closed
    bad_url = client.put(
        "/api/app/copilot/config",
        json={"provider_id": "custom", "base_url": "ftp://invalid.local", "model": "x"},
    )
    assert bad_url.status_code == 400


def test_copilot_openai_tool_loop_executes_local_mcp_tool(tmp_path: Path) -> None:
    store = CopilotSecretStore(config_dir=tmp_path)
    store.set_api_key("openai", "sk-mock-key-1111")

    calls: list[dict[str, Any]] = []

    def fake_openai(**kwargs: Any) -> NormalizedCompletion:
        calls.append(kwargs)
        if len(calls) == 1:
            return NormalizedCompletion(
                text="",
                tool_calls=(
                    NormalizedToolCall(
                        id="call_1",
                        name="lo2cin4bt_list_configs",
                        arguments={"module": "autorunner", "include_user": False},
                    ),
                ),
                raw_assistant_message={
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {
                                "name": "lo2cin4bt_list_configs",
                                "arguments": '{"module": "autorunner", "include_user": false}',
                            },
                        }
                    ],
                },
            )
        return NormalizedCompletion(
            text="找到內建 QQQ 範例策略設定，可以隨時執行回測。",
            tool_calls=(),
            raw_assistant_message={"role": "assistant", "content": "done"},
        )

    svc = CopilotService(
        repo_root=REPO_ROOT,
        secret_store=store,
        openai_completer=fake_openai,
    )
    result = svc.chat(
        messages=[{"role": "user", "content": "列出內建策略設定"}],
        active_route="/run-center",
    )
    assert "QQQ" in result["reply"]
    assert len(result["tool_events"]) == 1
    assert result["tool_events"][0]["tool"] == "lo2cin4bt_list_configs"
    assert result["tool_events"][0]["ok"] is True
    assert len(calls) == 2


def test_copilot_anthropic_tool_loop_and_connection_test(tmp_path: Path) -> None:
    store = CopilotSecretStore(config_dir=tmp_path)
    store.set_api_key("anthropic", "sk-ant-mock-9999")

    round_num = 0

    def fake_anthropic(**kwargs: Any) -> NormalizedCompletion:
        nonlocal round_num
        round_num += 1
        if kwargs.get("tools") == []:
            return NormalizedCompletion(
                text="OK",
                tool_calls=(),
                raw_assistant_message={"role": "assistant", "content": [{"type": "text", "text": "OK"}]},
            )
        if round_num == 2:
            return NormalizedCompletion(
                text="",
                tool_calls=(
                    NormalizedToolCall(
                        id="toolu_1",
                        name="lo2cin4bt_list_configs",
                        arguments={"module": "autorunner", "include_user": False},
                    ),
                ),
                raw_assistant_message={
                    "role": "assistant",
                    "content": [
                        {
                            "type": "tool_use",
                            "id": "toolu_1",
                            "name": "lo2cin4bt_list_configs",
                            "input": {"module": "autorunner", "include_user": False},
                        }
                    ],
                },
            )
        return NormalizedCompletion(
            text="Claude 已驗證設定清單。",
            tool_calls=(),
            raw_assistant_message={"role": "assistant", "content": [{"type": "text", "text": "done"}]},
        )

    svc = CopilotService(
        repo_root=REPO_ROOT,
        secret_store=store,
        anthropic_completer=fake_anthropic,
    )
    svc.update_config(provider_id="anthropic", model="claude-sonnet-4-20250514")

    probe = svc.test_connection()
    assert probe["ok"] is True
    assert probe["reply_preview"] == "OK"

    chat = svc.chat(messages=[{"role": "user", "content": "檢查設定"}])
    assert "Claude" in chat["reply"]
    assert len(chat["tool_events"]) == 1
    assert chat["tool_events"][0]["ok"] is True
