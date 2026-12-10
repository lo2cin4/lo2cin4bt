"""Tests for M4 BYOK AI Copilot backend (2 universal adapters + OS secret store + tool loop)."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.api.copilot import build_copilot_router
from app.copilot import secret_store
from app.copilot.providers import PROVIDER_PRESETS, NormalizedCompletion, NormalizedToolCall
from app.copilot.secret_store import CopilotSecretStore, mask_api_key
from app.copilot.service import CopilotService

REPO_ROOT = Path(__file__).resolve().parents[1]


def _client(service: CopilotService) -> TestClient:
    app = FastAPI()
    app.include_router(build_copilot_router(repo_root=REPO_ROOT, copilot_service=service))
    return TestClient(app)


@pytest.fixture
def key_store(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> CopilotSecretStore:
    if secret_store.sys.platform == "win32":
        import ctypes

        try:
            secret_store._dpapi_protect(b"disposable test data")
        except OSError:
            if ctypes.windll.kernel32.GetLastError() != 2:
                raise
            # Restricted Windows test accounts can lack a DPAPI profile.
            monkeypatch.setattr(secret_store, "sys", SimpleNamespace(platform="linux"))
    return CopilotSecretStore(config_dir=tmp_path)


@pytest.fixture
def mcp_config_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    def request(base_url, method, path, payload, timeout):
        assert (method, path) == ("GET", "/api/app/run-center/configs")
        return {"autorunner": [{"label": "QQQ", "value": "test.json", "catalog_kind": "builtin"}]}

    monkeypatch.setattr("app.mcp.server._default_http_request", request)


def test_secret_store_protects_and_masks_keys_outside_repo(key_store: CopilotSecretStore) -> None:
    store = key_store
    secret = "sk-test-super-secret-value-9876"
    store.set_api_key("openai", secret)

    assert store.get_api_key("openai") == secret
    assert mask_api_key(secret) == "sk-t…9876"

    # On Windows DPAPI encrypts the key so plaintext must not appear on disk.
    raw_disk = (store.config_dir / "copilot-secrets.json").read_text(encoding="utf-8")
    assert secret not in raw_disk

    store.delete_api_key("openai")
    assert store.get_api_key("openai") is None


def test_copilot_config_api_never_exposes_raw_key_and_supports_ollama(
    key_store: CopilotSecretStore,
) -> None:
    svc = CopilotService(repo_root=REPO_ROOT, secret_store=key_store)
    client = _client(svc)
    config_path = "/api/app/copilot/config"
    assert client.get(config_path).json()["model"] == ""

    put_resp = client.put(
        config_path,
        json={
            "provider_id": "openai",
            "api_key": "sk-live-secret-123456",
        },
    )
    assert put_resp.status_code == 200
    body = put_resp.json()
    assert body["has_api_key"] is True
    assert body["model"] == ""
    assert body["api_key_preview"] == "sk-l…3456"
    assert "sk-live-secret-123456" not in put_resp.text

    assert client.put(config_path, json={"provider_id": "openai", "model": "my-chat"}).json()[
        "model"
    ] == "my-chat"
    assert client.put(config_path, json={"provider_id": "openai"}).json()["model"] == "my-chat"
    ollama_resp = client.put(config_path, json={"provider_id": "ollama"})
    assert ollama_resp.status_code == 200
    assert ollama_resp.json()["requires_api_key"] is False
    assert ollama_resp.json()["base_url"] == "http://127.0.0.1:11434/v1"
    assert ollama_resp.json()["model"] == ""
    assert client.get(config_path).json()["model"] == ""

    # Reject bad URL fail-closed
    bad_url = client.put(
        config_path,
        json={"provider_id": "custom", "base_url": "ftp://invalid.local", "model": "x"},
    )
    assert bad_url.status_code == 400


def test_copilot_openai_tool_loop_executes_local_mcp_tool(
    key_store: CopilotSecretStore, mcp_config_catalog: None
) -> None:
    key_store.set_api_key("openai", "sk-mock-key-1111")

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
        secret_store=key_store,
        openai_completer=fake_openai,
    )
    svc.update_config(provider_id="openai", model="test-chat")
    result = svc.chat(
        messages=[{"role": "user", "content": "列出內建策略設定"}],
        active_route="/run-center",
    )
    assert "QQQ" in result["reply"]
    assert len(result["tool_events"]) == 1
    assert result["tool_events"][0]["tool"] == "lo2cin4bt_list_configs"
    assert result["tool_events"][0]["ok"] is True
    assert len(calls) == 2


def test_copilot_anthropic_tool_loop_and_connection_test(
    key_store: CopilotSecretStore, mcp_config_catalog: None
) -> None:
    key_store.set_api_key("anthropic", "sk-ant-mock-9999")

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
        secret_store=key_store,
        anthropic_completer=fake_anthropic,
    )
    svc.update_config(provider_id="anthropic", model="test-claude")

    probe = svc.test_connection()
    assert probe["ok"] is True
    assert probe["reply_preview"] == "OK"

    chat = svc.chat(messages=[{"role": "user", "content": "檢查設定"}])
    assert "Claude" in chat["reply"]
    assert len(chat["tool_events"]) == 1
    assert chat["tool_events"][0]["ok"] is True


def test_presets_have_no_model_ids() -> None:
    assert all(not preset.default_model and not preset.suggested_models for preset in PROVIDER_PRESETS)
    for path in ("app/copilot/providers.py", "desktop/src-tauri/src/copilot/contract.json"):
        source = (REPO_ROOT / path).read_text(encoding="utf-8")
        assert not any(
            stale_id in source
            for stale_id in ("gpt-4.1", "claude-sonnet-4-20250514", "gemini-2.5-flash")
        )


def test_models_without_a_key_do_not_contact_cloud_providers(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def unexpected(*args):
        pytest.fail("Model discovery attempted to reach a provider without a key")

    monkeypatch.setattr("app.copilot.service.discover_models", unexpected)
    client = _client(CopilotService(repo_root=REPO_ROOT, secret_store=CopilotSecretStore(tmp_path)))
    for preset in PROVIDER_PRESETS:
        if not preset.requires_api_key:
            continue
        response = client.post("/api/app/copilot/models", json={"provider_id": preset.id})
        assert response.status_code == 200
        assert response.json() == {
            "ok": False,
            "requires_key": True,
            "provider_id": preset.id,
            "models": [],
            "source": "unconfigured",
            "message": "Enter API key to detect available models.",
        }


def test_test_and_chat_reject_missing_model_before_networking(tmp_path: Path) -> None:
    def unexpected(**kwargs):
        pytest.fail("Completion attempted to reach a provider without a model")

    client = _client(CopilotService(
        repo_root=REPO_ROOT,
        secret_store=CopilotSecretStore(tmp_path),
        openai_completer=unexpected,
        anthropic_completer=unexpected,
    ))
    for provider in ("openai", "ollama"):
        updated = client.put("/api/app/copilot/config", json={"provider_id": provider, "model": " "})
        assert updated.status_code == 200
        assert updated.json()["model"] == ""
        for path, payload in (
            ("test", {}),
            ("chat", {"messages": [{"role": "user", "content": "Hello"}]}),
        ):
            response = client.post(f"/api/app/copilot/{path}", json=payload)
            assert response.status_code == 400
            assert response.json()["detail"] == "Please detect or enter a model ID first."
