"""Unit and integration tests for the lo2cin4bt v2.4.0 MCP server and UI focus bridge."""

from __future__ import annotations

import io
import json
from pathlib import Path
from typing import Any, Dict, List

import pytest
from fastapi.testclient import TestClient

from app.api.app import create_app
from app.api.ui_focus import ALLOWED_UI_ROUTES, UiFocusHub, validate_ui_focus
from app.mcp.server import (
    Lo2cin4btMcpServer,
    TOOLS_SCHEMA,
    build_mcp_client_config,
)

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_mcp_initialize_ping_and_tools_list_over_stdio() -> None:
    server = Lo2cin4btMcpServer(base_url="http://127.0.0.1:2424", repo_root=REPO_ROOT)
    requests = "\n".join(
        [
            json.dumps({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2025-03-26"}}),
            json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"}),
            json.dumps({"jsonrpc": "2.0", "id": 2, "method": "ping"}),
            json.dumps({"jsonrpc": "2.0", "id": 3, "method": "tools/list"}),
        ]
    ) + "\n"
    out = io.StringIO()
    exit_code = server.serve_stdio(stdin=io.StringIO(requests), stdout=out)
    assert exit_code == 0
    responses = [json.loads(line) for line in out.getvalue().splitlines() if line.strip()]
    assert len(responses) == 3
    assert responses[0]["id"] == 1
    assert responses[0]["result"]["serverInfo"]["name"] == "lo2cin4bt"
    assert responses[1] == {"jsonrpc": "2.0", "id": 2, "result": {}}
    tool_names = [t["name"] for t in responses[2]["result"]["tools"]]
    assert tool_names == [t["name"] for t in TOOLS_SCHEMA]
    assert "lo2cin4bt_validate_config" in tool_names
    assert "lo2cin4bt_focus_app_view" in tool_names


def test_mcp_validate_config_passes_builtin_example_and_rejects_invalid_route() -> None:
    server = Lo2cin4btMcpServer(base_url="http://127.0.0.1:2424", repo_root=REPO_ROOT)
    example_rel = "backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"
    ok = server.handle_tool("lo2cin4bt_validate_config", {"config_path": example_rel})
    assert ok["valid"] is True
    assert ok["provider"] == "yfinance"
    assert "QQQ" in ok["symbols"]
    assert ok["request_hash"]

    raw = json.loads((REPO_ROOT / example_rel).read_text(encoding="utf-8"))
    raw["fill_model"]["actions"][0]["price"] = "midpoint"
    bad = server.handle_tool("lo2cin4bt_validate_config", {"config_json": raw})
    assert bad["valid"] is False
    assert bad["stage"] in {"strategy_run_config", "execution_capability_preflight"}


def test_ui_focus_validation_is_fail_closed() -> None:
    for route in ALLOWED_UI_ROUTES:
        validated = validate_ui_focus(route, {"runId": "20261207_abc"})
        assert validated["path"] == route
        assert validated["search"] == {"runId": "20261207_abc"}

    for bad_route in ["https://evil.example", "//evil.example", "/metrics/../admin", "/unknown", ""]:
        with pytest.raises(ValueError, match="Unsupported UI route"):
            validate_ui_focus(bad_route)

    with pytest.raises(ValueError, match="Unsupported search parameter"):
        validate_ui_focus("/metrics", {"redirect": "https://evil.example"})


def test_mcp_roundtrip_against_live_fastapi_testclient(tmp_path: Path) -> None:
    app = create_app(tmp_path, product_root=REPO_ROOT)
    with TestClient(app, base_url="http://127.0.0.1:2424") as client:
        def http_bridge(
            base_url: str,
            method: str,
            path: str,
            payload: Dict[str, Any] | None = None,
            timeout: float = 30.0,
        ) -> Dict[str, Any] | List[Any]:
            headers = {"Origin": base_url}
            resp = client.request(method, path, json=payload, headers=headers)
            resp.raise_for_status()
            return resp.json()

        server = Lo2cin4btMcpServer(
            base_url="http://127.0.0.1:2424",
            repo_root=REPO_ROOT,
            http_client=http_bridge,
        )

        health_resp = server.handle_jsonrpc(
            {"jsonrpc": "2.0", "id": 10, "method": "tools/call", "params": {"name": "lo2cin4bt_health", "arguments": {}}}
        )
        assert health_resp is not None
        assert health_resp["result"]["isError"] is False
        health_payload = json.loads(health_resp["result"]["content"][0]["text"])
        assert health_payload["health"]["status"] == "ok"

        configs = server.handle_tool("lo2cin4bt_list_configs", {"module": "all", "include_user": False})
        assert len(configs["autorunner"]) >= 11
        assert len(configs["wfa"]) >= 11

        focus = server.handle_tool(
            "lo2cin4bt_focus_app_view",
            {"path": "/compositions", "search": {"tab": "results", "runId": "demo_run"}, "reason": "Inspect result"},
        )
        assert focus["seq"] == 1
        assert focus["path"] == "/compositions"
        assert focus["search"] == {"tab": "results", "runId": "demo_run"}

        snap = client.get("/api/app/ui/focus").json()
        assert snap["seq"] == 1
        assert snap["latest"]["path"] == "/compositions"

        bad = client.post("/api/app/ui/focus", json={"path": "https://evil.example"}, headers={"Origin": "http://127.0.0.1:2424"})
        assert bad.status_code == 422

        response = client.post(
            "/api/app/ui/focus",
            json={"route": "/metrics", "search": {"run_id": "offline-run"}},
            headers={"Origin": "http://127.0.0.1:2424"},
        )
        assert response.status_code == 200
        assert response.json()["path"] == "/metrics"
        assert response.json()["search"] == {"runId": "offline-run"}


def test_build_mcp_client_config_and_hub_monotonic_seq() -> None:
    cfg = build_mcp_client_config(python_executable="python", repo_root=REPO_ROOT)
    entry = cfg["mcpServers"]["lo2cin4bt"]
    assert entry["command"] == "python"
    assert entry["args"] == ["-m", "app.mcp"]
    assert entry["env"]["LO2CIN4BT_BASE_URL"] == "http://127.0.0.1:2424"

    hub = UiFocusHub()
    first = hub.publish("/metrics", {"runId": "r1"})
    second = hub.publish("/wfa", {"runId": "r2"})
    assert first["seq"] == 1
    assert second["seq"] == 2
