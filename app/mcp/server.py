"""Zero-dependency JSON-RPC 2.0 stdio MCP server for lo2cin4bt.

Allows external AI applications (Claude Desktop, Claude Code, Cursor, Codex,
Antigravity) to validate strategy configs, launch backtests through the official
FIFO scheduler, inspect verified KPI metrics, and live-focus the open desktop
or web workbench without Computer Use.
"""

from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Callable, Dict, List, TextIO

from app.api.ui_focus import ALLOWED_SEARCH_KEYS, ALLOWED_UI_ROUTES, validate_ui_focus

MCP_PROTOCOL_VERSION = "2025-03-26"
SERVER_NAME = "lo2cin4bt"
SERVER_VERSION = "2.4.0-dev"
DEFAULT_BASE_URL = "http://127.0.0.1:2424"


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_http_request(
    base_url: str,
    method: str,
    path: str,
    payload: Dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> Dict[str, Any] | List[Any]:
    url = f"{base_url.rstrip('/')}{path}"
    headers = {
        "Accept": "application/json",
        "Origin": base_url.rstrip("/"),
    }
    data: bytes | None = None
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json; charset=utf-8"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            return json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"HTTP {exc.code} calling {method} {path}: {body}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(
            f"Unable to reach lo2cin4bt server at {base_url}. "
            "Start the lo2cin4bt app or `python main.py --no-browser` first."
        ) from exc


def _validate_strategy_config_locally(
    *,
    config_path: str | None = None,
    config_json: Dict[str, Any] | None = None,
    repo_root: Path | None = None,
) -> Dict[str, Any]:
    """Run canonical static validation + execution capability preflight without market data."""
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
        preflight_execution_capability,
    )
    from backtester.StrategyRunConfig_backtester import StrategyRunConfigError

    root = (repo_root or _repo_root()).resolve()
    if config_path and config_json is not None:
        raise ValueError("Provide either config_path or config_json, not both.")
    if not config_path and config_json is None:
        raise ValueError("Either config_path or config_json is required.")

    resolved_source: str | None = None
    if config_path:
        candidate = Path(config_path)
        if not candidate.is_absolute():
            candidate = (root / candidate).resolve()
        else:
            candidate = candidate.resolve()
        if not candidate.is_file():
            raise FileNotFoundError(f"Strategy config file not found: {candidate}")
        raw_config = json.loads(candidate.read_text(encoding="utf-8"))
        resolved_source = str(candidate)
    else:
        assert config_json is not None
        raw_config = config_json

    try:
        request = build_engine_request(raw_config)
    except (StrategyRunConfigError, ValueError) as exc:
        return {
            "valid": False,
            "stage": "strategy_run_config",
            "message": str(exc),
            "source": resolved_source,
        }
    try:
        capability = preflight_execution_capability(request)
    except ExecutionCapabilityPreflightError as exc:
        return {
            "valid": False,
            "stage": "execution_capability_preflight",
            "error_code": exc.code,
            "message": str(exc),
            "details": exc.details,
            "source": resolved_source,
        }

    return {
        "valid": True,
        "source": resolved_source,
        "strategy_id": request.get("strategy", {}).get("strategy_id"),
        "workflow_id": capability.workflow_id,
        "profile_id": capability.profile_id,
        "result_materialization": capability.result_materialization,
        "request_hash": request.get("request_hash"),
        "symbols": request.get("data_requirements", {}).get("symbols", []),
        "provider": request.get("data_requirements", {}).get("provider"),
    }


TOOLS_SCHEMA: List[Dict[str, Any]] = [
    {
        "name": "lo2cin4bt_health",
        "description": "Check whether the local lo2cin4bt engine/workbench server is running and healthy.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "lo2cin4bt_list_configs",
        "description": "List selectable built-in and user strategy/WFA configs available in Run Center.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "module": {
                    "type": "string",
                    "enum": ["all", "autorunner", "wfa"],
                    "default": "all",
                },
                "include_user": {"type": "boolean", "default": True},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "lo2cin4bt_validate_config",
        "description": (
            "Statically validate a strategy run JSON config (file path or inline object) "
            "through prepare_strategy_run, EngineRequest compilation, and ExecutionCapabilityPreflight "
            "without downloading market data or placing any orders."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "config_path": {
                    "type": "string",
                    "description": "Absolute or repo-relative path to a strategy JSON file.",
                },
                "config_json": {
                    "type": "object",
                    "description": "Inline strategy run JSON object.",
                },
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "lo2cin4bt_list_runs",
        "description": "List saved completed runs (backtests, WFA, or saved-strategy compositions).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "kind": {
                    "type": "string",
                    "enum": ["backtest", "wfa", "composition"],
                    "default": "backtest",
                },
                "limit": {"type": "integer", "minimum": 1, "maximum": 100, "default": 20},
            },
            "additionalProperties": False,
        },
    },
    {
        "name": "lo2cin4bt_get_run_summary",
        "description": (
            "Read verified summary KPIs and top ranked candidates for a completed backtest run "
            "(bounded response safe for LLM context)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "run_id": {"type": "string", "minLength": 1},
                "top_n": {"type": "integer", "minimum": 1, "maximum": 25, "default": 5},
            },
            "required": ["run_id"],
            "additionalProperties": False,
        },
    },
    {
        "name": "lo2cin4bt_run_backtest",
        "description": (
            "Submit one or more strategy or WFA config paths to the official local Run Center "
            "FIFO scheduler. Local research simulation only; never places live orders."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "module": {
                    "type": "string",
                    "enum": ["autorunner", "wfa"],
                    "default": "autorunner",
                },
                "config_paths": {
                    "type": "array",
                    "items": {"type": "string"},
                    "minItems": 1,
                    "maxItems": 20,
                },
                "wait": {
                    "type": "boolean",
                    "default": False,
                    "description": "Wait for the submitted batch to finish (up to timeout_seconds).",
                },
                "timeout_seconds": {
                    "type": "number",
                    "minimum": 1,
                    "maximum": 600,
                    "default": 120,
                },
                "focus_when_done": {
                    "type": "boolean",
                    "default": True,
                    "description": "When wait=true and a run completes, auto-navigate the open app to the result.",
                },
            },
            "required": ["config_paths"],
            "additionalProperties": False,
        },
    },
    {
        "name": "lo2cin4bt_focus_app_view",
        "description": (
            "Navigate the open lo2cin4bt desktop or browser app window directly to a verified "
            "internal route (e.g. /metrics/backtests, /metrics/parameter-matrix, /wfa, /compositions) "
            "without Computer Use."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "path": {
                    "type": "string",
                    "enum": sorted(ALLOWED_UI_ROUTES),
                },
                "search": {
                    "type": "object",
                    "description": f"Optional query params from {sorted(ALLOWED_SEARCH_KEYS)}.",
                    "additionalProperties": {"type": "string"},
                },
                "reason": {"type": "string"},
            },
            "required": ["path"],
            "additionalProperties": False,
        },
    },
]


class Lo2cin4btMcpServer:
    """Stateless JSON-RPC 2.0 MCP handler delegating all research execution to lo2cin4bt."""

    def __init__(
        self,
        *,
        base_url: str | None = None,
        repo_root: Path | None = None,
        http_client: Callable[..., Dict[str, Any] | List[Any]] | None = None,
    ) -> None:
        self.base_url = (
            base_url or os.environ.get("LO2CIN4BT_BASE_URL") or DEFAULT_BASE_URL
        ).rstrip("/")
        self.repo_root = (repo_root or _repo_root()).resolve()
        self._http = http_client or _default_http_request

    def _call_api(
        self,
        method: str,
        path: str,
        payload: Dict[str, Any] | None = None,
        timeout: float = 30.0,
    ) -> Dict[str, Any] | List[Any]:
        return self._http(self.base_url, method, path, payload, timeout)

    def handle_tool(self, name: str, arguments: Dict[str, Any] | None) -> Dict[str, Any]:
        args = arguments or {}
        if name == "lo2cin4bt_health":
            return {"base_url": self.base_url, "health": self._call_api("GET", "/api/app/health")}

        if name == "lo2cin4bt_list_configs":
            module = str(args.get("module", "all"))
            include_user = bool(args.get("include_user", True))
            raw = self._call_api("GET", "/api/app/run-center/configs")
            assert isinstance(raw, dict)
            out: Dict[str, List[Dict[str, Any]]] = {}
            keys = ["autorunner", "wfa"] if module == "all" else [module]
            for key in keys:
                items = raw.get(key, [])
                if not isinstance(items, list):
                    continue
                filtered = []
                for item in items:
                    is_builtin = bool(
                        item.get("catalog_kind") == "builtin"
                        or item.get("is_default") is True
                        or item.get("is_builtin") is True
                    )
                    if not include_user and not is_builtin:
                        continue
                    filtered.append(
                        {
                            "label": item.get("display_label") or item.get("label"),
                            "value": item.get("value"),
                            "is_builtin": is_builtin,
                        }
                    )
                out[key] = filtered
            return out

        if name == "lo2cin4bt_validate_config":
            return _validate_strategy_config_locally(
                config_path=args.get("config_path"),
                config_json=args.get("config_json"),
                repo_root=self.repo_root,
            )

        if name == "lo2cin4bt_list_runs":
            kind = str(args.get("kind", "backtest"))
            limit = max(1, min(int(args.get("limit", 20)), 100))
            if kind == "backtest":
                rows = self._call_api("GET", "/api/app/metrics/runs")
                assert isinstance(rows, list)
                return {
                    "kind": "backtest",
                    "total": len(rows),
                    "runs": [
                        {
                            "run_id": r.get("run_id"),
                            "display_label": r.get("display_label"),
                            "candidate_count": r.get("candidate_count"),
                            "created_at": r.get("created_at"),
                            "status": r.get("status"),
                        }
                        for r in rows[:limit]
                    ],
                }
            if kind == "wfa":
                rows = self._call_api("GET", "/api/app/wfa/runs")
                assert isinstance(rows, list)
                return {
                    "kind": "wfa",
                    "total": len(rows),
                    "runs": [
                        {
                            "run_id": r.get("run_id"),
                            "display_label": r.get("display_label"),
                            "created_at": r.get("created_at"),
                            "status": r.get("status"),
                        }
                        for r in rows[:limit]
                    ],
                }
            if kind == "composition":
                page_size = max(10, min(limit, 50))
                resp = self._call_api(
                    "GET",
                    f"/api/app/compositions/catalog?kind=compositions&page=1&page_size={page_size}",
                )
                assert isinstance(resp, dict)
                items = resp.get("items", []) if isinstance(resp.get("items"), list) else []
                return {"kind": "composition", "total": resp.get("total", len(items)), "runs": items[:limit]}
            raise ValueError(f"Unsupported run kind: {kind!r}")

        if name == "lo2cin4bt_get_run_summary":
            run_id = str(args.get("run_id", "")).strip()
            if not run_id:
                raise ValueError("run_id is required")
            top_n = max(1, min(int(args.get("top_n", 5)), 25))
            encoded = urllib.parse.quote(run_id, safe="")
            overview = self._call_api("GET", f"/api/app/metrics/{encoded}/overview")
            assert isinstance(overview, dict)
            candidates = overview.get("candidates")
            compact_candidates = []
            if isinstance(candidates, list):
                for item in candidates[:top_n]:
                    if not isinstance(item, dict):
                        continue
                    compact_candidates.append(
                        {
                            "backtest_id": item.get("backtest_id"),
                            "parameters": item.get("parameters"),
                            "metrics": item.get("metrics"),
                        }
                    )
            return {
                "run_id": run_id,
                "strategy_summary": overview.get("strategy_summary"),
                "candidate_count": len(candidates) if isinstance(candidates, list) else 0,
                "top_candidates": compact_candidates,
            }

        if name == "lo2cin4bt_run_backtest":
            module = str(args.get("module", "autorunner"))
            config_paths = args.get("config_paths")
            if not isinstance(config_paths, list) or not config_paths:
                raise ValueError("config_paths must be a non-empty list of paths")
            wait = bool(args.get("wait", False))
            timeout_seconds = float(args.get("timeout_seconds", 120.0))
            focus_when_done = bool(args.get("focus_when_done", True))
            batch = self._call_api(
                "POST",
                "/api/app/batches",
                {"module": module, "config_paths": [str(p) for p in config_paths]},
            )
            assert isinstance(batch, dict)
            batch_id = batch.get("batch_id")
            if not wait or not batch_id:
                return {"submitted": True, "batch": batch}
            deadline = time.monotonic() + max(1.0, min(timeout_seconds, 600.0))
            latest = batch
            encoded_batch = urllib.parse.quote(str(batch_id), safe="")
            while time.monotonic() < deadline:
                polled = self._call_api("GET", f"/api/app/batches/{encoded_batch}")
                assert isinstance(polled, dict)
                latest = polled
                status = str(latest.get("status", "")).lower()
                if status in {"completed", "failed", "canceled", "cancelled", "partial"}:
                    break
                time.sleep(0.75)
            focused = None
            if focus_when_done and str(latest.get("status", "")).lower() == "completed":
                jobs = latest.get("jobs") or []
                first_run_id = next(
                    (j.get("run_id") for j in jobs if isinstance(j, dict) and j.get("run_id")),
                    None,
                )
                if first_run_id:
                    target_route = "/wfa" if module == "wfa" else "/metrics"
                    focused = self._call_api(
                        "POST",
                        "/api/app/ui/focus",
                        {
                            "path": target_route,
                            "search": {"runId": str(first_run_id)},
                            "reason": f"MCP batch {batch_id} completed",
                        },
                    )
            return {"submitted": True, "batch": latest, "focused": focused}

        if name == "lo2cin4bt_focus_app_view":
            validated = validate_ui_focus(str(args.get("path", "")), args.get("search"))
            return self._call_api(
                "POST",
                "/api/app/ui/focus",
                {
                    "path": validated["path"],
                    "search": validated["search"],
                    "reason": str(args.get("reason", "")),
                },
            )  # type: ignore[return-value]

        raise KeyError(f"Unknown MCP tool: {name}")

    def handle_jsonrpc(self, request: Dict[str, Any]) -> Dict[str, Any] | None:
        """Process a single JSON-RPC 2.0 MCP message; return None for notifications."""
        req_id = request.get("id")
        method = request.get("method")
        params = request.get("params") or {}

        if method == "notifications/initialized" or (req_id is None and str(method).startswith("notifications/")):
            return None

        if method == "initialize":
            client_version = params.get("protocolVersion") if isinstance(params, dict) else None
            version = client_version if isinstance(client_version, str) and client_version else MCP_PROTOCOL_VERSION
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": version,
                    "capabilities": {"tools": {"listChanged": False}},
                    "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": TOOLS_SCHEMA}}

        if method == "tools/call":
            if not isinstance(params, dict) or not isinstance(params.get("name"), str):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "tools/call requires string parameter 'name'"},
                }
            tool_name = params["name"]
            tool_args = params.get("arguments")
            if tool_args is not None and not isinstance(tool_args, dict):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "tools/call 'arguments' must be an object"},
                }
            try:
                result = self.handle_tool(tool_name, tool_args)
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [
                            {
                                "type": "text",
                                "text": json.dumps(result, ensure_ascii=False, indent=2),
                            }
                        ],
                        "isError": False,
                    },
                }
            except KeyError as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": str(exc)},
                }
            except Exception as exc:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": str(exc)}],
                        "isError": True,
                    },
                }

        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }

    def serve_stdio(
        self,
        stdin: TextIO | None = None,
        stdout: TextIO | None = None,
    ) -> int:
        reader = stdin or sys.stdin
        writer = stdout or sys.stdout
        for raw_line in reader:
            line = raw_line.strip()
            if not line:
                continue
            try:
                message = json.loads(line)
            except json.JSONDecodeError as exc:
                err = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": f"Parse error: {exc}"},
                }
                writer.write(json.dumps(err, ensure_ascii=False) + "\n")
                writer.flush()
                continue
            if not isinstance(message, dict):
                continue
            response = self.handle_jsonrpc(message)
            if response is not None:
                writer.write(json.dumps(response, ensure_ascii=False) + "\n")
                writer.flush()
        return 0


def build_mcp_client_config(
    *,
    python_executable: str | None = None,
    repo_root: Path | None = None,
    base_url: str = DEFAULT_BASE_URL,
) -> Dict[str, Any]:
    """Return a standard mcpServers JSON snippet for Claude Desktop / Cursor / Antigravity."""
    root = (repo_root or _repo_root()).resolve()
    py = python_executable or sys.executable
    return {
        "mcpServers": {
            "lo2cin4bt": {
                "command": py,
                "args": ["-m", "app.mcp"],
                "cwd": str(root),
                "env": {"LO2CIN4BT_BASE_URL": base_url},
            }
        }
    }
