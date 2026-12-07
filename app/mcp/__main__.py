"""CLI entry point for the lo2cin4bt stdio MCP server."""

from __future__ import annotations

import argparse
import json

from .server import DEFAULT_BASE_URL, Lo2cin4btMcpServer, build_mcp_client_config


def main() -> int:
    parser = argparse.ArgumentParser(description="lo2cin4bt local MCP server (stdio JSON-RPC 2.0)")
    parser.add_argument(
        "--base-url",
        default=DEFAULT_BASE_URL,
        help="Base URL of the running lo2cin4bt local server (default: http://127.0.0.1:2424)",
    )
    parser.add_argument(
        "--print-config",
        action="store_true",
        help="Print ready-to-paste MCP client JSON configuration and exit.",
    )
    args = parser.parse_args()
    if args.print_config:
        print(json.dumps(build_mcp_client_config(base_url=args.base_url), ensure_ascii=False, indent=2))
        return 0
    server = Lo2cin4btMcpServer(base_url=args.base_url)
    return server.serve_stdio()


if __name__ == "__main__":
    raise SystemExit(main())
