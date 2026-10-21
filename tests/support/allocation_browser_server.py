"""Allocation-only isolated server using the production API, FIFO and Rust."""

import argparse
import shutil
import threading
from pathlib import Path
import uvicorn
from app.api import create_app
from tests.support.allocation_fixture import prepare


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--dist", type=Path, required=True)
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()
    if args.port in {2424, 2425}:
        raise ValueError("Reserved user server ports")
    root = args.root.resolve()
    if root.exists():
        raise FileExistsError(root)
    prepare(root)
    shutil.copytree(args.dist, root / "plotter/web/dist")
    app = create_app(root)
    server = uvicorn.Server(
        uvicorn.Config(
            app,
            host="127.0.0.1",
            port=args.port,
            log_level="info",
            timeout_graceful_shutdown=5,
        )
    )
    stop = root / "stop-server"

    def watch():
        while not server.should_exit:
            if stop.exists():
                server.should_exit = True
                return
            threading.Event().wait(0.2)

    threading.Thread(target=watch, daemon=True).start()
    try:
        server.run()
    finally:
        from runtime_transport.rust_core_bridge import _close_engine_service

        _close_engine_service()


if __name__ == "__main__":
    main()
