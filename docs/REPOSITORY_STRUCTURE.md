# Repository Structure Notes

This document clarifies the repo layout boundaries that are easiest to confuse
while preparing a public GitHub snapshot.

## Dependency Profiles

- `pyproject.toml` is the only maintainer-edited Python dependency authority.
- `uv.lock` is the reproducible resolution for runtime, development/CI, and
  optional FUTU/IBKR data-adapter groups.
- `.python-version` selects the supported Python 3.12 runtime.
- JavaScript dependencies are managed independently by
  `plotter/web/package-lock.json`.

Source installs use the locked Python and frontend dependency files.
The Windows x64 portable bundle contains the built frontend and Rust binaries.

## App Boundary

- [`desktop/src-tauri/`](../desktop/src-tauri/) is the v2.4.0 Windows desktop
  shell and native Rust gateway. The gateway handles Run Center scheduling,
  result reads, Benchmark Catalog and import, and AI Copilot.
- [`desktop/src-tauri/src/screenshots/`](../desktop/src-tauri/src/screenshots/)
  contains browser discovery and native CDP report capture.
- [`rust/lo2cin4bt_core/`](../rust/lo2cin4bt_core/) contains the shared engine.
  The portable build ships its `engine_service_cli.exe` alongside
  `lo2cin4bt.exe`. The core's
  [`desktop_runner/`](../rust/lo2cin4bt_core/src/desktop_runner/) handles
  native desktop backtest and WFA execution and publication.
- `main.py` starts the source-based browser app on `127.0.0.1:2424`.
  `app/api/` provides its FastAPI HTTP/WebSocket API and static frontend.
  `app/runtime/` provides Python orchestration and filesystem registries
  for the browser app and the desktop's optional worker.
- `plotter/` is the visualization namespace.
- `plotter/web/` is the shared React + Vite frontend source. Its generated
  `dist/` output is ignored by Git and included in the portable ZIP.
- [`backtester/contracts/strategy/examples/`](../backtester/contracts/strategy/examples/)
  is the bundled Run Center catalogue. Custom runnable configs live in
  `workspace/runs/` and `workspace/wfa/`.

See [Runtime Flow](runtime-flow.md) for the desktop startup and execution paths.

## Scripts Boundary

Use `scripts/` for public setup, build, and local operation commands.

Current scripts:

- `scripts/setup.ps1`
- `scripts/setup.sh`
- `scripts/doctor.py`
- [`scripts/build_windows_portable.ps1`](../scripts/build_windows_portable.ps1)
- `scripts/start_lo2cin4bt.ps1`
- `scripts/create_windows_shortcut.ps1`
- `scripts/cleanup_app_run.py`
- `scripts/capture_screenshot_bundle.mjs` for the Python browser app

See the [scripts guide](../scripts/README.md) for packaging options and outputs.

## Generated Artifacts

Keep runtime outputs and local installation products out of Git:

- `outputs/`
- `logs/`
- `plotter/web/dist/`
- `plotter/web/node_modules/`
- Python caches and test caches
- `verification/baseline_old/`, `verification/candidate_new/`, and
  `verification/results/` generated outputs
