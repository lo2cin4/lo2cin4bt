# Scripts

This directory contains commands for building, setting up, and operating
lo2cin4bt. For the downloaded desktop app, see
[Windows Portable ZIP](../docs/INSTALL.md#windows-portable-zip-path-a).

## Install And Health

- `setup.ps1`: Windows setup wrapper. Installs runtime dependencies, optionally
  dev and broker profiles, builds `plotter/web`, then runs `doctor.py`.
- `setup.sh`: macOS/Linux setup wrapper with the same behavior as `setup.ps1`.
- `doctor.py`: checks Python, Node/npm, Rust/Cargo, lockfiles, example folders,
  and built frontend assets.

Rust is pinned by `rust-toolchain.toml`. See the
[Rust toolchain guide](../docs/RUST_TOOLCHAIN.md).

## Windows Portable Build

[`build_windows_portable.ps1`](build_windows_portable.ps1) builds the React
frontend, `engine_service_cli.exe`, and the x64 Tauri desktop app with Rust
1.96.0. It runs the builds offline, so prepare the frontend dependencies and
Cargo caches first. See [the build prerequisites](../docs/INSTALL.md#building-the-windows-portable-zip-path-c).

From the repository root, run the packager with PowerShell.

```powershell
.\scripts\build_windows_portable.ps1
```

Use `-SkipBuild` to package the existing release executables and
`plotter/web/dist/`. The script stages `lo2cin4bt.exe`, its sibling
`engine_service_cli.exe`, the built frontend, app contracts, and bundled
strategy and WFA examples. It writes `lo2cin4bt-v2.4.0-windows-x64.zip` and
`lo2cin4bt-v2.4.0-windows-x64.zip.sha256` to `../.cache/release/`.

## Start And Operate

- `start_lo2cin4bt.ps1` starts the source-based browser app on port `2424`.
- `create_windows_shortcut.ps1` creates a Windows shortcut for the source launcher.
- `cleanup_app_run.py` removes one app-managed run and its related artifacts.
- `capture_screenshot_bundle.mjs` creates the screenshot bundle for the Python
  browser app. The portable desktop uses the
  [native Rust screenshot implementation](../desktop/src-tauri/src/screenshots/).
