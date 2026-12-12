# Rust toolchain · Rust 工具鏈

The [toolchain file](../rust-toolchain.toml) pins Rust 1.96.0 with Clippy
and rustfmt. Install it through rustup and run Cargo from the repository root.

```powershell
rustup toolchain install 1.96.0 --profile minimal --component clippy,rustfmt
rustc --version
cargo --version
```

The Windows x64 desktop build uses MSVC and the Windows SDK. See
[building from source](INSTALL.md#building-from-source-path-b) for the
frontend prerequisites, dependency fetches and portable build.

## External build directories

[Cargo configuration](../.cargo/config.toml) defaults to the sibling
`../.cache/rust-target`. Set `CARGO_TARGET_DIR` explicitly for each crate
to keep the desktop and engine build products separate.

```powershell
$cache = Join-Path (Resolve-Path ..).Path '.cache'
$env:CARGO_TARGET_DIR = Join-Path $cache 'rust-target'
cargo check --manifest-path rust/lo2cin4bt_core/Cargo.toml --bin engine_service_cli --locked
$env:CARGO_TARGET_DIR = Join-Path $cache 'tauri-target'
cargo check --manifest-path desktop/src-tauri/Cargo.toml --locked
```

Use the [quality gates](QUALITY_GATES.md) for tests and linting. The
[packager](../scripts/build_windows_portable.ps1) selects the two release
directories itself. The desktop locates the sibling `engine_service_cli.exe`
in an extracted ZIP. `LO2CIN4BT_RUST_ENGINE_BIN` can explicitly select an
engine for development.

本專案固定使用 Rust 1.96.0。核心與桌面程式分別使用專案外的
`../.cache/rust-target` 及 `../.cache/tauri-target`。免安裝版直接執行同目錄的引擎，使用者毋須安裝 Rust。
