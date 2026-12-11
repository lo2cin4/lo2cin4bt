# Install And First Run

For lo2cin4bt v2.4.0, Windows x64 users can start with the portable ZIP. Use
the source checkout for the optional Python workflows, the macOS/Linux
browser app, or a Windows desktop build.

## Windows Portable ZIP (Path A)

1. Download `lo2cin4bt-v2.4.0-windows-x64.zip` from [GitHub Releases](https://github.com/lo2cin4/lo2cin4bt/releases).
   The ZIP is about 26 MiB and extracts to 88 files totaling about 64.4 MiB.
2. Extract the entire ZIP to a writable folder. Keep the files and folders
   together, including `engine_service_cli.exe` beside `lo2cin4bt.exe`.
3. Double-click **`lo2cin4bt.exe`**. In Run Center, open **Built-in**, select the
   QQQ Daily SMA Cross example, and click **Run Backtest Batch**.

The portable app needs no Python, uv, Node.js, Playwright, or Rust toolchain.
The window uses Microsoft Edge WebView2 Runtime, normally already present on
Windows 10/11. Rust drives the installed Microsoft Edge browser for one-click
report screenshots using the Chrome DevTools Protocol (CDP). Chrome is the
fallback when Edge is absent.

Run Center reads 11 strategy examples and 11 WFA wrappers directly from the
bundled `backtester/contracts/strategy/examples/` catalogue. Both sets execute
and publish natively in Rust. See [Troubleshooting](../Troubleshooting.md) for
portable startup, WebView2, or browser detection issues.

## Optional Python and Browser App (Path B)

Use a source checkout with Python 3.12 or newer and uv 0.13.6 for these workflows.

- Futu OpenD or IBKR read-only market-data adapters.
- Custom Python indicator plugins under `workspace/indicators/extensions/`.
- The `StatAnalyser` statistical analysis workflow.
- Custom WFA with Optuna or robust clustering.
- Python CLI, MCP, or developer testing.

From the repository root, sync the locked environment. For the broker SDKs,
add `--group brokers`.

```bash
uv sync --locked
```

The desktop starts the Python worker on demand when a request needs it. For
source-based use, keep the full checkout with its Python modules and `.venv`.

### Windows Browser App From Source

Install the [source host tools](#host-tools-policy), then run the existing
setup and launcher from the checkout.

```powershell
.\scripts\setup.ps1
uv run --locked --exact python main.py
```

### macOS / Linux Browser App From Source

Install the [source host tools](#host-tools-policy), then run the source setup
and launcher.

```bash
git clone https://github.com/lo2cin4/lo2cin4bt.git
cd lo2cin4bt
bash scripts/setup.sh
uv run --locked --exact python main.py
```

For either browser app launch, open `http://127.0.0.1:2424/` and select the
QQQ SMA example from **Built-in** in Run Center.

## Building the Windows Portable ZIP (Path C)

Build on Windows with Node.js 24 LTS, the repository-pinned Rust 1.96.0
toolchain, and the Windows MSVC x64 build tools. From the checkout, install
the frontend dependencies and populate both Cargo caches before invoking the
packager. The packaging script runs the frontend and Rust builds offline.

```powershell
npm.cmd --prefix plotter/web ci
cargo +1.96.0 fetch --locked --manifest-path rust/lo2cin4bt_core/Cargo.toml
cargo +1.96.0 fetch --locked --manifest-path desktop/src-tauri/Cargo.toml --target x86_64-pc-windows-msvc
.\scripts\build_windows_portable.ps1
```

The script builds the frontend, the Rust engine, and the Tauri desktop app.
It packages the app and its bundled assets as `lo2cin4bt-v2.4.0-windows-x64.zip`
and writes the companion `.zip.sha256` file under `../.cache/release/`.
Use `-SkipBuild` to package existing release binaries and frontend assets.
See the [scripts guide](../scripts/README.md) and [Rust toolchain guide](RUST_TOOLCHAIN.md).

## Host Tools Policy

For the source checkout, install Git, Python 3.12 or newer, uv 0.13.6,
Node.js 24 LTS, and Rust 1.96.0 through rustup for the browser app.
The frontend's minimum supported Node.js versions are 20.19.0 or 22.12.0.
The setup and doctor scripts detect the host tools.

Install host tools through their official installers or package managers and
make them available on `PATH`. If you prefer managed tool directories on
Windows, keep them outside the cloned repository, for example:

```text
C:\dev-tools\python
C:\dev-tools\nodejs
C:\dev-tools\rust
```

The setup and doctor scripts do not assume those example locations. They
resolve tools from `PATH`, repo-local `.tools/`, or these environment variables:

```text
LO2CIN4BT_NODE_HOME
NODE_HOME
LO2CIN4BT_RUST_HOME
RUST_HOME
CARGO_HOME
RUSTUP_HOME
```

An AI CLI/IDE assistant can install or update Node/Rust for the user, but it
should install them outside this repo and rerun
`uv run --locked --exact python scripts/doctor.py` after
setup. Local caches such as `.venv/`, `plotter/web/node_modules/`, and
`rust/**/target/` are rebuildable artifacts and are intentionally ignored by
Git. The default Rust target is the sibling `../.cache/rust-target`, unless
`CARGO_TARGET_DIR` overrides it; see [Rust toolchain](RUST_TOOLCHAIN.md).
Building the Rust core may require tens of GiB in addition to Python and frontend
dependencies. Keep the active executable, market data and saved results in mind
before removing any cache.

### Manual Browser App Install

For source setups that manage their own build steps, run the equivalent
dependency, frontend, and health commands.

```bash
uv sync --locked
cd plotter/web
npm ci
npm run build
cd ../..
uv run --locked --exact python scripts/doctor.py
uv run --locked --exact python main.py
```

## Dependency Profiles

- `pyproject.toml`: the only maintainer-edited Python dependency authority.
- `uv.lock`: the reproducible resolution for all supported dependency groups.
- `[project].dependencies`: runtime used by the local app.
- `[dependency-groups].dev`: test, lint, type-checking, and CI tools.
- `[dependency-groups].brokers`: optional FUTU / IBKR adapter packages. Sync
  this group only when using `provider=futu` or `provider=ibkr`.
- `plotter/web/package-lock.json`: JavaScript dependency lockfile for the
  React/Vite frontend.
- `plotter/web/package.json`: records the supported Node.js and npm engine
  range for the React/Vite frontend.
- `rust-toolchain.toml`: Rust toolchain pin for the local Rust core. See
  `docs/RUST_TOOLCHAIN.md`.

Maintainers update the single Python lock for the supported Python 3.12 target:

```bash
uv lock
uv lock --check
```

The setup scripts run `uv sync --locked` by default. For dev tools, run
`.\scripts\setup.ps1 -Dev` or `bash scripts/setup.sh --dev`. Broker packages are
not part of the first run. Only add `-Brokers` or `--brokers` for optional
market-data gateway experiments; this app does not place live orders.

The setup scripts also run `npm ci` and `npm run build` in `plotter/web` by
default. That downloads Node frontend dependencies from `package-lock.json` and
builds the local React app. The lockfile pins versions and integrity hashes, but
npm packages can still run install scripts. If you want to inspect Node
dependencies first, use `.\scripts\setup.ps1 -SkipFrontend` or
`bash scripts/setup.sh --skip-frontend`; the browser app will need a later
manual `npm ci && npm run build` before
`uv run --locked --exact python main.py` can show the frontend.

Run Center reads examples directly from `backtester/contracts/strategy/examples/`.
Save custom configs directly in `workspace/runs/` or `workspace/wfa/`. Set an
explicit repository-relative `strategy_run_path` in each custom WFA wrapper,
such as `workspace/runs/my-strategy.json`.

## Development Install

```bash
uv sync --locked --group dev
uv run --locked --exact --group dev python -m pytest -q
cargo test --manifest-path rust/lo2cin4bt_core/Cargo.toml --quiet
```

Optional FUTU / IBKR gateway packages:

```bash
uv sync --locked --group brokers
```

FUTU and IBKR also require local gateway applications, account login, API
permissions, and market-data entitlements. These are not solved by Python
dependencies alone. Account or gateway setup is allowed for read-only market
data, but do not enable live trading, enable order placement, move funds, change
positions, change account settings, or treat gateway setup as a release
requirement for local backtesting.

Futu's official market-data redemption page is available for users who need it.
[Open Futu's redemption page](https://redeem.futunn.com/redeem).

## AI Assistant Setup

Ask your AI CLI or IDE assistant to read these files first:

1. `AGENTS.md`
2. `README.md`
3. `README.en.md`
4. `skills/lo2cin4bt/SKILL.md`
5. `skills/lo2cin4bt/references/first-run.md`

Advanced references after the first run:

1. `docs/ai/AI_MANUAL_SKILL.md`
2. `workspace/README.md`

A good first prompt is:

```text
Use $lo2cin4bt. Read AGENTS.md, README.md, README.en.md,
skills/lo2cin4bt/SKILL.md, docs/ai/AI_MANUAL_SKILL.md,
agents/lo2cin4bt_PM.agent.md,
and skills/lo2cin4bt/references/first-run.md.
Select the built-in QQQ daily SMA example from the bundled contracts, run it locally,
and explain the output using only repo files and generated artifacts.
```

For the browser app, check the first run in this order.

- `http://127.0.0.1:2424/api/app/health` returns `{"status":"ok"}`.
- Run Center opens in the browser.
- One built-in Backtest run completes, or the agent reports the contract or data error.
- Metrics Overview shows at least one strategy table row.
- Local runtime output appears under `outputs/app/`.

## Advanced AI Assistant References

For deeper automation or maintenance work, ask the assistant to also read:

1. `docs/ai/AI_MANUAL_SKILL.md`
2. `workspace/README.md`

## Troubleshooting

For the portable app, use [Troubleshooting](../Troubleshooting.md). For the
source-based browser app, start with the environment check.

```bash
uv run --locked --exact python scripts/doctor.py
```

If the source checkout has no built frontend, build it.

```bash
cd plotter/web
npm ci
npm run build
```

If Python dependencies fail to install, verify that uv is exactly 0.13.6,
`.python-version` selects Python 3.12, and `uv lock --check` succeeds. For
more source troubleshooting, see the [repository troubleshooting reference](../skills/lo2cin4bt/references/troubleshooting.md).
