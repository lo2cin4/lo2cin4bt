# First run for beginners

Use [the install guide](../../../docs/INSTALL.md) for v2.4.0. Most users need
only the Windows x64 portable ZIP. Use the source instructions for development.

## Windows desktop

1. Verify the release checksum and extract the entire ZIP to a writable folder.
2. Double-click `lo2cin4bt.exe` with `engine_service_cli.exe` beside it.
   The window uses WebView2. No development tools are needed.
3. Check `http://127.0.0.1:2424/api/app/health` for version `2.4.0`, status
   `ok` and runtime `rust`. Use the configured port if it differs.
4. Open Run Center → Built-in. Select the QQQ Daily SMA Cross example
   and run the backtest batch. It needs network access to Yahoo Finance.
5. Check the completed run in Metrics Overview. Select a candidate and
   inspect data coverage, drawdown, trades and costs. Check the matching
   `outputs/app/run_snapshots/<run_id>/` and saved evidence.

Empty custom folders are normal. Run Center reads 11 strategies and 11 WFA
wrappers from `backtester/contracts/strategy/examples/` directly. Use
`workspace/runs/` and `workspace/wfa/` for custom configurations only.
Give each custom WFA wrapper an explicit project-relative `strategy_run_path`.

## Source checkout

Follow [Path B](../../../docs/INSTALL.md#building-from-source-path-b) for
Rust 1.96.0, MSVC, Node.js and locked dependencies. Keep both Cargo targets
outside the checkout. Use the [portable verifier](../../../scripts/README.md#verify-the-portable-zip)
for a clean-directory test.

## First request

“Help me launch the portable desktop, run the bundled QQQ daily SMA example
and explain the result using its saved config and artifacts. Report any
missing data or failed verification.”

Consult [troubleshooting](../../../Troubleshooting.md) before changing settings.
Broker connections are only needed when reading data from the selected gateway.
