# Backtest Architecture

## Goal
Build an extensible backtest app around one unified strategy/config/execution contract. Single-asset and multi-asset strategies both compile into target weights and then use the same portfolio accounting boundary.

The runtime model is vector-hybrid:
- vector precompute for features, signals, calendar masks, eligibility, ranking, and target weights
- sequential accounting for execution state, holdings, cash, costs, turnover, contribution, and rebalance events

## Core Design
- The Rust/Tauri gateway under `desktop/src-tauri/` serves the TypeScript/React
  frontend compiled from `plotter/web/`. It manages the run queue and reads results.
- The Rust service accepts compiled requests, prepares native market data
  and publishes validated results. See the [runtime diagram](runtime-flow.md).
- `Strategy Run Config` is the normalized backtester entrypoint
- WFA references a strategy config and stores only windowing, optimizer, objective, and acceptance settings
- Engine routing is explicit through unified timeline/event-driven Rust and vectorized portfolio runtime plans.
- All strategies preserve the same downstream result contract: metrics overview, equity curve, trade or rebalance events, holdings, asset contribution, data quality, and run metadata

## Accounting Boundary
- Stateful exit timing is expressed as timeline `actions[]` with
  `offset_bars`; re-entry timer behavior is controlled by
  `fill_model.position_policy.on_entry_signal_while_holding`.
- `offset_bars: 0` is reserved for actions that are fully known before the
  session, including calendar events and scheduled static rebalances. Targets
  derived from the current bar must use next-bar execution through
  `offset_bars: 1` or `signal_close_for_next_bar`; the support checker rejects
  same-bar data-dependent execution before the Rust engine starts.
- Portfolio accounting is always sequential, even when feature and target-weight construction is vectorized
- Single asset is treated internally as a one-asset portfolio, while the UI may still render single-asset trade charts

## Semantic Strategy Direction
- Strategy authoring uses explicit `strategy_run` sections: `signals`,
  `selection`, `allocation`, `rebalance`, `fill_model`, and `risk`.
- Legacy `condition_pairs` is migration-only compatibility path
- Parameter exploration is handled by `parameter_domains`
- Feature inputs are field-based, not predictor-slot-based
- Multiple semantic fields can already be combined in one strategy (`A AND B AND C`)
- `selected_predictor` remains only as a downstream compatibility label and should not be treated as the semantic design center

## Contract Placement Policy
- Backtest contracts live under `backtester/contracts` as single source of truth
- `docs/contracts` keeps migration index only
- Unified run schema: `backtester/contracts/strategy/strategy-run.schema.json`
- Unified WFA schema: `backtester/contracts/strategy/wfa-run.schema.json`
- [Native compiler and planner](../rust/lo2cin4bt_core/src/strategy_compiler/)

## Feature Input Direction
- Feature contract v1 already supports multiple declared fields and multiple source URIs
- This is the base for future multi-factor / multi-predictor / cross-dataset strategy logic
- Future contract evolution should extend feature binding clarity without reintroducing preset strategy composition

## Native runtime in v2.4.0

- The [Rust preflight checks](../rust/lo2cin4bt_core/src/preflight/) and
  [gateway compiler](../desktop/src-tauri/src/strategy_compiler.rs) reject
  unsupported inputs. See [native coverage](rust-fast-path-coverage.md).
- The [Rust route classifier](../rust/lo2cin4bt_core/src/runtime_route.rs)
  selects one execution route for each admitted request. Unsupported or
  ambiguous shapes fail before simulation.
- **MarketDataBundle v3 (`MDBv3`)**: All providers and file connectors emit Arrow batches into the Rust market-data kernel (`market_data_kernel/`) for bounded-memory quality validation, availability-time checks, calendar/session binding, and atomic sealing.
- **Discrete-Atom Account Models & Shared Trade Ledger**: Beyond target-weight accounting (`accounting.rs`), Rust now supports integer-atom Cash Spot / Whole-Share & Stock Margin (`cash_quantity.rs`, `cash_execution_matcher.rs`, `stock_margin.rs`, `cash_quantity_execution.v4`/`v5`), USDT Perpetual Futures (`perpetual_account.rs`, `perpetual_execution_journal.rs`), and the 4-table shared asset trade ledger (`trade_ledger/`: `asset_trade_ledger`, `asset_fill_ledger`, `asset_ledger_summary`, `asset_pnl_ledger`).
- **Strategy Composition Research Mode**: `rust/lo2cin4bt_core/src/composition/` and `composition_files/` support initial-only and periodic NAV-sleeve rebalancing over committed backtest candidates without re-simulating joint fills (served via `/compositions`).
