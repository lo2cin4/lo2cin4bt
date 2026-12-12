# dataloader

The [native Rust ingress](../rust/lo2cin4bt_core/src/desktop_runner/market_data_ingress.rs)
supports CSV, Parquet, Yahoo Finance, Binance, Coinbase, Futu OpenD and IBKR
TWS or IB Gateway. The [broker adapters](../docs/rust-fast-path-coverage.md#market-data)
use read-only TCP connections. The [archived contract specifications](contracts/binance-usdm-archived-contract-spec.v1.json)
remain instrument metadata.

## Data handoff

1. The one connector for a source performs only provider/API or file I/O.
2. It passes bounded Arrow batches to the shared Rust market-data kernel.
3. The shared Rust data kernel checks timestamps, ordering, duplicates, gaps,
   OHLCV values, source identity and content hashes.
4. Only a sealed, typed result may continue to the backtester.

Each connector batch has a fixed 8,192-row limit and the live transfer has a
shared 64 MiB memory budget. The separate atomic-seal metadata envelope may
describe up to 32,768 rows across execution, reference and session-window
records. This larger aggregate limit does not permit a connector batch to
exceed 8,192 rows. Progress and cancellation are reported at batch boundaries,
and an error or cancellation removes only the temporary data owned by that
run. There is no provider, frequency, parser or runtime fallback.

The handoff is the active production `MarketDataBundleV3` route. Execution and
raw reference descriptors are passed to one Rust atomic seal. Legacy MDBv2
artifacts and external-feature alignment outside the kernel are rejected; there is no
compatibility or result-changing fallback.

## Multi-asset boundary

Use one-symbol `strategy_run` configs for single-asset strategies.
Declare the required bar specification in the config. At runtime,
the provider adapter derives its exact provider value from the bound execution
stream `BarSpec`, and rejects unsupported combinations without aliases or
fallbacks.

## Exact Provider Window Contract

The capability contract describes what the adapter can request exactly. It is
not a promise that a local broker gateway, account permission, entitlement, or
instrument history is available.

| Provider | Certified native bars | Adapter history/window rule |
| --- | --- | --- |
| yfinance | 1d only | Intraday and higher direct periods are rejected. Missing rows, duplicate timestamps, and out-of-order timestamps fail the run; no provider or frequency fallback exists. |
| Binance Spot | 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 6h, 8h, 12h, 1d | Pages at 1,000 candles. Explicit end timestamps are treated as exclusive and provider responses are filtered to `[start, end)`. Binance may omit no-trade intervals; after the first real close, the Rust connector records those intervals as explicit zero-volume, unchanged-close bars. A window with no prior close still fails closed. Available history still begins at the symbol listing. |
| Coinbase Exchange | 1m, 5m, 15m, 1h, 6h, 1d | Pages at 300 candles. Each response is filtered to its requested half-open page window before duplicate validation because the provider may return boundary candles outside that window. |
| Futu OpenAPI | 1m, 5m, 15m, 30m, 1h, 1d | Pages at 1,000 candles. Requires a running OpenD gateway, API permission, and market-data entitlement. |
| IBKR | 1m, 5m, 15m, 30m, 1h, 1d | Historical requests use bar-size-dependent windows. Requires a running TWS/IB Gateway, API permission, and market-data entitlement. |

`unbounded` in a provider capability means “no additional adapter history
window cap after pagination.” It never means pre-listing data, guaranteed
broker entitlement, or guaranteed connectivity. Unsupported intervals and
unavailable windows fail; the loader does not change provider or frequency.

All certified providers apply one fail-closed quality gate after adapter
normalization. Missing OHLCV fields or values, duplicate timestamps,
out-of-order timestamps, and misaligned fields stop the run. Binance's
documented no-trade gaps are the one explicit exception: the Rust connector
materializes them as zero-volume, unchanged-close bars before the shared
quality gate. Other missing bars still stop the run.
Failures use `run_failure.v1`; Run Center and AI-readable output receive the
same `error_code`, provider, message, details, and corrective action.

## Provider Data Plus External Features

Strategy configs declare provider or local-file inputs through the closed
`external_feature_time.v1` contract. The loader collects raw, hash-bound
descriptors. Rust derives eligibility and aligns
the selected source evidence to the destination execution sessions during the
single MDBv3 seal. Missing, stale, after-cutoff, or closed-market evidence is
recorded according to the declared alignment and carry rules.

Use the bundled `external-feature-time-v1` examples and the KOSPI/SNDK strategy
example for the exact provider/local-file identity, availability, calendar,
cutoff, freshness, and no-carry fields. Signal thresholds and derived fields
remain in the strategy config; source files contain raw observations only.
