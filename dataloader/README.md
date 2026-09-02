# dataloader

`dataloader` is now a non-interactive market data boundary. New runtime code
must not call the retired prompt-driven loader wrappers.

## Active Entry Points

- `market_data_loader.py`
  - Main multi-asset loader used by app runtime, backtester payloads, and
    portfolio/WFA paths.
  - Supports provider specs such as `yfinance`, `binance`, `coinbase`, `futu`,
    `ibkr`, file-backed wide frames, and provider data joined with local
    external features.
- `futu_loader.py` / `ibkr_loader.py`
  - Broker data adapters used only through `MultiAssetMarketDataLoader`.

Return calculations are owned by the shared Rust core. Python loaders do not
calculate or fall back to a second return implementation.

## 2.3.0 Data Handoff

The 2.3.0 upgrade adds one shared handoff for provider and file data:

1. The one connector for a source performs only provider/API or file I/O.
2. It sends small, bounded Arrow batches instead of building a second full
   history in Python.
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
artifacts and Python-side external-feature alignment are rejected; there is no
compatibility or result-changing fallback.

## Retired Legacy Files

These prompt-driven / wrapper modules have been removed:

- `base_loader.py`
- `validator_loader.py`
- `file_loader.py`
- `yfinance_loader.py`
- `binance_loader.py`
- `coinbase_loader.py`

Use `MultiAssetMarketDataLoader` for current strategy configs. Single-asset
strategies are represented as one-symbol `strategy_run` configs and are loaded
by the unified runner through the same market-data boundary.

## Multi-Asset Boundary

Provider requests are compiled from an EngineRequest with
`market_data_spec_from_requirements`. Do not author a loader interval directly:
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
| Futu OpenAPI | 1m, 5m, 15m, 30m, 1h, 1d | Pages at 1,000 candles. Requires the optional package, a running OpenD gateway, API permission, and market-data entitlement. |
| IBKR | 1m, 5m, 15m, 30m, 1h, 1d | Current adapter makes one bounded request and rejects wider spans up front. Requires the optional package, a running TWS/IB Gateway, API permission, and market-data entitlement. |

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
descriptors and calls `load_bundle(...)`; Rust derives eligibility and aligns
the selected source evidence to the destination execution sessions during the
single MDBv3 seal. Missing, stale, after-cutoff, or closed-market evidence is
stored as ineligible and is never copied, forward-filled, or carried by Python.

Use the bundled `external-feature-time-v1` examples and the KOSPI/SNDK strategy
example for the exact provider/local-file identity, availability, calendar,
cutoff, freshness, and no-carry fields. Signal thresholds and derived fields
remain in the strategy config; source files contain raw observations only.
