# Runtime Contracts

This folder holds contract-first runtime artifacts that sit between authoring
config and exported result bundles.

- [`pit-data-v1.schema.json`](pit-data-v1.schema.json)
  - `pit_data.v1` pins a research snapshot by SHA-256 and supplies one
    cleaning policy per series. The schema root describes the manifest.
    Its `#row` anchor describes a normalized series or panel row.
  - In [the Rust core](../../../rust/lo2cin4bt_core/src/pit_pipeline/mod.rs),
    call `read_pit_parquet` on a file or a flat directory of ZSTD files.
    Keep the returned `source_sha256()` with the manifest. On replay,
    `PitDataset::align` verifies that fingerprint and the series IDs before
    projecting each entity onto increasing UTC nanosecond decision times.
  - Keep the three nullable clock columns. By default a null release uses the receipt
    time or an explicit positive lag. Later receipt and availability times
    apply under this policy. A physical `visible_ts` column is optional and checked.
    For explicitly marked backfills with no release clock, `read_pit` supports
    a [modeled lag and audit record](../../../rust/lo2cin4bt_core/src/ml_alpha/README.md#seal-a-factor).
    Only final rows qualify. Within each visible observation period the
    greatest revision wins. A null revision withdraws that period's value.
  - `ffill_limit` counts UTC calendar days since the selected update became
    visible. `is_filled` marks carry, `is_missing` marks unavailable output,
    and `is_stale` marks expired carry. Disallowed consecutive zeros remain
    visible with `is_zero_anomaly` from the second observed zero. A cut
    blocks carry across the interval and starts a new streak history.
  - Fit `min_stationary_d` on a dense training slice only. Save its grid,
    weight threshold, ADF lag count, critical value and selected order.
    Apply the frozen order with `fracdiff_ffd` on the decision grid.
  - Feed completed bars for one symbol at a time to `BarBuilder`. Supply
    observed dollar turnover when available. `FlowBar::from_ohlcv` estimates
    it as close times volume. Preserve the builder across file boundaries.
    Only closed bars are eligible for event sampling.
- [`factor-table-v1.schema.json`](factor-table-v1.schema.json)
  - `factor_table.v1` is the research factor store. Each
    directory holds an atomic `factor_manifest.json` and immutable ZSTD
    Parquet partitions. The schema root describes the manifest and `#row`
    describes each decision, visibility timestamp and nullable value.
  - In [the Rust core](../../../rust/lo2cin4bt_core/src/factor_store/mod.rs),
    bind each input alias to a `pit_data.v1` series and optional entity.
    Choose `usd_net_liquidity` with explicit unit scales, `spread`, `ratio`
    or a causal `formula` such as `diff(vix3m - vix, 1)`. Pointwise values
    use the latest selection time across the required legs, including any
    withdrawal that restored an older vintage. Formulas and frozen FFD
    transforms use the decision clock. Zero denominators yield null.
  - Run `engine_service_cli seal-factor <spec.json> <out_dir>` with the
    [factor request](../../../rust/lo2cin4bt_core/src/ml_alpha/README.md#seal-a-factor).
    `seal_factor` requires at least two increasing UTC nanosecond decisions.
    It perturbs future inputs independently at a midpoint cutoff and checks
    the prefix bit for bit. `append_factor` takes a complete updated snapshot
    and only new decisions. It verifies prior vintages, probes the append
    boundary and adds a tail partition. For windowed or recursive formulas
    the core replays history to preserve the exact seed. Keep the original
    manifest bytes and relative filenames when relocating a store.
    `read_factor` checks hashes and counts. `replay_signal` reconstructs an
    exact historical decision from the pinned snapshot and saved policy.
- [`alpha-signal-v1.schema.json`](alpha-signal-v1.schema.json)
  - `alpha_signal.v1` pairs `signal_manifest.json` with a sibling ZSTD
    Parquet file. Move both together. The schema root describes provenance
    and `#row` describes each out-of-sample score and optional sized bet.
  - Run `engine_service_cli ml-alpha <research.json> <signal-directory>`
    from the repository root. The [research input and timing rules](../../../rust/lo2cin4bt_core/src/ml_alpha/README.md)
    cover verified factor stores, expanding folds, the one-shot holdout and
    the shared cash-weight timeline. Keep the study vault across runs.
  - `read_signal` verifies the manifest and exact Parquet bytes.
    `backtest_signal` also binds the price panel and admits only signals
    with `available_ts <= execution_open < horizon_end_ts`.
- `normalized-strategy-plan-v1.schema.json`
  - planner output contract shared by single backtest, matrix, and WFA flows
- `canonical-result-bundle-v1.schema.json`
  - compact bundle contract consumed by metrics/payload readers
- `engine-request-v2.schema.json`
  - the Rust request contract for backtests, matrices and WFA or rolling-validation windows
  - includes a stable request hash, explicit workflow/window, resolved
    parameters, simulation policy, output policy, and lineage
  - versioned contract for normalized market data transport
  - the DataLoader seals provider/file frames into this content-addressed
    Parquet bundle before the shared Rust runtime
  - contains one typed external execution stream, an explicit execution
    timeline, and concrete session windows
  - direct daily provider bars remain direct with `session_label` row keys;
    intraday bars use UTC `event_timestamp` row keys
  - requires exact OHLCV/timeline row alignment and has no frequency,
    compatibility-mapper, aggregation, or fallback path
- `position-decision-same-session-action-v1.schema.json`
  - the only same-session data-derived long/short/flat decision contract
  - maps one computed field through the strategy decision block before Rust
    schedules the official-open action and official-close flatten
- `bar-time-contract-v1.schema.json`
  - Phase 0 typed time-bar contract shared by the planned in-place
    `strategy_run`, EngineRequest, and MarketDataBundle cutover
  - separates stream role (`execution`/`decision`) from source lineage
    (`external`/`derived`) while requiring exactly one external execution stream
  - records UTC nanosecond availability ordering, session semantics, price
    policy, and shared-Rust-only derived lineage
  - requires an explicit final-partial policy: `omit` drops a final incomplete
    fixed bucket, while `emit` is legal only when the bucket reaches the
    declared session-window close and therefore becomes available at that
    close; it never exposes an in-progress bar
  - for example, an XNYS `1h` stream feeding a session stream uses `emit` so
    the final 30 minutes of regular and half-day sessions remain in the
    downstream session OHLCV and external-source lineage
- `provider-timeframe-capability-v1.schema.json`
  - fail-closed provider declaration for exact external timeframe, history,
    pagination, timestamp, calendar/session, price, corporate-action, and
    quality capabilities
  - explicitly forbids provider and frequency fallback

## Native market data

The new data path is deliberately split into two stages. First, each provider
or file type has one thin connector which only reads and batches its source.
Then one shared Rust ingress checks and seals the data. This keeps data reading
and data truth in separate responsibilities: a connector may report what the
source returned, but it cannot decide that a missing row, duplicate or late
timestamp is acceptable.

The shared ingress already has bounded batches, a 64 MiB live-memory budget,
typed source identity, content hashes, progress, cancellation and atomic
temporary-file cleanup. The Rust core handles CSV, Parquet, Yahoo Finance,
Binance, Coinbase, Futu OpenD and IBKR TWS / IB Gateway.

The production authority now accepts only MarketDataBundle v3. Public v2
schema/example files and the direct computed-target action were retired in
Phase 9; no compatibility map or silent execution fallback remains.

## 2.3.0 Phase 0 target contracts

The following contracts are frozen interfaces for the approved 2.3.0 phases.
Use the native compiler, preflight and Rust tests to verify current support.
A schema-valid example alone does not establish runtime support.

- `market-data-ingress-batch-v1.schema.json`
  - one discriminated Arrow `RecordBatch` boundary for both execution OHLCV
    bars and scalar reference rows, with source identity, progress and a
    cancellation checkpoint; it is not two loaders or two registries
  - the Phase 0 semantic oracle binds every reference batch source/feature,
    provider, connector, source metadata, full availability identity, source
    hash, row count and exact columns to one MDB reference stream and its fixed
    rows. Execution batches use the same oracle for their MDB stream identity,
    provider, connector, hash, row count and exact columns
  - the time range is based only on `event_timestamp` at microsecond resolution:
    `start` equals the earliest event and `end_exclusive` equals the latest event
    plus exactly one microsecond, so both boundaries can be recomputed from rows
  - each Arrow batch binds exactly one provider page or local-file chunk through
    a non-empty source-unit ID and a one-based ordinal. Batch `sequence` equals
    ordinal minus one and `pages_completed` equals that ordinal
  - `rows_completed` explicitly means rows completed in this batch, equals the
    batch `row_count`, and `through_timestamp` equals the latest row availability
- `market-data-bundle-v3.schema.json`
  - the atomic successor to v2, adding independent reference streams,
    concrete execution/reference calendar session-window tables, availability
    lineage, raw mapping evidence and a sealed-only policy
  - a run without external features has no reference row, mapping table or
    reference lineage; a run with features uses unique `feature_id` keys that
    match table, source hash, connector and availability lineage exactly
  - replay binds every raw reference row one-to-one to its `feature_id`, source
    row, concrete source session and session-close event; availability cannot
    precede the event
  - reference evidence is stored and hashed per `feature_id`; each feature
    table has its own rows, row count and lineage while all features still use
    the same scalar-reference Arrow ingress contract. Different features may
    legally reuse the same provider `source_row_id` because replay identity is
    the composite `(feature_id, source_row_id)`
  - every reference feature also has one hashed batch-header metadata record.
    Its source kind/provider/symbol, connector and complete availability
    identity must equal the reference stream and lineage exactly; provider-bar
    row symbols must equal that source symbol. This header is projected through
    the same `scalar_reference_rows` Arrow ingress and is not another loader,
    registry or fallback route
  - provider lags are parsed as exact ISO `PT...S` decimal durations, and every
    provider row must satisfy `available = event + declared lag`. Local-file
    `explicit_column` sources instead bind their declared timestamp columns and
    require `event <= available`; no fixed-lag equation is applied to local files
  - every eligible mapping binds the exact destination open and close on the
    same official session label plus one exact execution row selected by
    `execution_source_row_id`. The bundle records data eligibility and timing
    evidence only; strategy actions and position sizes belong to the Backtester
    decision and allocation blocks. A holiday no-carry mapping has a null
    destination, cutoff and execution identity
  - an execution table may contain multiple symbols in one session and multiple
    feature mappings may use the same execution row; execution `source_row_id`
    and calendar `session_label` remain unique within their own tables
  - mapping outcome is closed to `eligible` or
    `skip_destination_holiday_no_carry`; unknown values fail closed
  - the execution, reference, calendar and expected-mapping table hashes are all
    checked independently with exact row counts and exact column sets before
    cross-table semantic replay. A missing column or a declared column absent
    from every row both fail closed, including after a fixture is completely
    resealed
  - calendar map key, internal `calendar_id`, session-window table key and every
    session row `calendar_id` must agree. Execution and reference streams must
    resolve that calendar, bind its exact session-window table and use its exact
    timezone
  - `tests/fixtures/v230/cross-market-replay-v1.json` is a human-readable Phase
    0 expected-contract oracle. Phase 1 projects the same rows through
    `market_data_ingress_batch.v1` Arrow batches; the JSON oracle is never a
    product ingress route, runtime validator or fallback
- `provider-connector-authority-v1.schema.json`
  - exactly one executable connector for each provider/file source; aliases
    normalize identity only and migration is atomic
- `provider-cutover-preflight-v1.schema.json`
  - read-only report used before an atomic provider switch; it requires exact
    connector certification and resolved prerequisites, and records that no
    activation or fallback was performed
- `run-job-lifecycle-v1.schema.json`
  - a canceled job is terminal only after process exit, network stop, capacity
    release and temporary-artifact cleanup are proved in chronological order
    with non-empty ownership/event evidence
- `candidate-evaluation-v1.schema.json`
  - exact-decimal Matrix/WFA domains. The Phase 0 fixture described a
    summary-only first pass and exact-ID top-10 replay; current retention is
    account- and route-specific (see `docs/ai/AI_MANUAL_SKILL.md`).
  - range points are exactly `start + n * step`; an inclusive end that is not
    reachable on that start-relative grid is a contract error and is never
    silently truncated
  - canonical range scale is the maximum lexical scale of start, end and step,
    preserving offset grids such as `2.05, 2.15, 2.25`; the existing `2.0` to
    `5.0` by `0.1` domain still emits one decimal, so numeric inputs `2.0` and
    `2.00` form the same `2.0` suffix
  - normalized values retain the existing
    `base_strategy_id:workflow_id:parameter_suffix` identity
  - WFA `window_backtest_id` is a separate execution identity and can never
    replace or be used to guess the canonical `candidate_id`
- `external-feature-time-v1.schema.json`
  - explicit event/available time, independent calendar, strict pre-open
    eligibility, no carry, pre-scheduled close and non-circular validator replay
  - provider and local-file sources are conditionally bound to their legal
    availability models; `PT1S` is identified and displayed only as a fixture
    assumption, not a historical yfinance publication-time fact

The historical Phase 0 strict expected failures used dedicated `V230_GAP_*` codes and named failure
nodes. An unrelated `AssertionError`, `RuntimeError`, validation message or
failure node is not accepted as an expected Phase 0 gap.

The current timeframe contracts and MarketDataBundle v3 form one in-place
runtime contract. They do not activate a second runtime or accept two timeframe
syntaxes. See
`docs/architecture/multi-timeframe-contract-migration.zh-Hant.md`.

Supported strategy profiles compile into `EngineRequest.v2` and are validated
against the Rust contract fixtures. Derived decision bars
may only be produced by the shared Rust aggregation route; the DataLoader never
aggregates a direct daily or intraday execution stream.
