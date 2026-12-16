# Backtest Config and Contracts

## User Entry Points

Curated release examples live under `backtester/contracts/strategy/examples/`.
Run Center reads them directly. Use the bundled files as references when
authoring a new config.

Workspace files are local working inputs:

- `workspace/datasets/` for local CSV / Parquet / research datasets
- `workspace/runs/` for local `strategy_run` backtest configs copied or generated during research
- `workspace/wfa/` for local `wfa_run` configs
- `workspace/indicators/custom/` for reusable JSON formula definitions
- `workspace/strategies/` for local strategy drafts and experiments

`workspace/` is user working state. Do not treat it as the curated release
example root.

Current app-managed outputs are generated under `outputs/app/`:

- `outputs/app/run_registry/`
- `outputs/app/run_snapshots/`
- `outputs/app/artifact_manifests/`
- `outputs/app/chart_payloads/`
- `outputs/app/ai_review/`

`outputs/` is runtime state and is intentionally ignored by Git. Recreate it by
running app jobs from Run Center or by executing the relevant verification
scripts. Old module-specific output roots are legacy implementation details, not
the public app contract. `records/` is no longer part of the active input/output
path.

## Pin a Yahoo daily stock cutoff

For a historical run, set `simulation.cash_quantity_capability.stock_price_basis_policy`
to the following object when restoring historical shares.

```json
{
  "schema_version": "stock_price_basis_authoring.v2",
  "provider_quote_basis": "provider_split_adjusted",
  "decision_basis": "provider_split_dividend_adjusted",
  "execution_transform": "restore_historical_share_units",
  "source_unit_policy": "split_adjusted_prices_dividends_volume_to_asof.v1",
  "derived_price_normalization": "simulation_price_grid_half_up.v1",
  "basis_asof_policy": "historical_cutoff",
  "basis_asof_date": "2026-12-11"
}
```

Both authoring versions accept the date policy. The v1 identity transform
still rejects splits. Use the v2 restoration contract for split-bearing data.
Apply the same basis to every instrument in the execution stream.

| Boundary | Meaning |
| --- | --- |
| `data.evaluation_window.score_end` | Last scoring date, inclusive. Without an explicit window use the day before the exclusive `data.end_date`. For a Friday cutoff of `2026-12-11`, the execution end is `2026-12-12` at midnight UTC. |
| `basis_asof_date` | Inclusive daily label through which the engine validates the source prices and actions used to restore share units. Required for `historical_cutoff`. Use a real `YYYY-MM-DD` date on or after the last scoring date. Future dates and unfinished sessions fail. |
| `retrieved_at_utc` | UTC time when the runner received the provider response. The seal preserves each acquisition time and the last response time across offline reuse. |

To keep the existing retrieval-time behavior, use
`"basis_asof_policy": "retrieval_time"` and omit `basis_asof_date`.
This requests a separate tail through acquisition. Unknown policies, ambiguous
date settings and a cutoff before scoring ends fail validation.

Historical mode makes one chart request per execution symbol from the required
history start, including any prior-close seed, through the day after the pinned
date (exclusive). Every required session must have open, high, low, close,
volume and adjusted close. A missing value stops the run before sealing with
the symbol, date, field names and half-open required range. The runner never
fills prices or shortens this range to a common first observation. Splits and
dividends must map to unique returned sessions. Bars after scoring through the
pin are validation-only evidence. A split there can affect earlier restored
prices, without creating a new trade or valuation date. Any extra dated rows
after the pin are excluded from the computation and remain in the hashed raw
response. The pin limits validation of today's provider data. It cannot
establish what Yahoo originally published on the historical date.

Inspect `tables.stock_basis_action_evidence.stock_price_basis_policy` in
the sealed `manifest.json`. Restoration produces `stock_price_basis_policy.v3`.
The policy records `basis_asof` and the raw response SHA-256 values in
`source_cache_units`. Its `basis_tail` records the mode, history start,
score end, execution and required exclusive ends, timezone, retrieval time,
engine version and SHA-256 of the embedded EngineRequest schema. Historical
`basis_tail.receipts` is empty because the source receipts cover the full
range. MDBv3 binds these fields and the logical hashes of the execution,
cash and stock-action tables. The committed run also hashes the physical files.

## Reuse sealed market data offline

In the active workspace, find a completed run's
`outputs/app/run_snapshots/<run_id>/market_data_bundle_ref.json`. Set
`data.sealed_bundle_reuse` in your `strategy_run` to an object with exactly
three fields. Use the run's ID for `source_run_id` and copy `bundle_id` and
`content_hash` from that file. The hash must match the 64 lowercase hex
digits after `mdbv3-sha256-`. Keep the original provider, ordered symbols,
calendar, execution bars and reference streams.

Run Center and `--research` use the same check for single backtests,
parameter matrices and WFA. For WFA, put the object in the referenced
strategy. Yahoo daily `end_date` stays exclusive and `--through` remains
optional. Requested dates and required history must fit the source window.
Use the original bounds for intraday data.
For pinned Yahoo data, keep the same basis policy and date. The reader verifies
the engine version and contract digest, source receipts and the original seal.
Changing the pin requires a new acquisition.

The engine checks the local commit, lineage, file hashes and MDBv3 seal.
It copies verified inputs into the new snapshot and records the three fields
in `data_lineage_manifest.json` under `transformations[0].details.sealed_bundle_reuse`.
Missing or incompatible data, including a benchmark needing a separate
download, stops the run. There is no network fallback.

## Single-asset cash signals at the next open

Use the `position_state` allocation with one long-only cash instrument,
`cash_quantity_execution.v3`, and `next_bar_open_proxy`. Both timeline actions
use `price: "open"` and `offset_bars: 1`. The entry action is `enter` and the
exit action is `exit`. Decisions use completed closes. These fields work with
daily execution sessions on exchange calendars with a gap before the next open.

| Field | Effect |
| --- | --- |
| `signals.conflict_policy` set to `"stateful"` | When flat, test only `signals.entry`. When invested, test only `signals.exit`. Omission preserves the existing simultaneous-signal rules, which reject unresolved overlaps. Omit `simultaneous_signal_policy` in stateful mode. |
| `fill_model.position_policy.min_hold_sessions` | A positive integer N makes the close of session N the first eligible exit decision. The actual entry fill session counts as 1. Earlier signals are discarded. |
| `allocation.target_exposure` | Replace `target_weight` with a number in (0, 1]. Each entry sizes from equity at the completed reference close using an exact ratio, then rounds down to the quantity increment. Cash affordability and execution costs still apply. At 0.999, $100,000 and a $100 reference price yield 999 whole shares before costs. |
| `signals.exit` set to `{"op":"position.hold_sessions","sessions":6}` | In stateful mode, schedule a sale at the open following the sixth held session. The duration must cover any declared minimum hold. |
| `fill_model.position_policy.on_entry_signal_while_holding` set to `"extend_hold"` | Only for a timed exit. A new entry trigger at a completed decision close restarts the duration from the next session, including on the expiry close. It submits no buy order. The default `ignore_new_signal` leaves the original expiry in place. |

For weekly signals, bind a derived decision stream to the daily execution
stream using `shared_rust`, step 1, unit `week`, alignment
`calendar_period_start`, and `omit` for empty and partial bars. Indicators
consume complete weekly bars. The official final session can fall on Thursday
when Friday is a holiday. A signal at that close can fill at the next trading
session's open. Timers still count daily sessions and may expire midweek.
Each validation window starts flat. Warm-up history never starts a timer.
The separate fixed expiry breakout schedule keeps its non-extending behavior.

## Daily portfolio weight accounts

For `calendar_event_portfolio` with `simulation.account.balance_mode` set to
`portfolio_weights_v1`, use `platform.workflow_id` of `single_backtest` or
`parameter_matrix`. Both workflows use the same explicit evaluation window,
costs and pinned daily inputs. A matrix replaces a schedule value with
`{"param_ref":"length"}` and declares its domain in `parameter_domains`, for
example `{"length":[5,10]}`. The supported fields are as follows.

| Schedule | Parameter fields |
| --- | --- |
| Monthly event window with restore | `rebalance.trigger.ordinal` |
| Inverse volatility | `allocation.lookback_sessions` |
| Fixed expiry breakout | `allocation.lookback_sessions`, `research_delay_bars`, `wait_bars`, `hold_bars` and numeric parameters used by the signal formula |
| Periodic allocation | `allocation.period` (`month` or `year`) |

Each candidate retains Full detail. Filter shared Parquet by the exact
`Backtest_id` in the candidate index. The snapshot's `allocation_decisions.json`
and optional `weight_receipts.json` contain a single record set for a single
run and a map keyed by candidate ID for a matrix. The committed
`weight_evidence.sqlite` index stores candidate parameters, validation hashes
and metrics in `candidates`, and ordered JSON decisions in `decisions` keyed
by candidate ID and zero-based ordinal.

A session-close holding is sparse. An inactive asset has no key in the
receipt's `target_weights` and a null in its nullable Float64 `Weight_<SYMBOL>`
column in `equity_curve`. An empty map means all cash. The allocation chart
displays an inactive holding as zero exposure. Numeric execution exposures,
contributions and explicit zero-weight exit orders retain their own meanings.
An unavailable decision has no target. Missing input prices still fail validation.
Signal-only symbols have no portfolio weight column.

Set `outputs.weight_receipts` to `{"version":1,"calendar_years":1}` to replay
calendar partitions of one to five years from prior close equity, cash and
holdings. Continuous position IDs are unique within the candidate. Restart
IDs are local to each segment, including restored positions. Use the segment's
`first_fill` and `fills` to scope them. Carrying a holding generates no fill.
Every daily receipt must equal the continuous ledger before publication.

### Formula breakout with fixed expiry

Use `allocation.method` of `fixed_expiry_breakout` with `portfolio_weights_v1`,
`cold_start`, `calendar.every_session` and one next-open
`set_target_weights` action. Leave `signals` and `selection` empty.
The default input is the close of `allocation.reference`. To use a formula,
define one [formula indicator](#formula-indicators) and set
`allocation.signal_field` to its name. This fragment uses the midpoint of
the reference open and close.

```json
{
  "computed_fields": [
    {"name": "midpoint", "type": "formula", "expression": "(open + close) / 2"}
  ],
  "allocation": {
    "method": "fixed_expiry_breakout",
    "version": 1,
    "reference": "BBB",
    "asset": "AAA",
    "signal_field": "midpoint",
    "lookback_sessions": 20,
    "research_delay_bars": 1,
    "wait_bars": 0,
    "hold_bars": 5
  }
}
```

After formula warm-up, `FirstBreakout` requires a value strictly above the
previous 20 values and no breakout on the preceding bar. With the settings
above, the decision arrives one bar after the observation. `FixedExpiry`
enters at the next open, holds for five bars including entry and exits at
the following open. A new breakout while waiting or invested leaves the
original expiry unchanged. Inspect `allocation_decisions.json` for the
signal, decision and execution dates.

Use the `csv` provider with SHA-256-pinned `data.daily_inputs`, `version` 1
and `availability` set to `research_assumption`. Declare a series for each
symbol and keep the same price basis and calendar throughout.

| Price basis | Reference | Target asset |
| --- | --- | --- |
| `raw` on `CRYPTO_24_7` | `index_candles` or `spot_klines` | `spot_klines` |
| `split_dividend_adjusted` | `adjusted_stock` or `simple_yield` | `adjusted_stock` or `simple_yield` |

The formula must use observed inputs on the reference series. Index candles
and yield proxies have no usable volume. An index can supply the signal only.

### ACT/360 yield proxy

The `simple_yield` series builds a synthetic price for periodic weights or
the adjusted breakout schedule above. Set `day_count` to `act_360` and
`missing` to `forward_fill`. The pinned source CSV must have two columns,
`observation_date` and the configured `field`. Supply annual rates as
percentages, for example `3.6` for 3.6%. Choose a positive `initial_level`
and a `history_start` early enough to cover the positive `lag_sessions`.

Rust uses the latest finite observation on or before the lagged sample
date. With no prior rate, the run fails. Each step multiplies the level by
`1 + rate_percent × calendar_days / 36000`. Weekends and holidays count
toward accrual. Check `yield_observations.json` for the source date, assumed
availability and accrued days. The CSV provides no publication proof.
The account's separate idle-cash interest policy has its own rate contract.

## Canonical Contract Roots

Backtest contract truth lives under `backtester/contracts/`:

- strategy run schema: `backtester/contracts/strategy/strategy-run.schema.json`
- WFA run schema: `backtester/contracts/strategy/wfa-run.schema.json`
- strategy examples: `backtester/contracts/strategy/examples/strategy-run-*.json`
- WFA examples: `backtester/contracts/strategy/examples/wfa-run-*.json`
- Strategy Building Block templates: `backtester/contracts/strategy_authoring/templates/`
- generated app registry mirror: `app/contracts/generated/op-registry-v1.json`

Consult the [operation registry](../app/contracts/generated/op-registry-v1.json)
alongside the [native compiler](../rust/lo2cin4bt_core/src/strategy_compiler/)
and [formula support](rust-fast-path-coverage.md#formula-indicator-dsl).
The desktop checks each submitted config before scheduling it.

## Current Runtime Truth

For new backtest runs, the supported public config is `schema_version:
"strategy_run"`.

The current public strategy sections are:

- `computed_fields` for calculated values such as SMA, RSI, MACD, z-score,
  percentile, Bollinger bands, ATR, momentum, and custom supported indicators
- `signals` for entry, exit, and target-weight signal rules
- `selection` for eligibility filters, ranking, and top-N selection
- `allocation` for portfolio weight rules
- `rebalance` for calendar, signal-change, and portfolio rebalance triggers
- `fill_model` for fill timing, price basis, transaction cost, slippage, and
  same-session accounting assumptions
- `risk` for exposure, position, and long/short boundaries
- `parameter_domains` for matrix and WFA parameter ranges
- `outputs` for requested artifacts

The legacy top-level aliases `features`, `indicators`, and `execution` are
read-side compatibility only. New examples and AI-authored configs should use
`computed_fields` and `fill_model`. Validators reject mixed canonical and legacy
sections so a config cannot silently combine two names for the same concept.

Runtime adapts the public config into internal engine inputs, runs through the
backtester or WFA runner, and writes app-readable artifacts under `outputs/app/`.
Internal artifact names such as `execution_plan.v1` may still appear in runtime
outputs; they are not user-editable config sections.

## Legacy Semantic Contract v2

The retired strategy-contract-v2 semantic surface is not present in the active
contract tree. Canonical strategy authoring uses `strategy-run.schema.json`.

Feature contract v1 remains useful for external, non-price inputs. Each item in
the typed external feature-contract `features[]` declares:

- a semantic field name, for example `feature.vix.close`
- a source type and URI
- a source column
- typed `bar_spec` / timezone / fill policy / lag
- optional `source.source_id` for multi-source auditability
- optional `calendar` / `staleness_max_bars` for contract-safe alignment metadata

Runtime materialization support:

- node_ir/native execution can materialize local feature-contract sources into
  the runtime dataframe
- current supported runtime join modes are `left` and `asof`
- current supported source file types are CSV / Excel / parquet
- `fill_policy`, `lag_bars`, and `asof_tolerance_bars` are applied during
  runtime materialization
- if a declared source file is absent but the needed source column already
  exists in the loaded base dataframe, runtime can fallback to the base dataframe
  column as a compatibility bridge

## Current Limitation

Some downstream compatibility fields still use old single-label wording:

- `selected_predictor`
- `Predictor_value`

Those fields are kept only to preserve existing consumer/output contracts. They
should be understood as compatibility labels, not as a limit on semantic strategy
inputs.

## Formula indicators

Use `type: "formula"` in a `computed_fields` entry. Supply an inline
`expression` or a `definition` name such as `dual_threshold`.
The [reusable example](../workspace/indicators/custom/dual_threshold.json)
contains an expression and numeric defaults. Strategy parameters and then
field parameters override definition defaults. Candidate bindings take
precedence during a sweep. See [syntax and validation](../Troubleshooting.md#formula-indicators).

Keep trading actions in `signals`, `selection`, `allocation`, `rebalance` and
`fill_model`. The evaluator computes the indicator values only.

## Migration Notes

- `docs/contracts/*` is no longer a truth source for active backtest contracts
- `backtester/contracts/strategy/examples/` is the curated public example root
- `workspace/` is the local user input root
- `outputs/` is the only supported runtime output root
- legacy config semantics are transition-only and blocked or normalized before
  runtime where possible


## Native benchmark account (opt-in)

Some bundled examples explicitly enable this account; it is not an automatic
assumption for every config. The normal app flow creates it after the primary
package when configured and supported. Saved-result recovery is a separate
operation and requires the necessary sealed sources.

Set `data.tradable_benchmark` to `{"kind":"buy_and_hold"}` for a supported
single-instrument native cash or perpetual run. For a fixed-weight cash portfolio,
provide explicit initial weights, for example:

```json
{"kind":"buy_and_hold","weights":{"VTI":0.30,"AVUV":0.10,"VXUS":0.20,"SGOL":0.20,"DBMF":0.20}}
```

This invests at the first legal opportunity in the formal scored period and then
holds; it does not repeat the primary's annual rebalancing. Native execution keeps
the saved fill timing, source seal, money/quantity precision, account terms,
fees, slippage, corporate actions, dividend tax and reinvestment policies.
`data.benchmark` remains a separate market-price reference.

Configure the benchmark in the strategy before running it. The
[native publisher](../rust/lo2cin4bt_core/src/desktop_runner/backtest/publication/benchmark.rs)
uses the declared benchmark policy and sealed data. Verify the actual
account report before claiming a saved benchmark exists.

Independent baseline and relation packages are immutable and outside the primary
managed root. Reuse requires the same source, formal period, execution/account
terms, declared holding weights and engine version. One primary result binds one
explicit baseline; changing its declaration or engine version is rejected rather
than silently replacing that relation. Account comparisons are read through
`/api/app/backtests/{run_id}/{candidate_id}/account-benchmark-report`; the old
`perpetual-benchmark-report` route remains an alias. All benchmark account metrics
come from the verified native report, not the market-price BAH fields.


### Explicit initial holding account benchmarks

For a new cash benchmark, declare e.g.
`{"kind":"buy_and_hold","weights":{"SPY":1},"execution_policy":"first_eligible_close.v1"}`
in `data.tradable_benchmark`. Perpetual accounts use
`first_eligible_open.v1`. Each creates one preknown static initial target and
then holds; the primary strategy's timer, exits, selection and ranking are not
copied. Cash uses the first formal close with a completed prior session, or
an existing `offset_bars=1` delay when sealed prehistory is absent. Perpetual
uses the first scored open with an adjacent completed reference/capacity bar,
or the next open after the first bar completes. The formal score window stays
unchanged. Zero source-universe weights are allowed. Costs, account leverage,
margin, financing, precision and corporate-action economics remain those of
the primary account. A 24x7 prior daily bar published exactly at the next open
can size a preknown static target executed strictly later at that day's close;
this does not authorize same-open execution or a same-session reference.

Existing saved `first_session_close.v1` accounts, including the QQQ holding
account, retain their strict original execution request, result and relation.
They are read without recompiling the current producer or requiring a new
engine signature. The removed, unsuccessful `first_session_open.v1` policy is
not an authoring alias.

The producer first uses the primary's sealed execution source. If the held
instrument is absent, it searches at most 100 existing committed same-provider
runs for complete execution and action evidence covering the formal period.
It never downloads benchmark data.

Each native account retains its own source ID/hash and execution request.
Cross-source statistics require the exact optional
`independently_sealed_accounts.v1` contract and one-for-one timestamp/session
alignment; no interpolation occurs. Comparable economics exclude strategy
actions, timer/exit scheduling, symbol identities and source evidence hashes,
while retaining fees, slippage, borrow/funding, settlement, margin, scales and
dividend/tax/reinvestment policy. Native source/action policy evidence is
validated independently per account. Existing declarations without an explicit
execution policy retain their original signatures and readers. Reports expose
actual benchmark holdings, execution policy and both source identities.

`first_eligible_open.v1` keeps the formal score window: a static target fills at the first scored open with an adjacent completed reference/capacity bar, or the next open after the first bar completes when no prehistory exists. It never uses the destination close or volume before publication.

`first_eligible_close.v1` uses the first scored close when sealed prior reference history exists; otherwise its static calendar target is delayed one session with `offset_bars=1`. The score window stays unchanged. Existing saved `first_session_close.v1` accounts retain their original request and relation.

For independently sealed cash accounts, the pair reader may normalize only nonfinancial initial-cash anchor labels to the verified first formal session after proving equal anchor time/cash/currency/scales and exact alignment of every financial NAV timestamp/session. The pair contract retains both original opening references and the normalization policy. Saved curves, native accounts, time and money atoms are unchanged; real NAV gaps still fail.

### Scheduled cross-sectional portfolios

Use `rotation_portfolio` with one daily decision/execution stream, a common
exchange calendar and completed-close decisions. The shared rank compiler
produces targets for the existing cash v4 or stock margin v5 matcher. Only
short-enabled margin accounts can request a short leg. Costs, risk controls,
share increments and gaps between the reference close and the opening fill
can change realized weights.

- Set `selection.rank_by` and optionally `eligible`. A missing score or
  unavailable eligibility never qualifies. `long_top_pct` and
  `short_bottom_pct` are fractions of the eligible population, with a
  combined maximum of one. Exact decimal counts use `rounding` of `floor`
  (default), `round` (half up) or `ceil`. Ties follow the declared universe
  index in ascending order and reverse with descending order. An explicit
  `tie_breaker` of `symbol` puts lexical symbol order first in either direction. Disjoint
  tails share capacity proportionally. Equal remainders leave a seat unused.
- For reference breakpoints replace the counts and rank order with
  `selection.reference_subset`. Supply either a daily `field` equal to 1
  for reference members or a fixed list of `symbols`. Supply `quantiles`
  and a one-based `long_bucket`, optionally a distinct `short_bucket`.
  Buckets run from lowest to highest. Each cut interpolates at zero-based
  position `(N_ref - 1) * q / quantiles`. Equality belongs to the lower
  bucket. An empty reference set produces flat targets. The same cuts
  classify every eligible name until the next scheduled decision.
- To combine two independent rankings use `top_n`, `equal_weight` and
  `selection.second_rank` with its own `rank_by`, `rank_order`, `top_n`
  and `share` in (0,1). Both use the same eligible names with two finite
  scores. The primary leg receives the remaining share. Overlaps add.
- Set `allocation.long_gross_exposure` for the long target and
  `short_gross_exposure` for the absolute short target. New sizing methods
  and dual ranks require `position_limit` at least as large as either leg.
  Omit it to use the gross risk limit. An empty leg stays in cash.

| `allocation.method` | Inputs and behavior |
| --- | --- |
| `market_cap` | Use `market_cap_field` for a declared per-asset field or `market_cap_fields` mapping symbols to sealed external feature IDs. Set nonnegative `lag_sessions` relative to the decision close. Missing and nonpositive caps are excluded before selection. Each leg normalizes separately. |
| `score_proportional` | Normalize positive selected ranking scores. |
| `capped_inverse_volatility` | Set `lookback_days` and `max_weight`. Use the aligned trailing simple returns through the decision close and redistribute excess iteratively among unsaturated assets. |
| `ledoit_wolf_max_sharpe` | Also declare `min_assets`, `min_observations`, `risk_free_field` (a shared annual fraction) and `annualization_days`. Divide the current fixing by that day count. Use scaled-identity shrinkage and a long-only capped tangency portfolio. |

The last two methods exclude zero-volatility assets. The optimizer falls
back to capped inverse volatility on insufficient inputs, degenerate risk
or excess return, or failure to certify the optimum. Fewer than two returns
or no usable assets leave the portfolio flat. Insufficient capacity raises
the cap to target divided by usable count. Inspect the cash rebalance audit
under `selection.sizing` for `fallback_reason`, `shrinkage`, `cap_relaxed` and
`cap_exception`. The rank accounting table stores `Decision_evidence`.

For these policies `rebalance.trigger.op` of `calendar.month_start` or
`calendar.quarter_start` targets the first official session open from the
preceding close. With no preceding decision, do not move the boundary to a
later session. Set `rebalance.force_rebalance_on_unchanged_membership` to
`true` for full restoration even with the same signed membership, or
`false` to skip unchanged membership. Omitting it keeps ordinary scheduled
rebalancing. A forced restore requires full adjustment.

Input identity and availability remain the caller's responsibility. A
declared symbol list does not establish historical membership. Supply a
point-in-time eligibility condition for delistings and a genuine market-cap
source. No prices, rates or capitalization values are backfilled.

### Point-in-time panels and Historical Universe Constituents

For daily ranks set `data.panel_pit` to an object with a repo-relative
`path` under `workspace/datasets/`, the lowercase `sha256` of the exact file
bytes and a nonempty `fields` map. For example, map `pit_earnings` to `eps`
and `pit_size` to `market_cap`. Use the aliases in `selection.rank_by`,
`selection.eligible`, computed inputs or `allocation.market_cap_field`.
`pit_active` is reserved for membership. The compiler freezes the verified
UTF-8 JSON in `data_requirements.panel_pit.source_json` for replay. The
request size therefore increases with the size of the panel.

The [panel file schema](../backtester/contracts/runtime/panel-pit-v1.schema.json)
requires `schema_version` equal to `panel_pit.v1` and a nonempty `rows` array.
Each row supplies a persistent `entity_id`, its current `symbol`, a
`metric_name`, finite numeric `value`, ISO date `period_end`, UTC
`first_known_at`, a string `revision_id` and Boolean `constituent_active`.
UTC instants end in `Z` and support up to nine fractional digits.

- Visibility begins at the later of `first_known_at` and optional
  `effective_at`. The official session close is inclusive. The optional
  `superseded_at` and the next visible revision are exclusive upper bounds.
  Revision IDs must be unique within each entity, metric and reporting
  period. The most recent visible period takes precedence over restatements
  of older periods. An expired value stays missing until replaced.
- Each visible row also declares the entity's membership and symbol as of
  that instant. Simultaneous declarations must agree. A known
  `delisted_at` removes the entity from that instant onward. Never change an
  older row's membership to encode a later removal. Publish a dated row.
  The ranker excludes inactive names even if another field has a finite
  score. Missing panel observations remain missing.
- Supply historical constituents and their price histories, including
  securities that left the universe. A ticker cannot identify two issuers
  on a single execution column. Panel eligibility cannot create missing
  execution prices, settlement proceeds or corporate actions. A complete
  source history remains the caller's responsibility.

### B3 regular cash equities

Use `XBSP`, `America/Sao_Paulo` and regular sessions. The versioned schedule
covers 2016 through 2026. It includes the closing auction, historical
daylight saving transitions, seasonal changes to the close and the late
Ash Wednesday open. After-market sessions and derivatives are outside its
scope. `PETR3` and `PETR3.SA` identify one listing. `PETR4` is a different
share class. The IBrX 100 comparison key is `IBXX`. Supply its dated
membership through the panel.

External references include [B3's trading calendar](https://www.b3.com.br/pt_br/noticias/calendario-de-negociacao-da-b3-confira-o-funcionamento-da-bolsa-em-2026.htm),
[the 2016 trading-hours notice](https://www.b3.com.br/pt_br/noticias/horarios-de-negociacao.htm),
[the 2020 exceptions](https://www.b3.com.br/pt_br/noticias/funcionamento-da-b3-8AE490C97215B74E0172959F18F11323.htm)
and [IANA's South America clock history](https://data.iana.org/time-zones/tzdb/southamerica).

### Independent event lots

Use `allocation_portfolio` with `allocation.method` equal to
`event_tranches`, a daily stock margin v5 account and `fill_model.price`
equal to `next_open`. The top-level `execution.overlapping_tranches` object
owns a positive integer `tranche_hold_sessions` and an `events` array.
Each event supplies a unique `tranche_id`, a declared `symbol`, positive
whole `shares`, `direction` of `long` or `short`, and UTC `available_at`
including the publication lag. Short trades require `risk.allow_short`.
Leave signals, selection, computed fields, rebalance and timeline actions
empty. Use zero borrow cost, no cash interest and no dividend reinvestment.

The first official open strictly after availability is session one. A
prior completed reference is required. A four-session lot exits at the
fourth close. Events whose entry is in prehistory stay outside the score
window. Lots maturing after the last session remain marked. Each order
uses the shared matcher. Crossing zero produces two physical segments,
each charged under the account's fee schedule. Insufficient capacity,
incomplete fills, margin breaches and corporate actions affecting open
lots fail the run. The account nets quantities. The rebalance audit retains
gross and net exposure and separate entry, exit, fee and net P&L evidence.

### Liquidity costs and gradual rebalancing

For daily cash v4 or stock margin v5 rank, fixed or event portfolios, set
both fixed slippage inputs to zero and disable dividend reinvestment.
Declare top-level `cost_model.liquidity_impact` with `lookback_sessions`
of at least two, positive `impact_coeff` and
`0 <= base_bps < cap_bps < 10000`. An order needs one more prior close
than the lookback. Use prehistory if needed. Missing, late or zero-volume
inputs fail the order. The current session contributes only the raw fill
quote when matching.

The engine takes mean close times volume over completed sessions for ADV
and the population standard deviation of daily split-adjusted simple
returns for sigma. For each physical order it uses the requested quantity
times the unimpacted execution price for notional. The adverse adjustment
is `min(cap_bps, base_bps + impact_coeff * sigma * sqrt(notional / ADV))`.
The matcher rounds to a billionth of a basis point and then to the adverse
price tick. The audit retains the inputs and the uncoupled fee schedule
continues to apply to actual fills.

For gradual scheduled allocation or ranking, set
`rebalance.partial_adjustment_rate` in (0, 1]. It replaces the pair
`adjustment_fraction` and `initial_entry` and applies on every scheduled
entry, including the first. The existing sizing engine blends from marked
holdings before rounding to the quantity increment. With a 0.5 rate, a
60/40 portfolio targeting 0/100 moves to 30/70 before rounding and costs.
