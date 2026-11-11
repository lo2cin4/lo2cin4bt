# Backtest Config and Contracts

## User Entry Points

Curated release examples live under `backtester/contracts/strategy/examples/`.
These files are the public examples that should be copied or adapted when a new
user, AI agent, README flow, or test needs a known-good config.

Workspace files are local working inputs:

- `workspace/datasets/` for local CSV / Parquet / research datasets
- `workspace/runs/` for local `strategy_run` backtest configs copied or generated during research
- `workspace/wfa/` for local `wfa_run` configs
- `workspace/indicators/extensions/` for custom indicator extension packages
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

## Canonical Contract Roots

Backtest contract truth lives under `backtester/contracts/`:

- strategy run schema: `backtester/contracts/strategy/strategy-run.schema.json`
- WFA run schema: `backtester/contracts/strategy/wfa-run.schema.json`
- strategy examples: `backtester/contracts/strategy/examples/strategy-run-*.json`
- WFA examples: `backtester/contracts/strategy/examples/wfa-run-*.json`
- Strategy Building Block templates: `backtester/contracts/strategy_authoring/templates/`
- generated app registry mirror: `app/contracts/generated/op-registry-v1.json`

The runtime registry source is `backtester/ops/registry.py`. Regenerate the app
mirror with `python -m backtester.ops.export` after registry changes.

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

## Indicator Extensions

Indicator extension manifests define indicator metadata and implementation
mapping.

They define:

- indicator family identity
- parameter metadata
- implementation binding
- extension package discovery under `workspace/indicators/extensions/*/manifest.json`
- optional input-contract metadata for multi-column indicators

Trading actions do not belong in indicator metadata. They belong in `signals`,
`selection`, `allocation`, `rebalance`, and `fill_model`.

Current extension direction:

- core indicators remain registry-backed through `backtester/ops/registry.py`
- user indicators live in workspace packages and can bind Python implementations
  through `artifact_path + entrypoint`
- multi-column custom indicators are supported through indicator params such as
  `primary_column` / `confirm_column`
- prefer custom indicators that emit calculated fields or confirmations; keep
  trading semantics in the strategy config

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

The normal app CONFIG flow publishes the primary package first, then calls the
same saved-account producer/cache used by the following product CLI. The CLI's
default is a dry-run; `--execute` runs only a missing benchmark account, never the
primary. It uses the run's sealed data and does not download provider data.

```text
python -m backtester.SavedBenchmark_backtester --run-id RUN --candidate-id CANDIDATE
python -m backtester.SavedBenchmark_backtester --run-id RUN --candidate-id CANDIDATE --execute
```

Use `--declaration` with the JSON above for an explicitly weighted portfolio.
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
It never downloads benchmark data. Saved CLI users can explicitly select an
existing source with `--source-run-id RUN`; normal CONFIG uses the same resolver
without machine-local run IDs in its declaration. `--declaration JSON` accepts
the same explicit policy. Dry-run is the CLI default.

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
