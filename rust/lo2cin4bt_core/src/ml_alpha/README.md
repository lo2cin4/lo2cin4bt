# ML alpha research

From the checkout root, run the built engine with
`engine_service_cli.exe ml-alpha workspace/study.json workspace/signals/study`.
Use a fresh signal directory and keep the **same vault directory** for every
attempt in a study. Relative paths resolve from the working directory.
The command writes the [signal contract](../../../../backtester/contracts/runtime/alpha-signal-v1.schema.json)
and prints a JSON `Study` with training diagnostics, manifest, holdout receipt
and the shared Rust timeline's complete backtest and validation report.

In the desktop, open **Factor & ML Research** for the same engine workflow.
Choose a synthetic demo or paste the JSON below using paths under `workspace/`.
The desktop creates a new directory under `workspace/outputs/factor-research/`
for each submission. It publishes the index only after receiving the study,
matching the signal manifest and checking the validation report.

## Seal a factor

Run `engine_service_cli.exe seal-factor workspace/spec.json workspace/factors/rate`.
The command resolves `source_path` relative to the spec and accepts a CSV file,
a ZSTD Parquet file or a directory of ZSTD Parquet files. Supply the exact
increasing market close grid in UTC nanoseconds. The following two decisions
are enough to exercise the admission check.

```json
{
  "source_path": "datasets/rates.parquet",
  "decisions": [1735776000000000000, 1735862400000000000],
  "pit_policy": {
    "rate": {"ffill_limit": 1, "allow_zero_streak": true, "breakpoints": []}
  },
  "factor": {
    "factor_id": "rate", "version": "1", "clock": "CRYPTO_24_7", "unit": "points",
    "inputs": {"x": {"series_id": "rate"}},
    "expression_or_template": {"template": "formula", "expression": "x * 100"},
    "stationarity_params": {}
  }
}
```

Include every series in `pit_policy`. Optionally pin the snapshot with
`source_sha256`. The receipt reports the same `content_hash` as
`factor_manifest.json`. The store requires bit-identical past values when
future inputs are perturbed.

Use the [canonical columns](../../../../backtester/contracts/runtime/pit-data-v1.schema.json)
or `series`, `period` (YYYY-MM-DD or Date32), `tentative` (0 final, 1 excluded),
`revision`, `value_numeric` (preferred) or numeric `value`, `released_at`,
`first_seen_at`, `available_at` and `ingest_mode`. Use offset-aware RFC 3339
clocks in CSV and empty cells for nulls.

By default the latest source clock governs visibility. An optional top-level
`backfill_lag_days` models availability **only** for explicit `backfill` rows
with no release time. It replaces the ingestion clocks with the last nanosecond
of the UTC observation date plus that many calendar days. The manifest's
`backfill` object records the lag and the number of final input rows admitted
through the last decision, counting a carried vintage once. Use the same
reader options for replay and append. This assumption cannot establish actual
historical publication times or when revisions became known. Use a lag only
when the source's vintage history supports it.

## Input

Use [ResearchRequest](discovery.rs) as the wire format. The [two golden
tracks](../../tests/ml_alpha.rs) use the [same synthetic inputs](demo.rs)
as the offline desktop presets. For a CLI example, create a fresh directory
and run `engine_service_cli.exe ml-alpha --demo btc workspace/demo` with
`workspace/demo` as that directory. Substitute `etfs` for the four-asset example.
Both save a complete `research.json`, the sealed factors, signal and vault.

| Field | Value |
| --- | --- |
| `signal_id` | Nonempty research identifier |
| `market.calendar` | Static calendar ID such as `CRYPTO_24_7` or `XNYS` |
| `market.bars` | Object keyed by symbol. Each value is an ordered array of objects with `session` (YYYY-MM-DD), `open` and `close`. Supply every session for the same period across symbols. |
| `factors` | Same symbol keys. Each value is an ordered array of directories sealed by `factor_store::seal_factor` on that market's close grid. Use one PIT snapshot, the same factor IDs, definitions and column order across assets. |
| `model` | Regressor with `kind` equal to `ridge` and `l2`, `lasso` and `l1`, or `gbdt` and `objective` equal to `regression` |
| `meta` | Omit for score-only discovery. Otherwise specify `kind` equal to `logistic` with `l2`, or `gbdt` with `objective` equal to `binary`. See [tree options](models.rs) for defaults and seed. |
| `bet_steps` | Optional positive integer subdivisions of one unit of exposure when using meta-labels |
| `fold_policy` | Integer `warmup_bars`, `fold_bars`, `horizon_bars`, `embargo_bars` and `holdout_start_ts` (first reserved close in UTC nanoseconds). Keep each initial training block long enough for resolved labels and the embargo. |
| `trial_count` | Number of trials in the study, including unsuccessful trials |
| `vault_dir` | Persistent study directory for `holdout_seal.json` and `holdout_receipt.json` |
| `execution` | Positive `starting_equity`, nonnegative decimal `transaction_cost` and `slippage` per unit of turnover, and `allocation` set to `"long_bets"` or `{"top_positive": 2}` for up to two equally weighted positive scores |

## Timing and interpretation

- `missing_oos_feature_bars` counts symbol and decision pairs with one or more
  unavailable factors after warmup and before the unresolved horizon tail.
  These pairs supply no training sample or score. The sealed signal records
  their zero-based indices under `missing_feature_origins` and clears the
  symbol at the next open. A study with no executable predictions fails.
  `backtest.max_drawdown` uses session closes. `intraday_max_drawdown` is
  separate and can be unavailable on a daily grid.

- Factor diagnostics describe the initial training prefix only. For one
  symbol, IC uses blocks of up to ten decision origins. For panels, each
  session contributes a cross-section. HRP and VIF use aligned observations
  per symbol. Granger tests a one-period lag against close-to-close returns.
  Training
  uses gross next-open to horizon-close returns. Exclude every label whose
  end plus embargo reaches the next prediction block. Recompute uniqueness,
  scaling and filters inside the fit. At each decision the CLI assumes zero
  additional inference delay. The first primary OOS block supplies directions
  for the secondary fit. Meta success requires a strictly positive signed return.
  The signed bet is `side * (2 * meta_prob - 1)`, rounded if requested.
- The vault pins the market digest and first reserved decision. The final
  fit is frozen before committing the no-replace receipt. Failure after that
  point consumes the attempt. The guard prevents accidental reuse within
  that vault. Local hashes detect corruption and do not authenticate a
  producer or stop someone replacing the vault. Preserve the receipt and
  original manifest when auditing a study.
- Backtesting reopens the verified signal. Eligibility starts at the first
  subsequent session open at or after publication, including a shared
  midnight on the 24/7 clock. Rebalance at opens, keep only the latest
  unexpired decision per symbol, and exit remaining expiring positions at
  the forecast close. Cash execution ignores nonpositive bets and scales
  gross exposure above one down to one. The existing timeline charges the
  combined fee and slippage on actual filled turnover. The continuous result
  includes flat warmup, development OOS and the frozen holdout. It is not a
  standalone holdout performance estimate.
- `purged_kfold_splits` and `cpcv_splits` are symmetric research diagnostics.
  They can use later observations. For executable signals use the forward
  workflow above. Triple barriers inspect closes and omit censored origins.
  The CLI uses fixed horizons. Fit any upstream FFD parameters on training
  data only before sealing factors.
- For multiple testing, pass per-period excess returns to `psr` and `dsr`.
  Supply the variance of independent trial Sharpes on that same scale.
  `cscv_pbo` expects time rows, trial columns and an even number of equal
  blocks. `fdr_bh` returns adjusted values in input order. Undefined
  estimates return `None`. External method references include
  [The Deflated Sharpe Ratio](https://davidhbailey.com/dhbpapers/deflated-sharpe.pdf)
  and [The Probability of Backtest Overfitting](https://escholarship.org/uc/item/4w1110bb).

## Reading the report

`oos` measures primary predictions, including the development block that
seeds the meta fit. Development omits labels ending on or after the holdout
boundary. The held-out model stays frozen. The `importance` table averages
development folds with at least two resolved examples. MDI uses normalized
tree gains, MDA uses the loss of negative MSE after shuffling, and SFI uses
negative MSE from a single-feature refit. A linear model has no split gains.

`anti_overfitting` compares the primary model with its single-factor refits
on development data. Each date contributes the equally weighted average
of signed gross forward returns across symbols. PSR uses a zero hurdle.
DSR uses the larger of the declared and observed trial counts and estimates
Sharpe variance across these models. The models may be correlated and
horizons may overlap, so the independence assumption is approximate.
PBO uses the most recent four equal blocks of at least two sessions each.
FDR is the primary model's Benjamini–Hochberg adjusted one-sided p-value
across the observed comparisons. Missing estimates remain null.

Standalone CLI results stay local and do not create desktop study entries or place orders.
