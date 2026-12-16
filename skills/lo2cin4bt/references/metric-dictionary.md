# Metric And Field Dictionary

All fields are local research diagnostics. They are not investment advice.

Annualized metrics first use the canonical Rust
`session_close_projection`: every accepted equity stream is reduced to the last
accepted row in each typed session. They then use the run config's
`metricstracker.time_unit` and `metricstracker.risk_free_rate`. If the config
omits them, runtime defaults are `252` sessions/year for traditional exchanges,
`365` for crypto, and `0.04` for the annual risk-free rate. The generated
`Annualization` contract records the basis, projection policy, periods per year,
and annual risk-free rate; consumers must not infer them from bar frequency.

## Core Performance Metrics

The strategy-composition research core uses the same NAV performance
formulas but declares a separate, coarsest-period UTC observation grid. It must
not silently borrow a component's 252/365 session annualization. Its unconverted
return-index mode is not an FX-converted capital portfolio. Cross-strategy win
rate pools verified closed-asset-trade counts; missing ledgers, NAV intervals,
and undefined constant-return correlations must not be replaced with zero or
reported as complete observations. See `rust/lo2cin4bt_core/src/composition/README.md`.

**Strategy Correlation Matrix** (`correlation_matrix` in
`GET /api/app/compositions/{run_id}`). Check `overlap_return_count` first.
Short overlap makes estimates noisy. A `null` coefficient means zero variance
or insufficient observations and must stay undefined.

- `pearson` measures linear co-movement of aligned UTC daily returns.
  `spearman` uses their ranks. A weaker rank correlation can flag outlier days.
  The mean and extremes use only defined off-diagonal Pearson return pairs.
- `drawdown` correlates daily drawdown levels using Pearson, excluding the
  initial peak. High values can reveal shared stress despite low return correlation.
- `diversification_ratio` = `(Σ w_i σ_i) / σ_p`. Above 1, fixed target weights
  reduce daily volatility relative to the weighted average of individual
  volatilities. At 1 there is no reduction.
- `effective_strategy_count` = `1 / Σ w_i^2`. A value below the strategy count
  signals unequal target weights. It does not measure independence.

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `total_return` | ratio | Ending equity return over the tested period. | Not annualized. |
| `cagr` | ratio/year | Annualized compound growth rate. | Can look high on short histories. |
| `sharpe` | ratio | Return per unit total volatility. | Sensitive to frequency and low-variance artifacts. |
| `sortino` | ratio | Return per unit downside volatility. | Not comparable if downside samples are scarce. |
| `calmar` | ratio | CAGR divided by absolute max drawdown. | Can be unstable when drawdown is tiny. |
| `max_drawdown` | ratio | Worst peak-to-trough equity loss. | Negative values indicate loss depth. |
| `intraday_max_drawdown` | ratio | Worst peak-to-trough loss across the complete execution-bar equity path for an intraday run. | It supplements session-close `max_drawdown`; CAGR, Sharpe, Sortino, Calmar, and headline returns remain session-close based. Daily runs report it as not applicable. |
| `average_drawdown` | ratio | Average drawdown while below peak. | Does not show duration by itself. |
| `recovery_factor` | ratio | Total return divided by absolute max drawdown. | Inflated if drawdown is understated. |
| `std` | ratio | Return volatility for the source period. | Check sampling frequency. |
| `annualized_std` | ratio/year | Annualized volatility. | Depends on annualization assumption. |
| `downside_risk` | ratio | Downside deviation. | Only downside samples count. |
| `annualized_downside_risk` | ratio/year | Annualized downside deviation. | Depends on sample size. |
| `information_ratio` | ratio | Excess return per unit tracking error. | Requires compatible benchmark. |
| `alpha` | ratio | Regression-style excess component versus benchmark. | Not meaningful with wrong benchmark. |
| `beta` | ratio | Sensitivity versus benchmark. | Not meaningful with wrong benchmark. |
| `excess_return` | ratio | Strategy total return minus benchmark total return. | Only valid when benchmark is comparable. |
| `final_equity` | currency/index | Ending equity value. | Starting equity is usually normalized around 100. |
| `Projected_session_count` | count | Canonical typed sessions used by performance metrics. | Raw intraday row count is intentionally different. |
| `Projected_return_interval_count` | count | True session-to-session return intervals (`sessions - 1`). | The seed equity row is not a return sample. |

## Trade And Exposure Metrics

### 共用資產帳本的新計量口徑

`asset_position_ledger.v1` 記錄權重模擬器中的資產持倉週期，一個方向從零持倉
至實際平倉算一筆；部分減倉不另算完整交易，反手拆成平舊倉及開新倉。
這不是券商或 FIFO 逐批帳本，也不是 `portfolio_value_intervals`。

| 欄位 | 單位 | 解釋與限制 |
| --- | --- | --- |
| `Entry_notional` | 來源 NAV 金額 | 該資產週期所有開倉／加倉的成交本金，不代表股數或價格 |
| `Gross_pnl` | 來源 NAV 金額 | 引擎實際分配至該週期的資產盈虧，未減交易／借貸費 |
| `Trade_cost` / `Borrow_cost` | 來源 NAV 金額 | 分配至該週期的交易／借貸費；不能重複收費 |
| `Net_pnl` | 來源 NAV 金額 | 資產盈虧減上述費用 |
| `Net_return` | 比率 | `Net_pnl / Entry_notional`，不是時間加權報酬或 CAGR |
| `Closed_count` / `Open_count` | 筆 | 已平倉／尚未平倉的資產週期數 |
| `Fill_count` | 筆 | 真正有成交比例的模擬訂單數，不等於完整交易筆數 |
| `Win_count` | 筆 | 淨盈虧大於零的已平倉週期，零報酬仍計入勝率分母 |
| `Closed_net_pnl` | 來源 NAV 金額 | 已平倉週期淨盈虧總和 |
| `Open_cycle_net_pnl` | 來源 NAV 金額 | 未結束週期的累計淨盈虧，可包含部分減倉，不能全部稱為未實現盈虧 |

跨策略合併勝率按已核對且完整落在共同時間範圍內的 `Σ盈利筆數 / Σ已平倉筆數`。
來源金額不可跨幣別直接相加；組合金額獲利因子需要額外的子帳戶資金歸屬。
原詳細頁是否使用此帳本需看輸出明示的 basis，不能僅憑引擎版本推定。

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `trade_count` | count | Count of trade events or closed trades depending on run type. | Portfolio strategies may count rebalances/legs differently from single-asset trades. |
| `win_rate` | ratio | Share of closed trade/leg outcomes with positive return. | Requires reconstructed or recorded closed outcomes. |
| `profit_factor` | ratio | Gross profit divided by absolute gross loss. | Undefined when no losses exist. |
| `avg_trade_return` | ratio | Average closed trade/leg return. | Not a portfolio CAGR substitute. |
| `max_consecutive_losses` | count | Longest losing streak in closed outcomes. | Requires trade outcomes. |
| `exposure_time` | ratio | Share of period with market exposure. | 1.0 does not mean 100% long-only; check gross/short exposure. |
| `max_holding_period_ratio` | ratio | Longest holding period divided by total period. | High values can mean buy-and-hold-like behavior. |

## Benchmark Metrics

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `bah_total_return` | ratio | Benchmark/buy-and-hold total return. | Benchmark symbol/provider must match intent. |
| `bah_cagr` | ratio/year | Benchmark annualized return. | Not the same as strategy CAGR. |
| `bah_std` | ratio | Benchmark return volatility for the source period. | Check benchmark sampling frequency. |
| `bah_annualized_std` | ratio/year | Annualized benchmark volatility. | Depends on the same annualization assumption as the strategy. |
| `bah_downside_risk` | ratio | Benchmark downside deviation. | Only downside benchmark samples count. |
| `bah_annualized_downside_risk` | ratio/year | Annualized benchmark downside deviation. | Depends on frequency and downside sample size. |
| `bah_sharpe` | ratio | Benchmark Sharpe. | Same frequency caveats apply. |
| `bah_sortino` | ratio | Benchmark downside-risk-adjusted return. | Unstable when downside samples are scarce. |
| `bah_calmar` | ratio | Benchmark Calmar. | Compare with same date range. |
| `bah_max_drawdown` | ratio | Benchmark max drawdown. | Different symbols can have very different drawdowns. |
| `bah_average_drawdown` | ratio | Average benchmark drawdown while below peak. | Does not show drawdown duration. |
| `bah_recovery_factor` | ratio | Benchmark total return divided by absolute max drawdown. | Inflated if benchmark drawdown is understated. |
| `benchmark_correlation` | ratio | Correlation between strategy and benchmark returns. | Needs overlapping dates. |
| `benchmark_label` | text | Human label for benchmark. | `QQQ Buy & Hold` and `SPY Benchmark` are different baselines. |

## Portfolio And Accounting Fields

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `rebalance_count` | count | Rebalance events recorded in portfolio summary. | Scheduled and active counts may differ. |
| `active_rebalance_count` | count | Rebalances that actually changed holdings. | Zero can be valid for static policies. |
| `scheduled_rebalances` | count | Scheduled checkpoints. | Not every checkpoint changes positions. |
| `avg_holdings` | count | Mean `Selected_count` over complete execution observations, including cash observations; legacy sources use declared holdings/weights. | Does not show weights; not an average of only rebalance rows. |
| `avg_gross_exposure` | ratio | Average absolute exposure. | Short exposure can raise gross exposure. |
| `avg_cash_weight` | ratio | Average uninvested cash weight. | Cash may appear around event transitions. |
| `avg_turnover` | ratio | Average turnover on active rebalance events. | High turnover implies more cost sensitivity. |
| `turnover` | ratio | Portfolio weight changed at a row/event. | Not a return metric. |
| `cost_drag` | ratio | Equity drag from configured costs. | Missing means not generated, not zero. |
| `trade_cost_drag` | ratio | Trade-level cost impact where available. | Requires cost artifacts. |
| `Target_weight` | ratio | Desired asset weight after rebalance. | Target is not always filled position after constraints. |
| `Before_weight` | ratio | Weight before rebalance/trade. | Helps explain turnover. |
| `Trade_delta` | ratio | Change in target/position weight. | Positive/negative depends on action. |
| `Selected` | boolean | Asset passed selection for that checkpoint. | Selected is not always bought if allocation/risk blocks it. |
| `Eligible` | boolean | Asset passed eligibility filter. | Ineligible assets can still appear for audit. |
| `Rank` | ordinal | Cross-asset rank for selection. | Lower rank may mean better depending on config; inspect selection rule. |
| `return_contribution` | ratio | Asset contribution to portfolio return. | Contributions may not sum exactly because of cash/cost/residual. |
| `risk_gate_event_count` | count | Number of risk gate events. | Disabled gates should show zero/none, not hidden risk. |

## Parameter Matrix Fields

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `semantic_combo` | object | Human-meaningful parameter set. | Use this instead of opaque ids. |
| `robust_score` | score | Ranking score from configured robustness logic. | Formula depends on ranking config. |
| `local_plateau_score` | score | Whether neighbors have similar performance. | Not a standalone profit metric. |
| `cluster_id` | id | Cluster of similar candidates. | Clusters help stability, not OOS proof. |
| `cluster_size` | count | Number of candidates in cluster. | Large cluster can still be poor. |
| `accepted_candidate_count` | count | Candidates passing pre-review gates. | Not a live-trading approval. |
| `parameter_importance` | score | Relative importance recorded by a historical search. | Only valid for that search/run. |

## WFA Fields

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `window_id` | id | Rolling IS/OOS window number. | Window IDs are not calendar months. |
| `train_start_date`, `train_end_date` | date | IS training/search period. | Must not include OOS evidence. |
| `test_start_date`, `test_end_date` | date | OOS validation period. | OOS is the key robustness evidence. |
| `is_sharpe`, `is_calmar` | ratio | In-sample ranking metrics. | Good IS can still fail OOS. |
| `oos_sharpe`, `oos_calmar`, `oos_total_return` | ratio | Out-of-sample selected policy metrics. | Use selected optimum rows only for verdicts. |
| `oos_profit_factor`, `oos_win_rate`, `oos_max_drawdown` | ratio | OOS trade/risk diagnostics. | May be unavailable for some portfolio artifacts. |
| `oos_is_ratio` | ratio | OOS performance relative to IS. | Very high/low can indicate instability or regime shift. |
| `candidate_count` | count | Candidates evaluated or available for a window. | Diagnostics are not official selected rows. |
| `selected_window_count` | count | Windows using a candidate/family. | Stability signal, not return. |
| `candidate_budget` | count | Candidate limit used for search. | Budget constraints affect coverage. |
| `linked_backtest_id` | id | Full backtest row linked to WFA window. | Link is evidence pointer, not extra validation by itself. |

## Frontend Payload Field Coverage

These fields are extracted from the frontend page contracts. Keep them documented when adding new visible data to Backtests, Parameter Matrix, or WFA.

### Backtest Detail Fields

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `mdd` | ratio | Alias for maximum drawdown. | Treat the sign convention consistently with `max_drawdown`. |
| `profitable_period_ratio` | ratio | Share of periods with positive return. | Period win rate is not closed-trade win rate. |
| `percent_profitable_trades` | ratio | Share of closed trades or reconstructed legs with positive outcome. | Unavailable trade outcomes mean not generated, not zero. |
| `average_win` | ratio | Average positive closed outcome. | Does not include losing trades. |
| `average_loss` | ratio | Average negative closed outcome. | Usually negative; compare absolute loss carefully. |
| `average_win_loss_ratio` | ratio | Average win divided by absolute average loss. | Unstable when losses are scarce. |
| `gain_loss_ratio` | ratio | Gain-to-loss ratio from closed outcomes. | Check whether portfolio legs were reconstructed. |
| `gross_profit` | ratio | Sum of positive closed outcomes. | Gross profit ignores losing outcomes. |
| `gross_loss` | ratio | Sum of losing closed outcomes. | Gross loss should not be read as net return. |
| `max_consecutive_wins` | count | Longest winning streak in closed outcomes. | Requires trade outcome data. |
| `max_drawdown_duration_days` | calendar days | Longest peak-to-recovery/end interval measured with canonical session dates. | Minute/hour observations are not days; same-session drawdowns can be zero calendar days. |
| `max_drawdown_duration_periods` | execution observations | Longest consecutive underwater observation count. | This raw count must not be displayed as days. |
| `max_drawdown_duration_periods` | count | Longest drawdown duration measured in rows/periods. | Compare only with same frequency. |
| `skewness` | ratio | Return distribution asymmetry. | Tail metrics need enough observations. |
| `kurtosis` | ratio | Return distribution tail/heaviness. | High values can be one-event driven. |
| `var_95` | ratio | 95% value-at-risk estimate. | VaR is threshold loss, not worst loss. |
| `cvar_95` | ratio | Expected loss beyond 95% VaR. | More tail-sensitive than VaR. |
| `var_99` | ratio | 99% value-at-risk estimate. | Needs a long sample to be stable. |
| `cvar_99` | ratio | Expected loss beyond 99% VaR. | Very sample-sensitive. |
| `best_month` | ratio | Best monthly return. | Month aggregation depends on available dates. |
| `worst_month` | ratio | Worst monthly return. | One month can dominate the impression. |
| `positive_month_ratio` | ratio | Share of positive months. | Not equivalent to daily or trade win rate. |
| `trade_events` | count | Count of recorded trade events. | One event is not always one closed round-trip. |
| `entry_time` | exchange time | Entry timestamp or session label. | For event strategies, date alone is not enough. |
| `exit_time` | exchange time | Exit timestamp or session label. | Same-date open/close rows need time labels. |
| `equity_value` | currency/index | Equity value at a trade/event row. | May be normalized rather than account currency. |
| `price_pnl` | currency/index | Price PnL per unit or row-level price contribution. | Not the same as portfolio return. |
| `holding_period` | count/time | Holding duration for a position or leg. | Frequency determines the unit. |

### Portfolio And WFA Detail Fields

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `asset` | symbol | Asset represented by a row. | Symbol/provider mapping still matters. |
| `asset_count` | count | Number of assets in a portfolio snapshot. | Does not show concentration. |
| `asset_summary` | object/list | Per-asset WFA summary rows. | Sort by contribution before reading winners. |
| `allocation` | list | Snapshot allocation rows. | Allocation is exposure state, not performance by itself. |
| `allocation_by_window` | list | WFA allocation summary grouped by OOS window. | Compare only within the same WFA pack. |
| `contribution` | list | Asset contribution rows for a snapshot. | Residual cash/cost can prevent exact summing. |
| `contribution_by_window` | list | WFA contribution rows grouped by OOS window. | Contribution can be negative even with positive weight. |
| `contributions` | list | Nested contribution rows. | Read with the parent window/date. |
| `weights` | list | Nested asset weight rows. | Weight does not equal return. |
| `avg_weight` | ratio | Average asset weight. | A high average can hide timing losses. |
| `last_weight` | ratio | Last observed asset weight. | Last state may not represent the whole window. |
| `active_days` | count | Days/rows where the asset had active exposure. | Zero can be valid for never-selected assets. |
| `active_windows` | count | WFA windows where the asset appeared. | Stability signal, not return proof. |
| `avg_exposure` | ratio | Average exposure in a WFA or portfolio slice. | Gross and net exposure can differ. |
| `checkpoint_count` | count | Rebalance/evaluation checkpoints. | Checkpoints do not all change holdings. |
| `total_turnover` | ratio | Total weight changed over a slice. | High turnover needs cost sensitivity. |
| `is_portfolio_wfa` | boolean | Whether WFA payload includes portfolio allocation/contribution panels. | False means single-asset or no portfolio artifact. |
| `is_risk_gate_event_count` | count | Risk gate events during IS/training slice. | IS risk gates do not prove OOS safety. |
| `risk_gate_summary` | object | Risk-gate diagnostic breakdown. | Missing means not generated, not no risk. |
| `linked_backtest` | object | Run/backtest link for a selected WFA row. | Link is a drill-down pointer, not extra validation. |
| `run_id` | id | App run identifier. | Different runs can use different code/data versions. |
| `backtest_id` | id | Backtest row/artifact identifier. | A row id is not a strategy name. |
| `oos_portfolio` | object | Portfolio snapshot for the OOS selected policy. | Use only with its window boundaries. |
| `oos_rebalance_count` | count | OOS rebalance count. | Count alone does not show turnover size. |
| `oos_avg_exposure` | ratio | Average OOS exposure. | Exposure can include short/gross effects. |
| `oos_avg_holdings` | count | Average OOS holdings. | Holdings count ignores weights. |
| `oos_total_turnover` | ratio | OOS total turnover. | Turnover is a cost-risk driver. |
| `oos_cost_drag` | ratio | OOS cost drag. | Missing is not zero. |
| `oos_risk_gate_event_count` | count | OOS risk gate events. | Events require inspection, not automatic rejection. |
| `oos_risk_gate_summary` | object | OOS risk-gate diagnostic breakdown. | Compare against configured gate policy. |
| `mean_avg_weight` | ratio | Mean of average weights across WFA windows. | Can hide unstable window-by-window allocation. |
| `mean_last_weight` | ratio | Mean of final weights across WFA windows. | Last weights are endpoint states. |
| `mean_is_sharpe` | ratio | Mean IS Sharpe across windows/groups. | IS evidence is not OOS proof. |
| `mean_is_calmar` | ratio | Mean IS Calmar across windows/groups. | Can overstate optimized stability. |
| `mean_oos_sharpe` | ratio | Mean OOS Sharpe across selected windows/groups. | Average hides weak individual windows. |
| `mean_oos_calmar` | ratio | Mean OOS Calmar across selected windows/groups. | Sensitive to drawdown estimation. |
| `selection_evidence` | text | Why a WFA row/candidate was selected or included. | Diagnostics may not be official selected rows. |
| `selection_source` | text | Source of selection decision. | Source explains provenance, not quality. |
| `selection_rank` | ordinal | Rank used by the selection process. | Rank depends on configured objective. |
| `selection_metric` | text/number | Metric used for selection. | Must match the WFA configuration. |
| `wfa_row_type` | text | Selected or diagnostic row category. | Only selected rows should drive WFA verdicts. |
| `wfa_pack_inclusion_reason` | text | Why a combo appears in the WFA pack. | Inclusion is not acceptance. |

### Parameter Matrix And Search Fields

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `acceptance` | text | Acceptance/rejection status from pre-review gates. | Pre-review is screening, not final validation. |
| `accepted` | boolean | Whether a candidate/group passed acceptance filters. | Acceptance depends on configured thresholds. |
| `acceptance_reasons` | list | Reasons supporting or rejecting acceptance. | Read reasons before trusting the badge. |
| `accepted_candidate_count` | count | Count of candidates passing acceptance gates. | Already covered candidates are not new OOS proof. |
| `best_robust_score` | score | Best robust score in a study summary. | Score formula depends on ranking config. |
| `candidate_key` | id | Stable candidate identifier. | Key identity is not human strategy logic. |
| `combo_key` | id | Stable key for a parameter combination. | Use the human combo/rules for interpretation. |
| `cluster_count` | count | Number of parameter clusters. | More clusters can mean less stability. |
| `cluster_method` | text | Method used to cluster candidates. | Method choice changes grouping. |
| `cluster_summary` | list | Cluster-level candidate summaries. | Cluster summaries are screening aids. |
| `completed_trials` | count | Completed optimizer/search trials. | Pruned/failed trials are excluded. |
| `importance` | score | Parameter importance score. | Importance is local to this search. |
| `parameter` | text | Parameter name. | Parameter meaning comes from strategy config. |
| `unique_values` | count | Distinct values tested for a parameter. | A narrow grid limits conclusions. |
| `max_drawdown_floor` | ratio | Acceptance floor for maximum drawdown. | Sign convention matters. |
| `min_oos_is_ratio` | ratio | Minimum OOS/IS ratio threshold. | Too strict can reject good but conservative runs. |
| `min_profit_factor` | ratio | Minimum profit factor threshold. | Undefined losses need special handling. |
| `min_trade_count` | count | Minimum trade count threshold. | More trades do not guarantee quality. |
| `min_win_rate` | ratio | Minimum win-rate threshold. | Win rate without payoff ratio can mislead. |
| `multivariate` | boolean | Whether optimizer sampled parameters jointly. | Joint sampling affects importance interpretation. |
| `n_trials` | count | Requested optimizer/search trials. | Requested count may differ from completed count. |
| `n_startup_trials` | count | Random/startup trials before model-based search. | Startup settings affect optimizer behavior. |
| `objective` | text | Main search objective. | Objective must match the research question. |
| `pruned_trials` | count | Trials stopped early. | Pruning can bias what completed results show. |
| `sampler` | text | Optimizer sampler. | Different samplers explore differently. |
| `select_default` | boolean | Candidate selected by default in UI. | Default selection is not final approval. |
| `suggested_for_wfa` | boolean | Candidate suggested for WFA validation. | Suggestion means validate next. |
| `rank` | ordinal | Candidate rank. | Rank is objective-dependent. |
| `size` | count | Cluster or group size. | Size does not equal quality. |
| `representative_type` | text | How a representative candidate was chosen. | Representative may not be the single best row. |
| `representative_params` | object | Parameters for a representative candidate. | Read alongside selection source. |
| `representative_combo_label` | text | Human label for representative parameters. | Label is display text, not full config. |
| `stability_score` | score | Stability diagnostic score. | A stable bad strategy is still bad. |
| `stability_std` | ratio | Standard deviation used for stability. | Lower is not always better without return context. |
| `sort_priority` | list | Ranking sort priority. | Changing priority changes winners. |
| `top_n_candidates` | count | Candidate count selected for robust review. | Top-N cutoff can hide nearby alternatives. |
| `timeout_seconds` | seconds | Search timeout. | Timeouts can make search incomplete. |
| `profile` | text | Ranking/acceptance profile name. | Profile is a policy label. |
| `pick` | text | Robust selection pick rule. | Pick rule controls which candidate becomes representative. |
| `ranking` | object | Ranking config block. | Explain the active weights/priority. |
| `ranking_config` | object | Effective ranking config in payload. | It may differ from defaults. |
| `robust_selection` | object | Robust candidate selection config. | This is screening logic, not OOS validation. |
| `pre_review_acceptance_config` | object | Acceptance gates used before WFA. | Gates are configurable and should be reported. |
| `future_live_search_config` | object | Saved search config for future/live-style searches. | It is a config artifact, not a live-trading command. |
| `aggregation_modes` | list | Available heatmap aggregation modes. | Aggregation changes cell values. |
| `reduction_modes` | list | Available reduction modes. | Reduction can hide distribution shape. |
| `axis_values` | object | Available parameter values per axis. | Missing values mean not searched. |
| `param_axes` | list | Parameter axes available for the heatmap/table. | Single-axis payloads use table view. |
| `objectives` | list | Metrics/objectives available in the matrix. | Objective choice changes ranking. |
| `default_x_axis` | text | Default X-axis parameter. | Axis choice is display, not analysis. |
| `default_y_axis` | text | Default Y-axis parameter. | Single-axis runs may not have a Y axis. |
| `search_source_options` | list | Available result sources for matrix review. | Source selection changes visible candidates. |
| `default_search_source` | text | Default candidate source. | Do not assume all sources are loaded. |
| `selected_representative_mode` | text | Active representative selection mode. | Mode changes shortlist composition. |
| `ml_search_status` | text | Optimizer/search availability status. | Disabled/unavailable is not necessarily failure. |
| `plateau_summary` | object | Local plateau diagnostics. | Plateau evidence is stability context. |
| `top_cells` | list | Highest-scoring heatmap cells in plateau diagnostics. | Top cells are still in-sample unless WFA-linked. |
| `shortlist_rows` | list | Robust shortlist rows. | Shortlist is a next-validation queue. |
| `study_summary` | object | Search/study summary. | Check trial counts and warnings. |

### Generic Payload And UI Contract Fields

| Field | Unit | Meaning | Misread warning |
| --- | --- | --- | --- |
| `id` | id | Generic nested row or option identifier. | IDs are technical handles. |
| `label` | text | Display label. | Labels can abbreviate full strategy logic. |
| `name` | text | Template or object name. | Name is not proof of current config. |
| `params` | object | Parameter values. | Always inspect all parameters, not only label text. |
| `rows` | list | Main row collection in a payload. | Row type depends on the page. |
| `source` | text | Source label or artifact source. | Source is provenance, not quality. |
| `source_filename` | path/name | Filename used as a config/source hint. | Filename may be copied or renamed. |
| `source_row_count` | count | Number of source rows used. | Low counts limit confidence. |
| `config_path` | path | Config file path. | User workspace paths are local and ignored by Git unless tracked. |
| `schema_version` | version | Payload/schema version. | Old schema versions may need rerun. |
| `artifact_type` | text | Runtime artifact type. | Different artifacts answer different questions. |
| `result_type` | text | Result category. | Category controls what charts/tables apply. |
| `availability` | text | Availability state for a panel/payload. | Unavailable means not generated or unsupported. |
| `reason` | text | Human-readable reason for state/acceptance. | Always read before assuming error. |
| `warnings` | list | Warning messages from payload/study. | Warnings should lead the interpretation. |
| `templates` | list | Available review templates. | Template choice changes gates. |
| `default_template_name` | text | Default review template. | Default is policy, not universal truth. |
| `is_default` | boolean | Whether an item is the default. | Default does not mean recommended for every strategy. |
| `enabled` | boolean | Whether a feature/config is enabled. | Disabled features should not be inferred from results. |
| `mode` | text | Generic mode flag. | Meaning depends on the parent object. |
| `note` | text | Optional explanatory note. | Notes can be stale if copied manually. |
| `updated_at` | timestamp | Last update timestamp. | Timezone/provenance may matter. |
| `date_range_start` | date | Start date for a result row. | Compare with effective data start. |
| `date_range_end` | date | End date for a result row. | Different end dates make metrics incomparable. |
| `strategy_id` | id | Strategy identifier. | Identifier is not full strategy logic. |
| `strategy_display_label` | text | Human-readable strategy label. | Use rules/config for exact behavior. |

## Detail Projection Measurement Basis

Intraday detail retains the complete execution equity curve for plotting and
duration-period counts. Calendar/monthly returns and return-distribution
diagnostics use the last accepted equity observation per typed session, not a
minute-return distribution mislabeled as daily. Session asset contribution
columns stay on their own session axis. Contribution totals can differ from net
portfolio returns because of costs and compounding; retain that residual.

When `data_quality.trade_outcome_basis` is `portfolio_value_intervals`, win rate,
average win/loss and related outcome statistics refer to changes in portfolio NAV
between rebalance points, not reconstructed closed asset trades. Display this
basis explicitly. Undefined statistics (for example no losing interval for a
finite profit factor) remain unavailable; never manufacture a zero to remove N/A.

## AI-Readable Pack Fields

| Field | Meaning | Misread warning |
| --- | --- | --- |
| `source_payloads` | Embedded app payload files. | Payloads are generated views, not new calculations. |
| `artifact_table_profiles` | Column/type/sample profiles for manifest artifacts. | Samples are for inspection, not full data replacement. |
| `metric_field_catalog` | Auto-discovered numeric fields. | Future metrics appear here before docs catch up. |
| `payload_index` | Map of included JSON payloads. | Missing payload means not generated or not ready. |


## Composition Metric Contract v2

New compositions carry `metric_contract_version = composition_metrics.v2`.
Every generated MetricValue in `metrics`, `cash_attribution` and
`trade_statistics` has an exact namespaced `metric_definitions` entry.
The authoritative registry is
[metric_catalog.rs](../../../rust/lo2cin4bt_core/src/composition/metric_catalog.rs);
the composer rejects an unknown generated metric before publication.

Each definition declares formula_id, unit, basis, definition, cost_scope,
sample_basis, sample_count, producer and source_roles. A ratio can be a return
fraction or a dimensionless statistic: Sharpe, Sortino and profit factor are
never formatted as percentages. This registry documents 75 MetricValue fields;
it does not claim that every field has completed independent financial review.

The existing aligned UTC grid, 365-day year, request v1, 100-based unconverted
research index and nine Parquet roles remain unchanged. MAR is fixed at zero
for the explicitly named new downside fields. Existing Sharpe, Sortino,
annualized_downside_risk and average_drawdown values remain available under
their legacy keys, labeled separately in the UI. New effective-rf Sharpe uses
actual elapsed intervals; all-sample Sortino excludes the seed and includes
zero and positive returns in the denominator's sample count.

Funded cycle statistics use actual source funding, include allocated source
trade/borrow costs, and exclude outer transfer fees from cycle win/loss
classification. Closed, boundary and open P&L plus separately recorded outer
fees reconcile portfolio P&L. Missing ledger evidence is unavailable, not zero.

New fields:

| Namespaced field | Unit | Definition | Cost scope |
| --- | --- | --- | --- |
| `metrics.return_sample_count` | count | Number of true interval returns = valuation count minus one; no seed zero. | source_costs_in_nav_plus_outer_fees |
| `metrics.profitable_period_ratio` | ratio | Count(r>0)/n over true interval returns; flat intervals stay in denominator. | source_costs_in_nav_plus_outer_fees |
| `metrics.downside_risk_mar_zero` | ratio | sqrt(sum(min(r,0)^2)/n); MAR is explicitly fixed at zero; denominator includes all returns. | source_costs_in_nav_plus_outer_fees |
| `metrics.annualized_downside_risk_mar_zero` | ratio | Full-sample MAR=0 downside deviation times sqrt(A), a historical scaling convention. | source_costs_in_nav_plus_outer_fees |
| `metrics.sortino_mar_zero` | ratio | mean(r)/sqrt(sum(min(r,0)^2)/n) times sqrt(A); numerator and denominator both use MAR=0. | source_costs_in_nav_plus_outer_fees |
| `metrics.sharpe_effective_rf` | ratio | mean(r-f_t)/sample_std(r-f_t) times sqrt(A), f_t=expm1(log1p(annual_rf)*actual_interval_years). | source_costs_in_nav_plus_outer_fees |
| `metrics.average_underwater_drawdown` | ratio | Mean of all strictly negative underwater valuation drawdowns; no underwater observations is unavailable. | source_costs_in_nav_plus_outer_fees |
| `metrics.average_episode_drawdown` | ratio | Explicit alias of the legacy mean of drawdown episode minima, including an unresolved episode. | source_costs_in_nav_plus_outer_fees |
| `metrics.scheduled_rebalances` | count | Eligible scheduled checkpoints, including zero-turnover checks; seed and terminal excluded. | not_applicable |
| `metrics.rebalance_count` | count | Count of events with positive gross transfer notional; not transfer-table row count. | not_applicable |
| `metrics.total_turnover` | ratio | Sum over events: purchases plus redemptions / equity before outer transfer fees. | not_applicable |
| `metrics.avg_turnover` | ratio | Total two-sided turnover / active event count; no active events is unavailable. | not_applicable |
| `metrics.avg_scheduled_turnover` | ratio | Total two-sided turnover / scheduled event count, including zero-turnover checkpoints. | not_applicable |
| `metrics.time_weighted_long_exposure` | ratio | Left-endpoint time average of source long exposures weighted by actual sleeve NAV; valuation-grid estimate; terminal snapshot has zero duration. | not_applicable |
| `metrics.time_weighted_short_exposure` | ratio | Left-endpoint time average of source short exposures weighted by actual sleeve NAV; valuation-grid estimate; terminal snapshot has zero duration. | not_applicable |
| `metrics.time_weighted_cash_weight` | ratio | Left-endpoint time average of source cash weights weighted by actual sleeve NAV; valuation-grid estimate; terminal snapshot has zero duration. | not_applicable |
| `metrics.time_weighted_gross_exposure` | ratio | Left-endpoint time average of long plus short exposure; valuation-grid estimate; terminal snapshot has zero duration. | not_applicable |
| `metrics.time_weighted_net_exposure` | ratio | Left-endpoint time average of long minus short exposure; valuation-grid estimate; terminal snapshot has zero duration. | not_applicable |
| `metrics.time_weighted_gross_holdings` | count | Left-endpoint time average of count of assets with sum(source absolute weights * actual sleeve weight) > 1e-12; valuation-grid estimate; terminal snapshot has zero duration. | not_applicable |
| `cash_attribution.winning_closed_count` | count | Number of complete attributed closed cycles with net P&L > 0; missing ledger is unavailable. | source_costs_in_attributed_pnl_outer_fees_separate |
| `cash_attribution.losing_closed_count` | count | Number of complete attributed closed cycles with net P&L < 0; missing ledger is unavailable. | source_costs_in_attributed_pnl_outer_fees_separate |
| `cash_attribution.flat_closed_count` | count | Number of complete attributed closed cycles with net P&L exactly zero before display rounding. | source_costs_in_attributed_pnl_outer_fees_separate |
| `cash_attribution.average_net_pnl` | index_units | Sum attributed complete closed net P&L / complete closed count, including flat cycles. | source_costs_in_attributed_pnl_outer_fees_separate |
| `cash_attribution.payoff_ratio` | ratio | Mean winning attributed closed P&L / abs(mean losing attributed closed P&L); both groups required. | source_costs_in_attributed_pnl_outer_fees_separate |
| `cash_attribution.source_trade_cost_total` | index_units | Sum attributed source trade costs across closed, boundary and open cycles; already deducted in NAV. | source_costs_in_attributed_pnl_outer_fees_separate |
| `cash_attribution.source_borrow_cost_total` | index_units | Sum attributed source borrow costs across all cycle scopes; already deducted in NAV. | source_costs_in_attributed_pnl_outer_fees_separate |

Table additions: `composition_equity.rebalance_scheduled` is a boolean
checkpoint flag (excluding seed and terminal valuation), while
`composition_assets.gross_weight` sums absolute sleeve-funded asset
weights before opposing positions cancel. Missing holdings remain null.
Time-weighted exposures/counts weight the left endpoint by the elapsed interval;
they are valuation-grid estimates, not intraperiod execution reconstructions.

Older saved manifests do not receive invented v2 metadata or recalculated
values. Create a new composition from verified saved sources for this contract.


## Native saved-account restored statistics (2026-10-27)

These additive report fields are derived by Rust from saved verified populations; they never overwrite sealed summary metrics or imply a new backtest.

| Field | Unit / population | Definition and unavailable reason |
|---|---|---|
| observation_risk.signed_return_p01 | fraction per adjacent saved account valuation change | Sorted nearest rank ceil(0.01*N), including opening-anchor denominator; not daily VaR. Fewer than two valuations / non-positive denominator => unavailable. |
| observation_risk.worst_01_mean_return | same | Mean of lowest ceil(0.01*N) observations, shared lower_tail_mean. Existing p05/5pct fields remain unchanged. |
| observation_risk.skewness | dimensionless, same N adjacent saved returns | Population third standardized central moment; fewer than2 returns / constant returns => null with moments_reason. |
| observation_risk.excess_kurtosis | dimensionless, same N | Population fourth standardized central moment minus3, same guards; no bias-corrected sample or annualized claim. |
| streaks.max_consecutive_wins / losses | completed native cycles | Consecutive sign of exact net_realized_atoms including native fees/funding; open excluded, zero breaks both. Sort native exit_time_ns and only attested closing-fill order for equal times; unavailable if tie order missing, never identity/file order. |

Distribution method: saved_account_return_population_moments_and_nearest_rank_p01.v1. Streak method: closed_cycle_net_realized_streaks.v1. Reports carry source identity/hash, sample_count, frequency/unit, definition and reason. Same-time perpetual closes lack attested sequence in current evidence and truthfully return chronology_tie_order_unavailable; no reader expansion or fabricated order.

## Outcome and window status

| 欄位 | 解讀 |
| --- | --- |
| `trade_outcome_basis` | 交易結果的統計分母。組合價值區間以 NAV 變化統計，不能當作已平倉的資產交易。 |
| `oos_closed_trade_count`, `oos_winning_trade_count` | 樣本外視窗中已平倉及獲利平倉的筆數。零筆與未記錄分開呈現。 |
| `review_status` | 已保存的 WFA 審視狀態。零平倉或指標未定義時，優先顯示資料狀態。 |
| `rankable_count` | 具有可排名目標值的候選數，與該視窗的候選總數分開。 |
