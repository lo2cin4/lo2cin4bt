# Current Runtime Architecture

This file is the runtime truth that every lo2cin4bt agent and skill must follow.

## Current Runtime Checkpoints

- **Run Center catalogue.** `backtester/contracts/strategy/examples/` is the authoritative catalogue. Its top level contains 11 `strategy_run` examples and 11 matching `wfa_run` wrappers. Subdirectory support files are referenced inputs. Workspace folders contain custom configs.
- **Native accounts.** Python calls Rust prepare and bind for request admission and sealed evidence. New runs require an admitted cash, margin, or perpetual contract. `cash_ledger_only` carries ledger evidence without performance claims. Cash performance uses `cash_valuation_result.v1`. `rust_perpetual_account` uses the unified signed V2 timeline. `normalized_equity` remains a historical compatibility read.
- **Binance USD-M evidence.** `dataloader/contracts/binance-usdm-archived-contract-spec.v1.json` captures 522 contract specifications. `scripts/refresh_binance_contract_spec.py` is the explicit refresh tool. These instrument and order constraints do not establish historical funding, prices, or live readiness.
- **WFA submission.** The loader uses an explicit `repo_root` and reads the wrapper and strategy once to freeze source bytes and normalized content. The parent checks the frozen inputs at the submission boundary. A mismatch fails as `wfa_frozen_config_mismatch`.
- **Native benchmark.** `account-benchmark-report` reads a separately verified benchmark account. Admitted multi-asset cash benchmarks share the native account ledger for weight switching and supported `reset_timer` scheduling. The market-price reference uses a separate read contract.
- **Metrics selector.** `GET /api/app/metrics/runs` returns a compact `candidate_count` and `single_candidate_parameters` for a single result. Its process-local index checks registry state and filesystem generations, including NTFS change time. Changed evidence returns to the original validation readers. Selected headers and financial detail keep their separate verified paths.

## One Public Flow

```text
strategy_run / wfa_run
-> Python control plane validates config and loads market data
-> NormalizedStrategyPlan + EngineRequest + MarketDataBundle
-> persistent Rust engine service
-> CanonicalResultBundle.v1
-> mandatory Rust result validator
-> Rust metricstracker + PlotBundle.v1
-> app-managed manifests and content-addressed chart payload indexes
-> FastAPI on port 2424
-> React plotter frontend
```

All strategies use this contract. Strategy profiles such as
`selection_timing_portfolio`, `allocation_portfolio`, `rotation_portfolio`,
`calendar_event_portfolio`, `pair_spread_portfolio`, and
`multi_leg_event_portfolio` describe authoring and validation shape; they are
not separate backtest engines or family-specific runtime paths. Single-asset
strategies are one-asset portfolios.

The current overall execution backend is `vector_hybrid`: Rust precomputes
indicators, signals, rankings, and target weights in vector form, then performs
fills, holdings, costs, risk events, and equity accounting sequentially. This is
one internal implementation plan, not a public strategy choice and not a second
backtest path.

## Language Boundaries

### Strategy composition research boundary

The new `rust/lo2cin4bt_core/src/composition/` module is an in-memory research
core in the unreleased 2.3.0 draft, not a second backtest route. Initial allocation
and periodic NAV-sleeve rebalancing are both implemented in the core. Ordinary
backtests and composition share `metrics::nav_performance`; composition does not
invent benchmark curves or market OHLC. `composition_files` now connects verified
committed sources to the existing service, complete Parquet publication and the
existing single FIFO lane. Per-valuation asset P&L now supports actual sleeve-unit
trade attribution, separate boundary/open-cycle reconciliation and capital-weighted
profit factor. These amounts are unconverted research-index units, not FX-converted
cash. The draft app exposes `/compositions` and the dedicated
`/api/app/compositions` adapter. It queues through the same FIFO, never an HTTP
calculation loop or a new worker pool. `composition_queries.py` verifies saved
artifacts and serves bounded views; it does not calculate financial values.
The saved result starts at 100 as an unconverted research index. Initial-only
weights drift after allocation; this is not a shared-cash account or a joint
fill simulation, and it does not alter the source backtests' account policies.

Before enabling it, verify full source identities, time availability, closed
asset trades and actual holdings. Portfolio NAV intervals are not asset trades.
The shared registry's `ResultDependencies` guard protects reserved/retained
sources from deletion; composition execution must reserve sources before reading
and retain those references only after a successful committed publication.
See the composition module README for the explicit research and resource limits.
The file boundary contract, supported daily/intraday clocks, cancellation and
publication state machine are specified in `composition_files/README.md`.
Do not bypass admission for old sources missing actual holdings or asset ledgers;
do not force an intraday result through a sampled daily equity table.

### 共用資產交易帳本

`trade_ledger` 由共用會計核心提供資產由開倉至平倉的完整同向持倉週期。
實際模擬成交、盈虧、交易費與借貸費共用一份核對規則；不把 NAV 區段當成交，
不虛構股數或價格。完整規格在 `rust/lo2cin4bt_core/src/trade_ledger/README.md`。
新結果多四份共用 Parquet：`asset_trade_ledger`、`asset_fill_ledger`、
`asset_ledger_summary`、`asset_pnl_ledger`，每列保留候選身份，並納入強制 Rust 結果驗證及雜湊。
原有三個角色不可只交付其中一部分；聲明逐估值 P&L 能力時第四表亦不可遺失。
零交易仍需一列已核對摘要。舊結果未提供此組表
表示證據缺失，不是零交易。組合轉接必須先核對全部四表及正式事件時間。
開發版組合頁已接通，但不代表所有舊檔都符合新來源契約，亦不是 GitHub 發布驗收。

組合來源搜尋列出全部正式候選，不使用總覽前 20 名或最近 100 筆快取作限制。
重複執行的讀取端目錄以正規化 `strategy_run` 正式執行內容雜湊辨認同一設定系列；明確排除
顯示標題、建立日期及文件備註等非計算欄位，預設投影最新
已提交結果並可展開歷史；不可用顯示標題或設定檔名作身份。設定快照缺失、損壞或與結果流程
不一致時必須保持該 `run_id` 獨立，不可猜測合併。歷史結果與已保存組合仍綁定精確
`run_id`／`candidate_id`，版本投影不得改寫、刪除或重新指向來源。
選取及提交先驗證身份／能力，執行再次核對完整來源資料；不得為了讓舊檔通過而省略證據。
九份完整結果表按 10/20/50 列分頁及提供 Parquet 下載。圖表選取完整時間組，
最多 1500 個 NAV 點、6000 個策略點及6000 個滾動配對點；首尾保留，統計使用全量。
離頁取消查詢並移除圖表／query cache。不得恢復巨大 JSON 曲線傳輸、外部 CDN 或第二套圖表框架。
實作及測試入口見 `composition_files/README.md` 和 `references/frontend-pages.md`。
組合不會自動假設任何來源為基準；已支援的明確基準選項仍須符合各自來源契約。
尚未提供正式 FX、巢狀組合或全套舊回測指標與圖表的等價承諾。

Rust owns result-changing calculations:

- indicators and computed fields supported by the op registry
- period, logarithmic, overnight, and intraday returns through
  `rust/lo2cin4bt_core/src/computed_fields/returns.rs`
- signals, calendar triggers, selection, ranking, and target weights
- sequential fills, holdings, cash, fees, slippage, turnover, and equity
- risk actions and risk events
- canonical result validation
- canonical performance metrics and PlotBundle projection

Python remains an active control plane, not a second backtester:

- public config validation and normalization
- provider/file connector orchestration and raw-ingress handoff
- scheduler and persistent Rust service transport
- artifact, manifest, registry, API, and payload-index I/O
- WFA window orchestration and optional statistical-analysis orchestration

The shared Rust market-data kernel owns timestamp normalization, session and
calendar binding, cross-market eligibility, availability cutoffs, freshness,
reference alignment, quality validation, and MDBv3 atomic sealing. Its replay
validator streams each accepted Arrow batch directly into the in-memory runtime
view; production never validates a Parquet table and then reopens that file for
execution. Python must not project or carry external-feature values onto the
execution timeline.

Runtime route selection is exact and fail-closed. A request must match one
typed route. Same-session pair spreads use their complete open/close action
schedule, calendar overlays use their explicit overlay allocation contract,
and reset-timer requests are excluded from both calendar routes. Route priority
must never be used to resolve an overlap.

The internal implementation is split by ownership: `runtime_route.rs` owns
classification, `engine_runtime/runtime_table_access.rs` owns validated table
access, and `market_data_logical_hash.rs` owns the one canonical Arrow logical
row hash used by all ingress connectors.

The Rust execution facade delegates to cohesive modules under
`engine_runtime/`: bar-time audit, workflow windows, batch plans, identity,
position decisions, calendar execution, rank/signal execution, decision-bar
graphs and accounting inputs. The MDBv3 facade delegates to
`market_data_kernel/`: public contracts, ingress validation, eligibility,
replay, atomic ingress, sealing, recovery, manifest validation and table
validation. These are internal boundaries; callers use the existing public
facades only.

Production integration is a persistent process/JSON/parquet boundary through
`runtime_transport/rust_core_bridge.py` and `engine_service_cli`. It is not a
PyO3 or maturin extension path. Do not teach one-shot per-strategy CLI programs
as public execution routes.

Return calculations have one implementation. Python must not recalculate return
columns, provide a no-op fallback, or add Numba/llvmlite as runtime dependencies.
Research and strategy extensions must call the shared Rust return functions
rather than maintain independent formulas.

## Workflow Boundaries

- `single_backtest` runs one fixed config.
- `parameter_matrix` expands declared `parameter_domains`; it is optional and
  is not validation.
- `walk_forward_analysis` performs in-sample parameter selection and paired
  out-of-sample testing through `validation_workflow/`.
- `rolling_validation` tests a fixed policy across rolling windows and does not
  imply parameter optimization.
- The mandatory result validator runs after every backtest candidate. WFA and
  rolling validation remain explicit workflows and do not run automatically for
  every backtest.
- `statanalyser/` is an optional diagnostic overlay. It is not between the
  backtester and metricstracker in the required pipeline.

## Artifact Boundary

The public output root is `outputs/app/`:

- `run_registry/` and `latest_runs.json`
- `stage_status/`
- `run_snapshots/<run_id>/managed_artifacts/`
- `artifact_manifests/<run_id>.json`
- `chart_payloads/<run_id>/`
- `ai_review/<run_id>/`
- `screenshots/<run_id>/<capture_id>/`

Rust producers return full canonical bundles. Repeated chart series are stored
once as SHA-256-addressed objects; small payload indexes reference those shared
series. Interactive API consumers materialize only the explicitly requested,
bounded candidate series. The automatic AI review artifact is a metadata and
summary index: it must not recursively embed `shared_series`, materialize every
curve, or duplicate the canonical detail tables. Exact detail remains available
through committed candidate references and is verified when selected. Storage
indexes must never create a strategy-specific compute path.

Automatic post-processing reports metrics overview, parameter/WFA payload,
bounded AI review index and result-package publication as explicit timed steps.
Adding a new post-processing payload must keep its default output bounded and
must provide an on-demand route for unbounded candidate or bar-level detail.

Result-package append is incremental. Retained committed artifact records keep
their existing size, row count and content hash without reopening the files.
Only explicitly appended or replaced closed files are path-checked, measured,
row-counted and hashed before an atomic manifest switch. A replacement type is
invalid unless the same append supplies a new artifact of that type. Readers
still verify the selected artifact against the retained committed record, so a
later append cannot silently bless an older file that was modified on disk.

Candidate detail is persisted as one shared Parquet file per canonical result
table for a run, not one file per candidate. Rust processes candidates in a
stable identity order and appends only the current candidate's rows, so the
published files are deterministic without retaining every candidate's bar-level
detail in memory. Every row carries `Backtest_id`; the locator records each
candidate's row count and points all candidates to the same declared table
paths. The reader must filter by `Backtest_id` and continue to accept older
multi-part locators. The first non-empty candidate fixes any run-specific
extension columns (for example per-asset contribution columns); later schema
drift fails before publication. Writers close all staged Parquet files before
the atomic directory switch, and cancellation removes the unpublished stage.

## Frontend Boundary

There is one supported frontend: the React app under `plotter/web`, built by
Vite and served by the Python app server at `http://127.0.0.1:2424/`. Vite is a
build tool, not a second product frontend or the production server port.

### Saved result detail projection

- Fixed and matrix candidates consume the same formal candidate table roles.
  `app/runtime/detail_sources.py` reads `candidate_detail_index.v1`, checks
  candidate identity, index hash, managed paths and selected row counts, and
  verifies committed artifacts when reading saved runs. File names and strategy
  profiles must not decide whether holdings, events or contributions exist.
- Python performs verified I/O and lossless alignment only. Rust receives the
  complete execution series plus separately indexed session-close asset weights
  and contributions. Do not sample before calculating metrics, broadcast daily
  asset data onto minute rows, fill absent values with zero, or drop unmatched rows.
- Rust computes session-based metrics using typed `Session_label` values.
  Calendar drawdown days and underwater execution periods are distinct fields.
  Interval outcome statistics explicitly declare their basis; portfolio NAV
  intervals are not closed asset trades.
- Before publication, consumed source table counts and contribution assets must
  match projected outputs. A missing/non-finite source, duplicate role, lossy
  alignment or truncated curve fails explicitly instead of producing empty panels.
- Full event tables remain pageable. The allocation chart has a separate bounded
  projection spanning the entire source history and selecting complete timestamp
  groups; the chart must not use only the currently visible table page.
- Portfolio views carry `projection_revision = indexed_detail.v1`. An older
  derived view is regenerated on demand from verified saved artifacts, without
  rerunning a strategy. Publication uses a versioned file and candidate-scoped
  atomic manifest replacement; original data and other candidates remain intact.
  In-process locks serialize this local-server mutation, not distributed writers.
- New blocks/output roles need round-trip and missing-data regression evidence:
  `tests/test_indexed_detail_projection.py`, Rust `detail::tests`, and
  `plotter/web/e2e/live-result-acceptance.spec.ts`. The opt-in read-only
  `tests/test_saved_indexed_detail_acceptance.py` checks a saved minute result
  against independent Parquet arithmetic. Default CI uses synthetic fixtures;
  saved local runs are additional acceptance evidence, not CI dependencies.

## Forbidden New Design

- no strategy-family or per-variant engine branches
- no new Python implementation of result-changing backtest or metric math
- no compatibility mapping for new configs
- no workflow name stored as strategy mode
- no direct consumer dependency on old module-specific output folders
- no silent fallback when canonical result, validator, metric, or PlotBundle
  contracts are missing
## Execution capability admission

`backtester/contracts/runtime/execution-capability-authority-v1.json` is the machine-readable,
fail-closed admission and artifact-contract authority. Every app, DataLoader, autorunner and shared
runner entry reuses
`backtester.ExecutionCapabilityPreflight_backtester.preflight_execution_capability` before market
data/network access or Rust submission. A config is not runnable until this gate passes.

Python forwards the canonical request and maps native diagnostics. The Rust service accepts
`prepare` with `request` and `rules_version` before acquisition. It returns the route,
request digest, required evidence, capability summary and a deterministic plan hash.
`rust/lo2cin4bt_core/src/runtime_route.rs::classify_runtime_route` owns route selection.
After acquisition, `bind_sealed` takes that plan hash, the original request and options,
the sealed manifest and its bundle root. It checks request identity and reads the sealed
evidence. Both commands use the existing local `engine_service_cli` transport. Failures
carry a stable code, field path and message. Execution repeats the shared native admission
checks for each concrete candidate, including candidates derived from a matrix template.
Full and summary materialization each require one `candidate_detail_index.v1` per run.

New active profiles, workflows, Strategy Building Block usage sites, actions or materializations
must add the central declaration, canonical detail artifact contract, reader and writer evidence,
and focused acceptance tests. Until all are present, preflight returns a stable error code and
human-readable details before the dataloader is called.

Registry support is necessary but not sufficient: every executable canonical `op` + `usage_site`
pair must also appear in `operation_usage_capabilities`. Likewise, each admitted
profile/workflow/materialization tuple must match exactly one `output_capabilities` entry binding
the producer, canonical index writer/reader, and focused round-trip test. These are admission and
artifact-evidence declarations, not route classification.

For the authority's allowed runtime sites, a focused parity test requires the declared pair set to
equal the complete current `build_registry()` supported set (currently 71 pairs), with no
duplicates. A future registry addition therefore fails CI and remains rejected by runtime
preflight until its explicit authority declaration and evidence are added.
