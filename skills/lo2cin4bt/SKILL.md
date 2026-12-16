---
name: lo2cin4bt
description: Operate, teach, and troubleshoot the lo2cin4bt quantitative research/backtesting repo. Use when an assistant needs to install or launch lo2cin4bt, create or review strategy run or WFA configs, run local backtests, Parameter Matrix, WFA or rolling validation, explain frontend metrics/artifacts/AI-readable packs, or recover beginner setup/runtime issues while respecting repo-only evidence and no-live-trading boundaries.
version: 2.5.0
status: active
category: workflow
use_when:
  - "Operating, teaching, reviewing, or troubleshooting the lo2cin4bt repository."
  - "A task must follow the shared Rust backtest architecture and canonical artifact contracts."
---

# lo2cin4bt

On Windows use the extracted ZIP and its four research skills. The foreground --research command runs in the local workspace without a GUI or server. Check the portable manual before launching a job.

Current repository version: 2.5.0. Load only task-relevant references; do not
scan unrelated private data or generated caches.

## Purpose

Provide the canonical project operating rules for local strategy authoring, Rust-backed simulation, explicit validation workflows, artifact interpretation, teaching, and troubleshooting.

## Use When

Use for any lo2cin4bt product task. Pair it with the narrower task skill selected by ProjectManager.

## Inputs

- PM task packet and requested response language.
- Current config, source code, tests, payloads, artifacts, or frontend page.
- `references/runtime-architecture.md` and the task-specific references.

## Workflow

1. Read the canonical runtime architecture and classify the task.
2. Load the exact task skill and inspect current repo evidence.
3. Perform the smallest structural change or operation that satisfies the request.
4. Run skill-owned validation and record evidence.
5. Close with a semantic summary and durable report when required.

Use this skill as the repo-local operating guide for lo2cin4bt. Keep answers grounded in the repository, generated artifacts, and current app payloads. Label outside finance or engineering context as external context or AI inference.

## Language Policy
1. Use `response_language` from the PM packet when present; otherwise infer it from the latest user message.
2. If the user writes in Chinese or asks for Chinese, write Traditional Chinese for all non-specialist wording.
3. Keep code identifiers, file paths, commands, schema keys, agent/skill names, ticker symbols, provider names, and standard finance/quant abbreviations exact. For mixed technical terms, write Chinese first with English in parentheses where useful, e.g. 夏普率 (Sharpe), 前向分析 (WFA).
4. Return `response_language` in the output packet. When writing repo-local reports, apply the same language policy to the report body.

## Safety Notice
This skill supports local research, education, and software operation only. It is not investment advice, trading advice, financial advice, or an instruction to trade.

## Safety Rules

- Do not deploy, place trades, enable live trading, move funds, change positions, or change external accounts. Broker/exchange accounts may be used only for read-only market-data access when the user asks for that setup.
- Do not invent config fields, strategy modes, metrics, provider behavior, WFA evidence, or UI features.
- Treat `strategy_run`, generated normalized snapshots, app payloads, and tests as the source of truth.
- If a result artifact is from an older contract and lacks fields required by current validation, call it stale and rerun with the current version instead of mixing old and new evidence.
- For public/GitHub guidance, assume runtime outputs, local configs, datasets, secrets, and broker credentials are not committed.

## Read Order

1. `AGENTS.md`
2. `README.md`
3. This `SKILL.md`
4. `references/runtime-architecture.md`
5. Load only the relevant reference below.
6. Inspect the actual config, payload, artifact, frontend component, or test before making a claim.

## Reference Map

- Runtime architecture and language boundary: `references/runtime-architecture.md`
- Agent model: `agents/lo2cin4bt_PM.agent.md` routes one `agents/lo2cin4btWorkAgent.agent.md` through the matching task skills; use `agents/lo2cin4btTradingRiskReviewAgent.agent.md` only for independent quant-risk review
- Task skills: `skills/lo2cin4bt-pm/`, `skills/lo2cin4bt-strategy-builder/SKILL.md`, `skills/lo2cin4bt-backtesting/`, `skills/lo2cin4bt-acceptance/`, and `skills/lo2cin4bt-performance-analysis/`
- Strategy authoring template and Strategy Building Blocks verdict flow: `references/strategy-authoring-template.md`
- README release acceptance criteria: `references/readme-acceptance-criteria.md`
- Beginner install and first successful run: `references/first-run.md`
- Supported indicator recipes and first-run strategy examples: `references/indicator-recipes.md`
- Complete computed-field operation catalog: `references/computed-field-building-blocks.md`
- Strategy config sections and field choices: `references/strategy-config-fields.md`
- Frontend page walkthroughs and what each page can/cannot prove: `references/frontend-pages.md`
- Metric and field dictionary: `references/metric-dictionary.md`
- API, chart payload, artifact, and AI review pack map: `references/payload-contract-map.md`
- Quant interpretation risks and evidence boundaries: `references/quant-interpretation-risks.md`
- Desktop troubleshooting: `references/troubleshooting.md`
- Contracts and schema index: `references/contracts-index.md`
- Workspace, GitHub upload, ignored output, and privacy boundary: `references/workspace-and-github-boundary.md`
- Done definition for this skill and documentation coverage: `references/acceptance-criteria.md`

## Core Workflows

### ProjectManager Routing

For project work or strategy authoring, load `agents/lo2cin4bt_PM.agent.md`, `agents/lo2cin4btWorkAgent.agent.md`, `skills/lo2cin4bt-pm/SKILL.md`, `references/runtime-architecture.md`. The WorkAgent loads the matching task skills before acting; do not create or route through family-specific agents. Strategy creation starts with a capability verdict before writing configs. Explain behavior from repo files, tests, configs, and saved artifacts.

### New User Setup

Read `references/first-run.md`. Use the [portable ZIP](../../docs/INSTALL.md#windows-portable-zip-path-a)
or [build from source](../../docs/INSTALL.md#building-from-source-path-b).
Open `lo2cin4bt.exe` with its sibling `engine_service_cli.exe`, check
`http://127.0.0.1:2424/api/app/health` and complete one local run.
A clean public clone may have empty ignored `workspace/runs/` and
`workspace/wfa/` folders. Run Center reads built-ins directly from
`backtester/contracts/strategy/examples/`. Custom WFA configs declare an
explicit repo-relative `strategy_run_path`.

### Strategy Creation

Read `references/strategy-authoring-template.md`, `references/strategy-config-fields.md`, `references/strategy-identity-and-summary.md`, `references/indicator-recipes.md`, and `references/computed-field-building-blocks.md`. First decide whether existing Strategy Building Blocks cover the request, then produce a capability verdict:

```text
supported | needs_clarification | unsupported_needs_new_building_block
```

Only write a runnable config after provider, typed execution/decision `BarSpec`, `data.bar_time` session model, universe, benchmark, entry/exit or allocation rules, fill timing, cost/slippage, workflow, and parameter domains are known and supported by current repo contracts. The AI must also write a specific `platform.display_label`, then derive the result-selector and strategy-logic previews from the completed config. For unsupported or undefined strategies, write no runnable config until building block code, tests, and quant safety metadata exist.

### Result Explanation

Read `references/frontend-pages.md`, `references/metric-dictionary.md`, and `references/quant-interpretation-risks.md`. Explain results in this order:

1. Config intent and workflow.
2. Data health, universe/provenance, benchmark, and truth warnings.
3. Strategy performance and risk metrics.
4. Portfolio holdings, rebalance, contribution, costs, and risk gates.
5. For multi-strategy compositions, open the saved result in **Strategy Allocation → Strategy Correlation Matrix**. Check `correlation_matrix.overlap_return_count` first, then compare return and drawdown correlations, the diversification ratio and Effective N using the [performance analysis guide](../lo2cin4bt-performance-analysis/SKILL.md#strategy-correlation-matrix).
6. Parameter Matrix or WFA evidence only when those artifacts exist.
7. Missing or unavailable fields as `not generated`, never as zero.

### Troubleshooting

Read `references/troubleshooting.md`. Check the extracted ZIP, gateway health, frontend build, port `2424`, Run Center config discovery, app registry, current payload JSON, and then source artifacts. Do not judge from screenshots alone.

For external features, check the declared calendar window before provider
access. With `XNYS`, `source.window.start` and the execution start cannot be
earlier than `2006-09-11`; the canonical failure is
`calendar_window_start_before_first_session`. Do not clamp or backfill the
window, and preserve the feature warm-up, availability, session alignment,
carry, and fill timing.

Keep requested score bounds, Rust effective bounds, and history/history_start
separate. For cold_start, retain the requested/effective scoring grid and flat
NAV waiting rows while an indicator is unavailable; do not move the effective
start to the first trade. For prehistory, permitted earlier data establishes
readiness only and creates no pre-score fills, NAV, or financial statistics.
Shared required raw coverage is not indicator readiness, and comparison-only
references must not narrow the strategy window. asof_available.v1 with
carry_policy = bounded_by_max_age may carry only within causal cutoff and max
age, preserving source time/identity; it is not an execution-price fallback or
publication proof.

Rust bounded-as-of and explicit evaluation policy are bounded capabilities.
On the supported sealed-v3 as-of route, Rust backtest and matrix readers
validate and retain effective_scoring_context.v1. WFA checks the supported IS
comparison set and selected OOS result separately. Mixed supported and legacy
sets, sets split across batches, and cash WFA as-of effective context are not
supported. This is not full strategy-family or end-to-end UI support.
Keep projection_admission.strict_coverage_status = unverified_expectations
unverified when publication expectations are unknown.

When the user wants a result visible in Metrics Overview, Parameter Matrix, Backtests,
Parameter Matrix, or WFA, the run must be app-managed. Prefer Run Center or the
app runtime API. Canonical artifacts belong to the run-scoped
`outputs/app/run_snapshots/<run_id>/managed_artifacts/` tree. Standalone tools
must use an explicit caller-owned output directory and must not recreate
module-specific folders under `outputs/`.

Monitor matrix runs in Run Center using the reported stage and progress.
Use the batch cancellation control to stop a run.

## Result retention and selected replay

Normal single backtests retain Full detail. On admitted routes, matrix and
perpetual WFA training candidates can retain Summary metrics and ranking; cash
WFA training uses Full artifacts. Selected OOS results retain Full. Any committed supported Summary candidate can request
Full replay through the existing shared batch queue. Replay uses the saved
resolved EngineRequest and sealed inputs, verifies the original financial
facts, and publishes only after validation. Cancel or input mismatch preserves
the source result. Summary has no retained NAV curve or journal. An older Full
without order/cycle projections reports those sections unavailable. Cash
Summary has no admitted public replay producer and must report unavailable.
Use explicit CONFIG retention only when the original capability preflight
admits it; never substitute an unsupported account model or retention mode.

## Closeout Checklist

- Cite files, configs, payload paths, tests, or artifacts used as evidence.
- State whether the action is local research only.
- State any stale artifact, missing output, benchmark mismatch, or survivorship/provenance risk.
- When teaching, give the next exact UI page or file the user should inspect.

## Outputs

- Implemented local change, runnable config, diagnosis, teaching response, or artifact-backed analysis.
- Validation evidence and any required repo-local or external report.

## Path Rules

- Product source and product skills: the current `<repo-root>`.
- Local runtime evidence: `Repo\outputs\app\` and ignored `Repo\workspace\` paths.
- Repo-local reports: `Repo\workspace\reports\agents\<agent_name>\`.
- Reports and memory: the PM packet's `repo_agent_report_path`.
- Never write generated runtime output into source module folders.

## Validation

Use the [native and frontend checks](../../docs/QUALITY_GATES.md) for the affected
components. For portable releases, run `.\scripts\verify_windows_portable.ps1`
from the source checkout.

Pass criteria: all selected tests pass, the current runtime architecture is cited, and no retired agent or runtime path is introduced.

Fail action: stop closeout, report the failing contract or test, and repair the shared structure rather than adding a case-specific exception.

## Report Requirements

Record scope, architecture decisions, changed paths, validation commands and results, unresolved risks, and a semantic before/after summary. Append reusable decisions to the assigned `memory.jsonl` only after evidence exists.

## 內建 WFA 固定參數

內建 WFA 可引用 `backtester/contracts/strategy/examples/wfa-support/` 的專用策略設定；保留普通回測策略及參數矩陣。確認引用、資產、日期、本金、成本及固定參數後才執行，結果須分開報告實際 OOS 窗、無成交／未定義指標與績效門檻。若選參已參考測試期，應明示其研究限制。

## Current Contract Reference

Use `skills/lo2cin4bt/references/runtime-architecture.md` for built-in discovery, Rust account authority, archived Binance constraints, frozen WFA submission, native benchmark, and the Metrics Overview selector.
