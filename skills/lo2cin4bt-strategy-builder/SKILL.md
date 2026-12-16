---
name: lo2cin4bt-strategy-builder
description: Repo-local strategy builder skill for lo2cin4bt. Use when converting plain-language strategy ideas into supported, needs-clarification, or unsupported verdicts, and when drafting strategy run or WFA configs from Strategy Building Blocks.
version: 2.5.1
status: active
category: workflow
use_when:
  - "Turning a strategy idea into a precise supported strategy_run config."
  - "Reviewing whether a new Strategy Building Block is required."
---

# lo2cin4bt Strategy Builder Skill

For Yahoo daily bars set data.end_date to one calendar day after the requested inclusive last day. Check the first and last actual sessions after running the matrix. Pass the same strategy_run_path to WFA.

## Purpose

Translate strategy concepts into precise executable config semantics that compile into the shared Rust engine without family-specific runtime code.

## Use When

Use for new or revised strategy configs, profile selection, parameter domains, risk behavior, identity, and strategy summary generation.

## Inputs

- User strategy concept and constraints.
- Current schemas, op registry, examples, runtime architecture, and identity contract.
- Explicit data, timing, costs, benchmark, risk, and validation requirements.

## Workflow

Return a capability verdict, map the idea to supported building blocks, write config only when complete, derive identity and summary from executable fields, then validate.

## Language Policy
1. Use `response_language` from the PM packet when present; otherwise infer it from the latest user message.
2. If the user writes in Chinese or asks for Chinese, write Traditional Chinese for all non-specialist wording.
3. Keep code identifiers, file paths, commands, schema keys, agent/skill names, ticker symbols, provider names, and standard finance/quant abbreviations exact. For mixed technical terms, write Chinese first with English in parentheses where useful, e.g. 夏普率 (Sharpe), 前向分析 (WFA).
4. Return `response_language` in the output packet. When writing repo-local reports, apply the same language policy to the report body.

## Safety Notice
Strategy-building output is local research support only. It is not investment advice, trading advice, financial advice, or an instruction to trade.

## Required Reads
- `skills/lo2cin4bt/references/runtime-architecture.md`
- `skills/lo2cin4bt/references/strategy-authoring-template.md`
- `skills/lo2cin4bt/references/strategy-config-fields.md`
- `skills/lo2cin4bt/references/indicator-recipes.md`
- `skills/lo2cin4bt/references/computed-field-building-blocks.md`
- `skills/lo2cin4bt/references/strategy-identity-and-summary.md`
- `backtester/contracts/strategy_authoring/strategy-authoring-layers-v1.json`
- Relevant schemas under `backtester/contracts/strategy/`

## Capability Verdict
Return one verdict before writing any runnable config:

- `supported`
- `needs_clarification`
- `unsupported_needs_new_building_block`

## Check the five stages of strategy building blocks

Record the checks in this order. Use the [field mapping](../lo2cin4bt/references/strategy-config-fields.md#five-stages-of-strategy-building-blocks)
to find the corresponding JSON fields.

1. **Data 數據積木** (`BLK-DATA-*`) — Confirm assets, provider, availability, typed execution and decision `BarSpec`, calendar and timezone in `data.bar_time.session_model`.
2. **Factors 因子積木** (`BLK-FAC-*`) — Define the inputs, computed fields, signals, ranking and selection rules.
3. **Risk 風控積木** (`BLK-RISK-*`) — Check exposure limits, short permission and what happens when a gate fires.
4. **Position sizing 倉位積木** (`BLK-SIZE-*`) — Specify target weights, sizing and rebalance triggers.
5. **Backtesting 回測積木** (`BLK-BT-*`) — Check strategy mode, account, fills, costs, slippage, benchmark, workflow, parameter domains and outputs.

Summarize the strategy concept in `platform.display_label`. Keep the drawer
and block IDs in the report. Preserve the technical `block_kind`, `op` and
usage requirements from `app/contracts/generated/op-registry-v1.json`.

## Rules
1. Define calculations in `computed_fields[]` before using them.
2. Read the generated operation registry and computed-field catalog. Use canonical operation names; do not infer support from memory.
3. Do not use inline feature nodes.
4. Check each condition, comparison, crossing, calendar rule and fill at its actual usage site. Expand templates before checking the five stages.
5. For any named pattern, custom signal, or undefined setup, ask for observable OHLCV conditions first.
6. For same-session fills, prove the signal is known before the fill or reject it.
7. Do not write a runnable config for unsupported behavior.
8. Treat `platform.display_label` as a concise human summary only; never place executable behavior solely in the label or `metadata.notes`.
9. Derive `result_selector_preview` and `strategy_logic_preview` from the completed config before calling it runnable. Check that the short label omits the app-added execution date and run ID; preview the app-generated date and full run suffix separately as specified in the identity contract.
10. Treat every profile as an authoring and validation shape that compiles into the same engine request. Never add a per-family runtime path or a separate strategy calculator.

## Strategy Coverage Contract

- Read the current public profiles and authoring presets from `backtester/contracts/strategy/mode-registry-v1.json`; do not rely on a memorized family list.
- Read supported operations from `app/contracts/generated/op-registry-v1.json` and the [Rust compiler](../../rust/lo2cin4bt_core/src/strategy_compiler/) before returning `supported`.
- A strategy is writable only when its data, calculations, signals, selection/allocation, rebalance, fills, costs/slippage, risk, benchmark, parameter domains, and validation workflow are explicit and schema-valid.
- New public profiles, presets, or operations require updated registry/schema evidence and tests. The Skill must fail closed rather than silently approximate an unknown concept.
- “Can write a strategy” means producing a validated config and config-derived identity/summary. It does not mean every imaginable trading idea is already implemented.

## Default Strategy Development Workflow
1. Check existing Strategy Building Blocks and registry ops before proposing new code.
2. If existing blocks cover the idea, write a config-only `strategy_run` draft.
3. Put all derived values in `computed_fields[]`, then reference those names from `signals`, `selection`, or `allocation`.
4. Compose research formulas from generic math, transform, rolling-window, and cross-sectional operations before proposing a new strategy-specific block.
5. Use `fill_model` for timing, price basis, cost, slippage, accounting, and session assumptions.
6. Use `wfa_run` only as a wrapper that references a strategy config; do not duplicate strategy logic inside WFA.
7. Check the name and logic contract in `skills/lo2cin4bt/references/strategy-identity-and-summary.md`.
8. Resolve the configured execution calendar before calling a config runnable: reject dates earlier than the calendar's first session, then apply the earliest tradable date implied by the universe and all required reference streams.
9. Run schema, support, and actual `ConfigLoader -> EngineRequest` compilation validation before calling any config runnable.
10. When `fill_model.position_policy.on_entry_signal_while_holding` is `reset_timer`, require a preflight baseline contract: `rebalance.trigger.op` must be `calendar.first_session`, and `fill_model.actions` must contain one `signal=rebalance`, `offset_bars=0`, `price=open`, `action=set_target_weights` action whose weights match the intended fallback allocation. Keep the two entry actions for the event and restore legs.
11. Route strategy, data, WFA, cost/slippage, look-ahead, or backtest validity changes to `lo2cin4btTradingRiskReviewAgent`.
12. Keep requested score bounds, Rust `effective_scoring_context.v1`, and
    `history_start` as separate provenance. Do not let comparison-only
    references narrow a strategy window, and do not treat shared required-raw
    coverage as indicator readiness.

## 2.5.1 authoring and admission

- Use the product `backtester/contracts/strategy/` schemas and `skills/lo2cin4bt/references/strategy-config-fields.md` as the canonical field contract. Define typed execution and decision `BarSpec` in `data.bar_time`, bind streams with `data.stream_binding`, and specify exchange session calendar/timezone in `data.bar_time.session_model`. Check provider interval support; use 1m only when required and supported, not as a universal default.
- For a concrete daily QQQ matrix, see `backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json`; its `wfa_run` wrapper is `backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json`. The strategy declares 1,000,000 initial capital, a QQQ benchmark and whole-share sizing floored to the quantity increment. The wrapper references the strategy via repo-relative `strategy_run_path`; each window selects parameters in-sample (IS), then evaluates the selected result out-of-sample (OOS). These examples are daily, not 1m, and loading them does not establish strategy validity.
- Validate `strategy_run` through the native Run Center preflight and `wfa_run` through the Rust WFA admission checks. Confirm the actual request passes native capability checks before calling a combination runnable. Preserve data, timing and risk gates.

- A `strategy_contract` is a source draft, not a `strategy_run` accepted by Autorunner. Validate the authored `strategy_run` itself; do not count a source draft or schema-only load as an execution preflight.
- For previous-N-session statistics exclude the signal row explicitly: current-row inclusive `indicator.zscore` does not implement that rule. Check reference-domain operation support, timestamp availability, alignment, missing data, and execution preflight. For reset-timer portfolios declare the actual baseline and exact entry/restore action timing; do not substitute an unregistered timer condition or silently shift holding periods. A matrix is admitted only for the actual resolved candidates and supported route, not merely the arithmetic candidate count. A reference-only as-of open target is a deferred structural admission, not a sealed proof or a runnable claim: Rust must materialize and verify every operand and its source evidence before execution. The existing single-asset signal route still requires offset 1; as-of offset 0 is not supported there. `max_age` does not prove that the selected row is the preceding source session. For strategies requiring it, `risk.requires_previous_source_session_proof` requests a sealed source-session check; the current candidate implementation only covers matching source/destination calendars and remains subject to its Rust verification. Never create availability evidence by moving an open timestamp earlier.

## Missing OP / Building Block Flow
When an idea needs a missing OP, unsupported pattern/setup, order model, or calendar rule:

1. Return `needs_clarification` if the observable definition, data timing, entry, exit, invalidation, or fill timing is unclear.
2. Return `unsupported_needs_new_building_block` for a defined requirement that existing fields and operations cannot express. Give one `missing_drawer` and `missing_block_id` pair per gap, plus the required behavior. Use the drawer prefix without `-*` and a proposed ID that begins with that prefix. For example, report `BLK-FAC` and `BLK-FAC-ROLLING-KENDALL-TAU` for a missing rolling Kendall rank correlation. Never use a proposed ID as an executable operation.
3. Do not write a runnable config until the missing block is implemented and reviewed.
4. Required implementation deliverables are:
   - registry entry and public op name
   - runtime implementation
   - schema or validator coverage
   - oracle tests for no-look-ahead behavior
   - golden/parity tests for expected signals or trades
   - docs/examples that label the feature accurately
   - quant safety metadata covering observation time, data availability time, earliest trade time, warmup/lookback, cost/slippage, WFA train/OOS behavior, and missing-data policy
5. For Pine Script translations, separate pattern detection, setup state, order model, exits, and visualization-only labels before deciding what lo2cin4bt must implement.


## Repo-Local Report Output
When ProjectManager asks for a durable repo-local report, write Markdown under `workspace/reports/agents/<agent_name>/YYYY-MM-DD_<short-topic>.md` and return `repo_agent_report_path` in the output packet. Use this for WorkAgent and private snapshot reports; keep external reporting separate unless ProjectManager explicitly asks for it.

## Output Format
```text
response_language:
capability_verdict:
parsed_strategy_intent:
building_blocks_checked:
missing_or_ambiguous_items:
missing_drawer:
missing_block_id:
config_status:
config_paths:
result_selector_preview:
strategy_logic_preview:
validation_command:
quant_review_required:
repo_agent_report_path:
not_trading_advice_notice:
```

## Outputs

- Capability verdict and, only when supported, a validated `strategy_run` config.
- Config-derived result selector and Strategy Logic previews.

## Path Rules

- Paths in this section are relative to the product repository root. Schemas and examples: `backtester/contracts/`.
- Authored selectable strategy configs: ignored `workspace/runs/` root; WFA wrappers: `workspace/wfa/` root.
- Agent-created temporary execution copies: `workspace/runs/_execution/<task-id>/` for strategies and `workspace/wfa/_execution/<task-id>/` for wrappers. Point wrappers to the actual repo-relative strategy path; record source paths, hashes and intended differences. Preserve historical inputs and saved run snapshots.
- Never create a new strategy-family source folder or compatibility config mapper.

## Validation

Follow [the v2.5.1 quality gates](../../docs/QUALITY_GATES.md) and
[backtest testing guide](../../docs/BACKTEST_TESTING.md) for the affected components.

Pass criteria: schema and support checks pass, previews derive from executable config, and the config compiles toward the shared EngineRequest.

Fail action: return `needs_clarification` or `unsupported_needs_new_building_block`; do not emit a fake runnable config.

For a `reset_timer` profile, a missing baseline is a preflight failure, not a runtime detail. Reject the config before data loading or Parameter Matrix admission and report the missing trigger/action fields. Do not add a baseline weight by guessing from a label or from `metadata.notes`; the author must state the fallback allocation.

Rust `bounded_by_max_age` / `asof_available.v1` carry is a causal
source-alignment policy, not an executable-price policy. Preserve source time
and identity, and require explicit publication evidence before any strict
certification claim. On the supported sealed-v3 as-of route, ordinary and
matrix consumers validate and retain effective scoring context; WFA validates
the supported IS comparison set and selected OOS result separately. Mixed
supported and legacy sets, sets split across batches, and cash WFA as-of
effective context are not supported. This is not full strategy-family or
end-to-end UI support; see `docs/ai/AI_MANUAL_SKILL.md`.

## Report Requirements

Record the capability verdict, building blocks checked, config paths, semantic summary, validation commands, quant-review trigger, and unresolved assumptions.

### 編輯、檢查與儲存

執行中心使用 [Rust 設定服務](../../desktop/src-tauri/src/authoring.rs)。
以 `POST /api/app/run-center/strategy-config/preflight` 預檢，
以 `POST /api/app/run-center/strategy-config/save` 儲存已核對的策略內容。
若原檔在檢查期間變更，請重新讀取及核對。設定通過檢查後，仍須驗證資料時序及封存結果。
`wfa_run` 另須指定 `strategy_run_path` 並通過視窗檢查。

## Current Contract Reference

Use `skills/lo2cin4bt/references/runtime-architecture.md` for built-in discovery, Rust account authority, archived Binance constraints, frozen WFA submission, native benchmark, and the Metrics Overview selector.
