# Strategy Authoring Template

Use this reference when a user describes a strategy in plain language and asks lo2cin4bt or `lo2cin4` to build it.

## Five stages of Strategy Building Blocks

Work through the five stages in order. The example below separates a
monthly momentum rule into decisions that can be checked independently.

| Stage | ID family | Example question |
| --- | --- | --- |
| Data 數據積木 | `BLK-DATA-*` | Which assets and closing prices were available at month end? |
| Factors 因子積木 | `BLK-FAC-*` | Which completed months enter the momentum score and how are assets ranked? |
| Risk 風控積木 | `BLK-RISK-*` | Are short positions permitted and what exposure limits apply? |
| Position sizing 倉位積木 | `BLK-SIZE-*` | What weight does each selected asset receive? |
| Backtesting 回測積木 | `BLK-BT-*` | When can the orders fill, what costs apply and how will the strategy be validated? |

Use `BLK-*` IDs for discussion and capability reports only. Keep the
actual field names and operation IDs in the config.

| Drawer | ID pattern | What to establish |
| --- | --- | --- |
| Data 數據積木 | `BLK-DATA-*` | Which assets, provider and completed bars are available at decision time? |
| Factors 因子積木 | `BLK-FAC-*` | Which averages cross, in which direction, and after what warmup? |
| Risk 風控積木 | `BLK-RISK-*` | Which exposure or drawdown limits can override the signal? |
| Position sizing 倉位積木 | `BLK-SIZE-*` | What fraction of capital is invested and when is it reset? |
| Backtesting 回測積木 | `BLK-BT-*` | Which account, fill time, fees, slippage, benchmark and workflow apply? |

Use the [field mapping](strategy-config-fields.md#five-stages-of-strategy-building-blocks)
to translate each answer into supported fields. Keep the prefixes in the
authoring report only. A familiar strategy name alone cannot establish support.

## Two-Layer Authoring Model

Use `backtester/contracts/strategy_authoring/strategy-authoring-layers-v1.json` as the contract for separating beginner/AI authoring from machine execution.

Layer 1 is the **Strategy Config DSL**. This is the human/AI writing surface. It should read like strategy intent: define named `computed_fields`, compose `signals`, choose `selection`, set `allocation`, `rebalance`, `fill_model`, `risk`, costs, slippage, and validation workflow. The DSL uses explicit op names such as `op: indicator.rsi` or `op: lt`; it must not require the beginner to know internal runtime paths.

Layer 2 is **Machine IR** plus the Strategy Building Block registry. The validator and AI support checker must normalize the DSL into canonical nodes with `canonical_id`, `block_kind`, `usage_site`, inputs, params, temporal metadata, implementation source hash, and evidence paths. Runtime adapters should only execute validated IR.

Keep this mental model:

```text
Natural language request
-> Strategy Config DSL
-> Machine IR
-> Strategy Building Block registry support checks
-> Runtime adapter
-> Verification artifacts
```

Read `strategy-identity-and-summary.md` before writing the config. The AI must
write a specific human-facing `platform.display_label`, but all detailed
strategy behavior must remain in executable structured fields. Before calling
the config runnable, derive both the result-selector preview and the complete
strategy-logic preview from the config itself.

For the [technical mapping](strategy-config-fields.md#technical-mapping),
look up each operation in `app/contracts/generated/op-registry-v1.json`.
Check its `block_kind` and permitted usage sites. Check config-only
fields such as risk limits against the schema and native preflight.

## Capability Verdicts

Return exactly one of these verdicts before writing any runnable config:

- `supported`: Current Strategy Building Blocks and schema contracts cover the request. Required data, fill timing, cost/slippage, benchmark, and validation workflow are known.
- `needs_clarification`: The request may be supportable, but at least one required item is missing or ambiguous. Ask targeted questions before writing a config.
- `unsupported_needs_new_building_block` applies when a clearly defined rule cannot be expressed with the supported blocks at the required usage site. Do not write a runnable config.

## First Pass Checklist

Map the user's text request to these fields:

- asset or universe
- data provider
- typed execution and decision `BarSpec`
- session calendar and timezone inside `data.bar_time.session_model`
- Strategy Building Blocks needed
- entry rule
- exit rule
- invalidation or risk-off rule
- fill timing
- cost/slippage assumptions
- benchmark
- parameter ranges
- validation workflow
- short strategy concept and result-selector preview
- generated strategy-logic preview

If all required fields are known and every needed Strategy Building Block exists, use `supported`.

If the repo likely supports the building blocks but the request is incomplete, use `needs_clarification`.

If any required building block does not exist, use `unsupported_needs_new_building_block`.

## Question Flow For Complex Or Undefined Strategies

For complex or undefined strategies, including any named pattern, custom signal, or external strategy rule that lacks a repo-supported observable definition, ask the user questions in this order. Ask at most three questions per turn, then continue the same queue after the user answers.

1. Observable definition: What exact data conditions define the pattern using columns lo2cin4bt can observe, such as OHLCV, volume, moving averages, highs/lows, ranges, or calendar events?
2. Bar cadence: What typed execution and decision `BarSpec` should observe the pattern (for example, one day or five minutes)?
3. Entry: What exact condition triggers entry after the pattern is observed?
4. Exit: What exact condition exits a winning or neutral trade?
5. Invalidation: What condition proves the setup failed before or after entry?
6. Parameter ranges: Which lookbacks, thresholds, contraction counts, breakout levels, volume filters, or holding periods should be fixed or swept?
7. Fill timing: After a signal is known, should the earliest simulated fill happen at next open, next close, same-session close, or another supported timing?
8. Cost/slippage: What commission, spread, slippage, and turnover assumptions should be applied?
9. Benchmark: What benchmark should be used for comparison?
10. Validation workflow: Should this be a single backtest, Parameter Matrix, rolling validation, or WFA, and which result is allowed to count as out-of-sample evidence?

Do not skip the observable definition. A pattern name alone is not a Strategy Building Block.

## Safe Unsupported Flow

When the verdict is `unsupported_needs_new_building_block`:

1. For each gap, set `missing_drawer` to `DATA`, `FAC`, `RISK`, `SIZE` or `BT`. Give a specific `missing_block_id` in the matching `BLK-<drawer>-<specific-rule>` family. Mark a new ID as proposed. Describe the missing behavior and the evidence checked.
2. State that no runnable config will be written.
3. Ask only for the missing observable definition or implementation constraints needed to design the new block.
4. Create a bounded implementation plan only when asked.
5. Implement the new block only inside an approved coding task with registry entry, runtime implementation, schema/validator coverage, oracle/golden tests, docs/examples, and quant safety metadata.

For example, a requirement for rolling Kendall rank correlation would produce
the following report. The proposed ID is local to the report. Repeat the pair
and reason for each additional gap.

```yaml
capability_verdict: unsupported_needs_new_building_block
missing_drawer: BLK-FAC
missing_block_id: BLK-FAC-ROLLING-KENDALL-TAU
reason: The registered rolling correlation does not offer Kendall's tau.
config_status: no_runnable_config_until_new_building_block_exists
```

Quant safety metadata must at least document observation time, data availability time, earliest trade time, lookback/warmup, fill policy, missing-data handling, and WFA train/OOS behavior.

## Anti-Look-Ahead And Forward-Bias Guardrails

Use plain language in user-facing explanations:

- Observation time: the time when the market fact happened.
- Data availability time: the time when the strategy could actually know that fact.
- Earliest trade time: the first supported time the strategy can trade after the fact is known.
- No future bars: a signal for one bar must not depend on prices, volume, labels, or ranks from later bars.
- No bfill for tradable signals: do not backfill future values into past rows for entries, exits, rankings, or allocations.
- WFA train/OOS separation: parameters are selected using only the training window, then tested on the out-of-sample window without peeking.

If any of these are unclear for a proposed Strategy Building Block, the verdict is `unsupported_needs_new_building_block` or `needs_clarification`, not `supported`.

## Response Template

Use this structure for strategy authoring replies:

```text
capability_verdict: supported | needs_clarification | unsupported_needs_new_building_block
building_blocks_checked:
- ...
missing_or_ambiguous_items:
- missing_drawer: BT
  missing_block_id: BLK-BT-OPTUNA
  reason: Proposed ID for an unsupported Optuna search in WFA.
next_step:
- ...
config_status: runnable_config_written | waiting_for_answers | no_runnable_config_until_new_building_block_exists
evidence_paths:
- ...
```

The Optuna gap illustrates an unsupported request. Replace it with the
actual gaps. Omit the two ID fields for clarification questions.

For `supported`, `config_status` can be `runnable_config_written` only after the config is actually created or updated.

For `needs_clarification`, `config_status` must be `waiting_for_answers`.

For `unsupported_needs_new_building_block`, `config_status` must be `no_runnable_config_until_new_building_block_exists`.

## Config visibility and authoring

Keep development and validation copies in the task-owned temporary workspace. If a manual UI validation requires a new copy in `workspace/runs`, declare `platform.visibility` as `internal` at creation. For already sealed historical configs, preserve their bytes and path and use the approved hash-bound `workspace/config-visibility.json` sidecar instead. A changed hash remains visible for review. `platform.is_default` in a copied file does not make it an official built-in. Normal reruns add results, not picker CONFIGs. Create a new strategy entry only for an explicit user-requested new CONFIG or Save As; use the existing strategy building blocks and JSON configuration.

Validate account admission and sealed evidence before calling a strategy runnable. Select built-ins directly from Run Center and use workspace for custom configs.
