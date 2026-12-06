# Strategy Identity And Summary Contract

Use this contract whenever an AI agent creates, reviews, runs, or explains a
`strategy_run` config. It keeps the short result name and the detailed strategy
logic tied to the same executable source without duplicating strategy behavior
in prose.

## Source Of Truth

The user's natural-language request is an authoring input, not a runtime
contract. The Strategy Builder must translate it into a complete
`strategy_run` config. After validation, the normalized config and the
app-managed `outputs/app/run_snapshots/<run_id>/strategy_run.json` snapshot are
the source of truth.

The frontend does not ask an AI to rename or reinterpret a completed run:

```text
user request
-> AI-authored strategy_run
-> validator and normalizer
-> immutable run snapshot
-> deterministic result name and strategy-logic projection
```

## Authoring The Short Name

Set `platform.display_label` using this shape:

```text
<assets> | <strategy concept> | <provider>
```

Example:

```text
VOO-GLD | 90D Momentum 250D SMA Filter | yfinance
```

Rules:

- `<assets>` must agree with `universe.symbols`; use ticker symbols, not
  `MULTI`, `Portfolio`, or a strategy-family name.
- `<strategy concept>` must summarize the distinguishing decision rule in plain
  language. Prefer `Daily SMA Cross`, `90D Momentum 250D SMA Filter`, or
  `Monthly Pair Spread Same Session` over generic labels such as `Factor`,
  `Selection`, `Multi-Leg`, or `Strategy`.
- `<provider>` must agree with `data.provider`.
- `platform.run_type` separately describes authoring intent such as `example`,
  `test`, or `production`; it is not duplicated inside `display_label`.
- Do not include `Backtest`, `Workflow`, run type, the app-added execution date, `run_id`,
  `Parameter Matrix`, or `Single Backtest`. The application adds execution
  identity and run-type badges itself.
- Keep `metadata.strategy_id` as a stable machine slug. Do not use it as the
  human-facing strategy name.
- The short name never controls execution. If it disagrees with the structured
  fields, the structured fields remain executable truth and the config must be
  revised before acceptance.

## Runtime Candidate Identity

`metadata.strategy_id` is the stable base slug. Every executable candidate then
uses exactly one three-segment runtime identity:

```text
base_strategy_id:workflow_id:parameter_suffix
```

- Fixed or otherwise parameterless candidates use `fixed` as
  `parameter_suffix`.
- Parameter suffix keys are sorted and values are deterministically slugged.
- Python result `strategy_id`, EngineRequest `strategy.strategy_id`, Rust
  `candidate_id`, artifact `Backtest_id`, Matrix/WFA rows, API payloads, and
  frontend selectors must carry the same candidate value.
- EngineRequest separately preserves `strategy.base_strategy_id`; reverse
  projection restores this base slug to `metadata.strategy_id`.
- Empty IDs, malformed segments, duplicate IDs, mismatched workflow/base/suffix,
  and artifact identity disagreement are contract errors. No layer may invent,
  rename, deduplicate, or silently fall back to another identifier.

The result selector is generated as:

```text
<execution date/time> | <assets> | <strategy concept> | <provider> | <workflow/parameters> | #<run suffix>
```

The app adds the execution date or time once and displays the complete run ID suffix after `#`. It removes the leading `YYYYMMDD_` only from the displayed suffix; full run and candidate IDs, links, and saved filenames remain unchanged. Assets and the strategy concept come from the reviewed config, and the workflow or parameters come from structured runtime fields. The display label itself must not contain the app-added execution date or run ID.

For example, `QQQ | Daily SMA Cross | yfinance` can appear as `2026-11-07 09:44 | QQQ | Daily SMA Cross | yfinance | short_ma: 20–50 | #35add7a2b908`. The author previews the identity from the config and checks that no date or run ID was inserted into the short label. A date that is genuinely part of the strategy concept remains part of that concept; do not strip dates from arbitrary historical names.

## Authoring Detailed Strategy Logic

Do not write a second free-text strategy description for the frontend. Encode
the complete strategy in structured fields:

- `universe.symbols`: tradable assets
- `computed_fields`: indicators and derived values
- `signals`: entry, exit, state, and conflict rules
- `selection`: eligibility, ranking, and top-N rules
- `allocation`: target weights and cash policy
- `rebalance`: schedule or event trigger
- `fill_model`: timing, price, ordered actions, position policy, costs, slippage
- `risk`: position, exposure, shorting, and risk-gate limits
- `parameter_domains`: fixed search ranges

The app normalizes the config and deterministically projects these fields into
the Strategy Logic panel. `metadata.notes` may explain research context but
must not contain behavior that is absent from the executable fields.

## Required Strategy Builder Preview

Before calling a config runnable, return both:

```text
result_selector_preview:
  <execution date/time when available> | <assets> | <strategy concept> | <provider> | <workflow/parameters> | #<run suffix when available>
strategy_logic_preview:
  universe: ...
  indicators: ...
  signals/selection: ...
  allocation/rebalance: ...
  execution actions: ...
  costs: ...
  risk: ...
  parameter domains: ...
```

Before a run exists, show execution date and run suffix as placeholders; do not invent them. After a run, the app derives those fields from the actual execution identity.

The preview must be derived from the config just written, not copied from the
original user message. If the preview cannot reproduce the user's strategy
precisely, return `needs_clarification` or revise the config.

## Validation Checklist

- `platform.display_label` follows the canonical three-part authoring shape
  (`assets | strategy concept | provider`); run type is separate metadata.
- Assets and provider agree with their structured fields.
- The strategy concept is specific and contains no generic family-only label.
- No executable rule exists only in `display_label` or `metadata.notes`.
- The normalized strategy-logic preview includes universe, decision,
  allocation, execution, costs, risk, and parameters where applicable.
- After an app-managed run, `/api/app/metrics/runs` shows the expected selector
  identity and the run snapshot contains the exact reviewed config.

Keep the result selector lightweight. `candidate_count` is the explicit count of saved candidates. `single_candidate_parameters` summarizes a single candidate. Detail readers still require an exact candidate identity.
