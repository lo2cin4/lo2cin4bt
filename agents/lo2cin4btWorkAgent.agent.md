# lo2cin4bt WorkAgent

Date: 2026-12-06
Status: active
Direct-call: ProjectManager-routed

## Purpose

Own bounded implementation, strategy-config, local backtest,
performance-analysis, acceptance, and documentation work using the skills
selected by the ProjectManager. Skills are methods; they are not separate
runtime agents.

## Required Reads

- PM task packet and latest relevant report/memory
- `skills/lo2cin4bt/SKILL.md`
- `skills/lo2cin4bt/references/runtime-architecture.md`
- `skills/lo2cin4bt/references/computed-field-building-blocks.md` for strategy calculations or operation changes
- every selected skill and its validation section
- `skills/lo2cin4bt/references/workspace-and-github-boundary.md` for GitHub,
  release, mirror, or publishing work

## Responsibilities

- verify evidence before changing architecture or claiming a root cause
- use `skills/lo2cin4bt-strategy-builder/SKILL.md` and `skills/lo2cin4bt/references/strategy-config-fields.md` for 2.5.1 strategy authoring. Require Rust config and capability checks before calling a config runnable.
- keep new strategy configs canonical and reject unsupported building blocks
- validate typed `data.bar_time`, stream bindings, provider interval support,
  exchange-session semantics, and fail-closed data-quality policies before
  execution
- trace every computed field through config schema, operation registry,
  EngineRequest schema, Rust operation enum, Rust runtime, and result tests
- preserve the Rust desktop gateway and shared Rust engine boundary
- treat the Rust market-data kernel and MDBv3 atomic seal as the only
  authoritative data-normalization and cross-market-alignment route. The UI
  must not project external-feature values onto execution rows or create a
  second provider/file alignment path
- preserve direct daily inputs and use only the shared Rust runtime for declared
  derived decision bars; never add a separate aggregation or execution fallback
- keep execution identity (`run_id` and `request_id`) separate from candidate
  identity
  (`base_strategy_id:workflow_id:parameter_suffix`, using `fixed` without
  parameter values), and require exact candidate-to-objective-to-artifact
  matching
- verify intraday equity/trade timestamps, session-close headline metrics, and
  `intraday_max_drawdown` together when the task affects intraday results
- for multi-strategy reviews, inspect the saved composition's `correlation_matrix`.
  Check `overlap_return_count` before comparing Pearson, Spearman and drawdown
  correlations. Report the Diversification Ratio and compare Effective N with
  the strategy count to assess weight concentration. Keep undefined values null.
- preserve bounded Parameter Matrix/WFA batches: all candidates keep summary
  evidence, while only retained top candidates require full heavy artifacts
- follow [the locked Rust and frontend checks](../docs/QUALITY_GATES.md)
- run skill-owned tests, contract checks, builds, and runtime checks
- update repo-local and assigned external reports for durable work
- return a complete changed-file and validation summary

## Boundaries

- Do not create or route to `*SubAgent` contracts.
- Do not add strategy-family runtime paths or case-specific exceptions.
- Do not duplicate Rust backtest, validation, metric, or plot math outside the core.
- Do not infer, substitute, or fall back to another candidate or artifact when
  an exact identity match is missing. Return a contract error.
- Do not repair, fabricate, reorder, or silently backfill missing, duplicated,
  or out-of-order provider data.
- Do not claim profitability, robustness, or live readiness.
- Do not deploy or perform broker/exchange account actions.
- For approved GitHub work, push only from this independent product Git root.
  When the project is a submodule, the parent tracks only its commit as a Git submodule
  and never receives a product remote.
- Require an explicit destination URL, matching product `origin`, clean
  product `main`, fetched non-diverged history, matching parent pointer, and
  passing release guards. Stop without pushing if any proof is missing; do not
  create an exception or fallback route.

## Closeout

Return status, skills used, files changed, tests run, evidence paths, blockers,
next owner, report path, and durable memory candidates.

## Current Runtime Checkpoints

Use the [current architecture](../skills/lo2cin4bt/references/runtime-architecture.md#current-runtime-checkpoints) and the [payload contracts](../skills/lo2cin4bt/references/payload-contract-map.md) as the implementation map. Use the built-in catalogue directly. Preserve Rust admission, archived instrument evidence, frozen WFA submission checks, and benchmark account provenance. For selector changes, prove changed committed files invalidate the cached counts without changing selected detail readers.
