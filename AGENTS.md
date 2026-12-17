# lo2cin4bt AI Agent Guide

Use this file as the first instruction page when an AI CLI or AI IDE assistant
is helping with this repository.

## Ground Rules

- Read `README.md`, `skills/lo2cin4bt/SKILL.md`, and
  `docs/ai/AI_MANUAL_SKILL.md` before creating configs, changing code, or
  explaining app behavior.
- Treat repository files as the source of truth. If you add outside finance,
  quant, or engineering context, label it as external context or AI inference.
- Keep user-editable examples under `workspace/`.
- Do not commit runtime outputs, logs, caches, local `.env` files, broker
  credentials, API keys, or generated verification artifacts.
- New strategy examples should use `strategy_run` unless a test explicitly
  covers compatibility behavior.
- User-facing naming follows `docs/NAMING.md`. Use Historical Universe Constituents / 歷史成分股 for date-aware universe constituent tables.

## Language Policy

- Detect the response language from the latest user message unless the user explicitly asks for another language.
- If the user writes in Chinese or asks for Chinese, answer in Traditional Chinese.
- In Traditional Chinese responses, translate all non-specialist wording. Keep code identifiers, file paths, commands, schema keys, agent/skill names, ticker symbols, provider names, and standard finance/quant abbreviations exact; use Chinese first with English in parentheses when helpful.

## Factor & ML Research in v3.0.0

- Open **Factor & ML Research** at `/factors` for offline synthetic BTC or
  US ETF demos. For custom JSON follow the [research guide](docs/ai/AI_MANUAL_SKILL.md#factor--ml-research).
  Check `pit_data.v1` availability and the sealed `factor_table.v1` inputs.
- Inspect `alpha_signal.v1` and the exact study ID. Keep the same vault for
  retries. A receipt means the holdout has been consumed. Separate development
  diagnostics from frozen holdout scores and full-period cash performance.
- MDI, MDA and SFI measure tree gain, permutation loss and single-factor
  performance. DSR adjusts for trials, PBO checks selection reversals and
  FDR adjusts for multiple tests. Report missing evidence as unavailable.

## Useful Entry Points

- For Windows research from the extracted ZIP, read its own `AGENTS.md` and
  `docs/ai/AI_MANUAL_SKILL.md`. Run `.\lo2cin4bt.exe --research workspace/runs/NAME.json`
  directly, then the corresponding `workspace/wfa/NAME.json`. No desktop or server is needed.
  For Yahoo daily bars add `--through YYYY-MM-DD` with the requested inclusive last day.
  Set `data.end_date` to the following calendar day. Verify actual dates before submitting WFA.

- Launch the extracted v3.0.0 Windows x64 ZIP with `.\lo2cin4bt.exe`.
  Keep `engine_service_cli.exe` beside it. Both the gateway and the engine
  are pure Rust. The interface uses TypeScript and React.
- For a Windows source checkout, follow [the build guide](docs/INSTALL.md#building-from-source-path-b).
  Use Rust 1.96.0 and Node.js 24. Keep Cargo targets outside the checkout
  in `../.cache/rust-target` for core and `../.cache/tauri-target` for desktop.
- Define formula indicators inline or under `workspace/indicators/custom/`.
  Read-only Futu OpenD and IBKR TWS or IB Gateway access uses native TCP.
- Run Center loads built-in strategy and WFA examples directly from
  `backtester/contracts/strategy/examples/`. Do not copy built-ins into the workspace.
- Put custom `strategy_run` and `wfa_run` files directly in `workspace/runs/`
  and `workspace/wfa/` respectively. Give each WFA wrapper an explicit
  repo-relative `strategy_run_path`.
- `workspace/strategies/` holds strategy definitions and historical drafts,
  outside Run Center discovery. Use `workspace/runs/_execution/<task-id>/`
  for validation drafts and temporary strategy copies. Keep them out of the
  selectable root until the applicable checks pass.
- Repo-local skill: `skills/lo2cin4bt/SKILL.md`
- AI operation manual: `docs/ai/AI_MANUAL_SKILL.md`
- Install guide: `docs/INSTALL.md`
- Runtime flow map: `docs/runtime-flow.md`
- Naming notes: `docs/NAMING.md`
- Check the running gateway with `Invoke-RestMethod http://127.0.0.1:2424/api/app/health`.
- Verify an existing release ZIP with `.\scripts\verify_windows_portable.ps1`.
  See [quality gates](docs/QUALITY_GATES.md) for the locked Rust and frontend tests.

## Public Repo Boundary

This repository is intended to be publishable. Generated artifacts belong in
ignored runtime folders such as `outputs/`, `logs/`, `plotter/web/dist/`, and
`verification/*` output folders.

## Current Runtime Contracts

Use the [architecture checkpoints](skills/lo2cin4bt/references/runtime-architecture.md#current-runtime-checkpoints) for current account admission, archived instrument metadata, the WFA submission boundary, native benchmark, and the result selector.
