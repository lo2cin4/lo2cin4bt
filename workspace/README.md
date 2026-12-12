# lo2cin4bt Workspace

This folder is the local working area for runnable research inputs.

- `runs/` stores strategy run configs shown in Run Center.
- `wfa/` stores rolling validation configs shown in Run Center.
- `compositions/` stores private allocation configs created by the Strategy Allocation page; these are Git-ignored local inputs, not public examples.
- `datasets/`, `features/`, `indicators/`, `calendars/`, and `strategies/` are local inputs used by examples or custom research.
- `reports/` is for local working notes and agent evidence.

Run Center reads `backtester/contracts/strategy/examples/` directly. Keep custom `strategy_run` and `wfa_run` files at the top level of their respective folders. Give each wrapper a project-relative `strategy_run_path`. Define indicators inline or use JSON files such as [dual_threshold.json](indicators/custom/dual_threshold.json).

App-managed backtest results live under `outputs/app/`. Use the application's
shared result-cleanup operation so reserved or saved composition dependencies
are checked before deletion. Never bypass this guard with manual folder removal.
Once authorized and unreferenced, the operation removes the whole run bundle,
including its committed result package and the associated locations below:

- `outputs/app/run_registry/<run_id>.json`
- `outputs/app/stage_status/<run_id>.json`
- `outputs/app/artifact_manifests/<run_id>.json`
- `outputs/app/run_snapshots/<run_id>/`
- `outputs/app/chart_payloads/<run_id>/`
- `outputs/app/ai_review/<run_id>/`

The same operation updates `outputs/app/latest_runs.json` and releases the
deleted composition's source references only after successful cleanup.
