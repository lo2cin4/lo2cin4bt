# AI-Readable Result Output Contract

For a published v2.4.0 backtest, the
[Rust publisher](../../rust/lo2cin4bt_core/src/desktop_runner/backtest/publication.rs)
writes `outputs/app/ai_review/{run_id}/ai_review_pack.json`.
Check the workflow's actual manifest before assuming this pack is present.

## Purpose

The file is the stable handoff between lo2cin4bt and a future AI review skill.
It is not a prose report and does not make investment conclusions by itself.
It is a machine-readable evidence bundle.

## Native backtest evidence

The pack identifies the run, registry entry, stage status, artifact manifest
and artifact index. `source_payloads.portfolio_matrix_summary` records the
matrix summary. `snapshot_payloads` includes the saved strategy, result
validation and data lineage.

The publisher can leave `metric_field_catalog`, `artifact_table_profiles`,
`artifact_json_profiles`, `payload_index` and `snapshot_index` empty. Read
the verified artifacts for the selected candidate when additional detail
is needed. Do not infer complete coverage from the presence of the pack.

## Future AI Review Skill Boundary

A future review skill should read the pack first, then:

1. verify run status, data health, and artifact readiness
2. summarize strategy intent and execution assumptions
3. compare headline performance, benchmark, drawdown, risk, and costs
4. review matrix or WFA evidence when present
5. identify missing artifacts, unsupported cards, warnings, and insufficient
   evidence
6. label anything not found in the pack as `not generated` or `not available`

The skill must not treat absent fields as zero and must not invent metrics that
are not present in the pack or referenced artifacts.
