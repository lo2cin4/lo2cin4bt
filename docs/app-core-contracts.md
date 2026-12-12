# App Core Contracts

This document is the human-readable complement to `app/contracts/*`.

## Purpose
The Rust desktop gateway serves the React UI on loopback, normally at
`http://127.0.0.1:2424/`. It reads app-managed runs under `outputs/app/`
using the registry, manifests and candidate identity. See [runtime flow](runtime-flow.md).

## New Managed Paths
The app manages only new runs written after rollout.
The canonical layout is:
- `outputs/app/run_registry/{run_id}.json`
- `outputs/app/latest_runs.json`
- `outputs/app/run_snapshots/{run_id}/...`
- `outputs/app/artifact_manifests/{run_id}.json`
- `outputs/app/result_packages/{run_id}.json`
- `outputs/app/chart_payloads/{run_id}/...`
- `outputs/app/ai_review/{run_id}/ai_review_pack.json`
- `outputs/app/screenshots/{run_id}/...`
- `outputs/app/stage_status/{run_id}.json`

`dataloader_health.json` is stored inside the run snapshot directory.
`data_lineage_manifest.json` is stored beside it and is the canonical run-local record of data provenance, source hashes where available, transformation claims, and unknown validity assumptions.

## AI-Readable Output
For a published backtest, the native review pack is identified by the following fields.

- `outputs/app/ai_review/{run_id}/ai_review_pack.json`
- contract id: `lo2cin4bt-app-ai-readable-output-v1`
- artifact type: `ai_readable_output_json`

Use the [AI-readable output contract](ai/AI_READABLE_OUTPUT_CONTRACT.md)
and the actual saved pack to determine available evidence. Keep shared chart
series as references and read detailed data from verified candidate artifacts.
Missing evidence must remain explicitly unavailable.

## Data Lineage Discipline
Every managed run should write `data_lineage_manifest.json`.

The lineage manifest must distinguish proven facts from inferred or unknown
claims. Local files and frozen artifacts should carry content hashes. Provider
API sources may record provider identity, symbols, requested range, resolved
range, and cache references, but they must not claim `complete` unless the
actual consumed content is snapshotted and hashed.

Historical Universe Constituents are a separate validity claim. A configured symbol list,
`all_symbols`, or provider/current universe is recorded as usable provenance,
but it is not treated as survivorship-safe unless the manifest carries
point-in-time constituents evidence and a delisted-symbol policy.

## Page Artifact Discipline
All app pages must obey the page artifact matrix.
Each page must declare:
- required artifacts
- optional artifacts
- blocked conditions
- partial warning conditions
- whether UI-side rebuild is allowed

The goal is to prevent each page from inventing its own fallback rules.
