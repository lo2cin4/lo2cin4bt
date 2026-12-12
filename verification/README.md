# Verification fixtures

This directory retains public reference inputs, manifests and benchmark
thresholds. See [backtest tests](../docs/BACKTEST_TESTING.md) for fixture-based
Rust checks and [quality gates](../docs/QUALITY_GATES.md) for desktop and
frontend validation.

- Keep `fixtures/`, `benchmarks/thresholds/` and reviewed documentation in Git.
- Keep `baseline_old/`, `candidate_new/` and `results/` as local output
  folders with tracked `.gitkeep` anchors only.
- Keep generated reports, paths, logs and private data out of Git.

The [Windows portable verifier](../scripts/README.md#verify-the-portable-zip)
uses a new sibling `../.cache/e2e-*/` directory for each extraction.
