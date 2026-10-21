"""Exercise the supported 32-source boundary with real saved Rust candidates."""
from bisect import bisect_right
import json

import pandas as pd
import pyarrow.parquet as pq
import pytest

from app.runtime.composition_service import CompositionService, JOB_SCHEMA
from app.runtime.composition_sources import CompositionSources
from tests.test_composition_saved_pipeline import read_role
from tests.test_matrix_composition_provenance import save_matrix


def test_maximum_32_source_matrix_matches_independent_initial_allocation(tmp_path):
    runtime, run_id, _, bundle_path, _ = save_matrix(tmp_path, range(2, 34))
    body = json.loads(bundle_path.read_text(encoding="utf-8"))
    reader = CompositionSources(runtime.registry.result_packages)
    weights = [313] * 16 + [312] * 16
    assert len(body["candidates"]) == len(weights) == 32
    sources = [
        {"identity": reader.describe(run_id, candidate["strategy_id"], weight)["identity"],
         "weight_bps": weight}
        for candidate, weight in zip(body["candidates"], weights)
    ]
    job = {
        "schema_version": JOB_SCHEMA, "name": "32 real matrix candidates",
        "sources": sources,
        "config": {
            "schema_version": "strategy_composition.v1", "mode": "initial_only",
            "rebalance_schedule": None, "rebalance_fee_bps": 0,
            "risk_free_rate_annual": 0.04, "rolling_window": 20,
            "rolling_pairs": [[0, 31]], "valuation_mode": "unconverted_return_index",
        },
    }
    output = CompositionService(runtime.registry).run(job, lambda *_: None)
    curve = read_role(runtime.registry, output["run_id"], "composition_equity")
    # Independent UTC-day oracle: only NAVs available at each grid point may
    # contribute. A market close after the last UTC midnight is not that
    # midnight's valuation, even when it is the last row of the saved source.
    source = pq.read_table(body["bundle_paths"]["execution_equity_curve"]).to_pandas()
    source["time_ms"] = pd.to_datetime(source["Time"], utc=True).dt.as_unit("ms").astype("int64")
    series = []
    for descriptor in sources:
        rows = source[source["Backtest_id"] == descriptor["identity"]["candidate_id"]]
        series.append((descriptor["weight_bps"], rows["time_ms"].tolist(),
                       rows["Equity_value"].tolist()))
    day = 86_400_000
    first = (max(times[0] for _, times, _ in series) + day - 1) // day * day
    last = min(times[-1] for _, times, _ in series)
    grid = list(range(first, last + 1, day))
    expected = [0.0] * len(grid)
    for weight, times, values in series:
        base = values[bisect_right(times, grid[0]) - 1]
        for i, timestamp in enumerate(grid):
            expected[i] += weight / 100.0 * values[bisect_right(times, timestamp) - 1] / base
    assert curve["time_ms"].to_pylist() == grid
    assert curve["equity"].to_pylist() == pytest.approx(expected, rel=1e-10)
    assert len(curve) > 400
    assert output["status"] == "completed"
