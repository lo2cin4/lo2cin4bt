"""Publication cannot reconcile conflicting candidate evidence by overwriting it."""
import json

import pytest

from tests.test_matrix_composition_provenance import save_matrix


@pytest.mark.parametrize("conflict", ["config", "validation", "duplicate_authority"])
def test_existing_full_metadata_conflicts_fail_before_republication(tmp_path, conflict):
    runtime, run_id, result, bundle, _ = save_matrix(tmp_path, short_values=(5,))
    body = json.loads(bundle.read_text(encoding="utf-8"))
    # The complete producer evidence survives enrichment for post-processing.
    assert "cost_accounting" in body["candidates"][0]["run_validation"]
    assert "summary" in body["candidates"][0]
    if conflict == "config":
        body["candidates"][0]["config"]["resolved_params"]["short_ma"] = 6
    elif conflict == "validation":
        body["candidates"][0]["run_validation"]["result_validation"]["result_hash"] = "f" * 64
    else:
        duplicate = bundle.with_name("conflicting_metadata.json")
        duplicate.write_text(json.dumps(body), encoding="utf-8")
        result["exported_files"].append(str(duplicate))
    bundle.write_text(json.dumps(body), encoding="utf-8")
    before = bundle.read_bytes()
    reports = [row["result_validation"] for row in result["portfolio_matrix_summary"]["rows"]]
    with pytest.raises(ValueError, match="canonical"):
        runtime._ensure_canonical_result_bundle(
            run_id=run_id, backtest_results=result, reports=reports,
        )
    assert bundle.read_bytes() == before
