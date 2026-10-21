"""The admitted single-candidate full route must remain composition eligible."""
from app.runtime.composition_sources import CompositionSources
from tests.test_matrix_composition_provenance import save_matrix


def test_single_candidate_full_output_retains_one_canonical_metadata_source(tmp_path):
    runtime, run_id, result, _, _ = save_matrix(tmp_path, short_values=(5,))
    assert len(result["portfolio_results"]) == 1
    package = runtime.registry.result_packages.load_committed(run_id)
    canonical = [a for a in package["artifacts"] if a["schema_version"] == "canonical_result_bundle.v1"]
    assert len(canonical) == 1
    reader = CompositionSources(runtime.registry.result_packages)
    for candidate in package["candidates"]:
        descriptor = reader.describe(run_id, candidate["candidate_id"], 10000)
        assert descriptor["identity"]["candidate_id"] == candidate["candidate_id"]
