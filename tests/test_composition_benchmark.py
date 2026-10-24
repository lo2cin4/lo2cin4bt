"""Bounded benchmark admission tests; Rust dispatch is never started here."""

import copy
import pytest
from app.runtime.composition_benchmarks import (
    validate_benchmark_request,
    require_comparable_currency,
)


def saved():
    return {
        "kind": "saved_strategy_nav",
        "identity": {
            "run_id": "source-a",
            "candidate_id": "example:single_backtest:fixed",
            "result_hash": "sha256:" + "1" * 64,
            "parameter_hash": "sha256:" + "2" * 64,
            "data_version": "mdbv3-sha256-" + "3" * 64,
        },
    }


def test_benchmark_union_accepts_immutable_identities():
    validate_benchmark_request(saved())
    validate_benchmark_request(
        {
            "kind": "passive_total_return_price",
            "benchmark_id": "retained-a",
            "attestation_content_hash": "sha256:" + "4" * 64,
        }
    )


@pytest.mark.parametrize(
    "value",
    [
        None,
        [],
        {},
        {"kind": "BAH"},
        saved() | {"price_kind": "total_return"},
        saved() | {"currency": "USD"},
        saved() | {"source_path": "D:/arbitrary.csv"},
        {
            "kind": "passive_total_return_price",
            "benchmark_id": "../escape",
            "attestation_content_hash": "sha256:" + "4" * 64,
        },
        {
            "kind": "passive_total_return_price",
            "benchmark_id": "ok",
            "attestation_content_hash": "not-a-hash",
        },
    ],
)
def test_benchmark_union_rejects_unattested_claims_and_paths(value):
    with pytest.raises(ValueError) as exc:
        validate_benchmark_request(value)
    assert exc.value.code == "composition_benchmark_request_invalid"
    assert exc.value.status == 400


def test_benchmark_identity_tamper_shape_rejected():
    value = copy.deepcopy(saved())
    value["identity"]["result_hash"] = "sha256:" + "z" * 64
    with pytest.raises(ValueError) as exc:
        validate_benchmark_request(value)
    assert exc.value.code == "composition_benchmark_request_invalid"


def test_common_currency_requires_every_source_and_benchmark():
    assert (
        require_comparable_currency(
            [{"valuation_currency": "USD"}, {"valuation_currency": "USD"}], "USD"
        )
        == "USD"
    )
    for sources, benchmark in [
        ([], "USD"),
        ([{}], "USD"),
        ([{"valuation_currency": "USD"}], "EUR"),
        ([{"valuation_currency": "USD"}, {"valuation_currency": "EUR"}], "USD"),
        ([{"valuation_currency": "USD"}], None),
    ]:
        with pytest.raises(ValueError) as exc:
            require_comparable_currency(sources, benchmark)
        assert exc.value.code == "composition_currency_not_comparable"


from tests.test_composition_analysis_window import (
    admitted as admitted,
)  # pytest fixture re-export


def test_v2_benchmark_preserves_mode_and_reserves_parent_and_comparator(
    admitted, monkeypatch  # noqa: F811 - pytest injects imported fixture by name
):
    from app.runtime.composition_benchmarks import CompositionBenchmarks
    from app.runtime.composition_saved_results import validate_analysis_job

    registry, saved_results, job = admitted
    job["benchmark"] = saved()
    validate_analysis_job(job)
    marker = {
        "kind": "saved_strategy_nav",
        "selection": job["benchmark"],
        "test_marker": "resolved",
    }
    monkeypatch.setattr(
        CompositionBenchmarks, "admit", lambda self, selection, sources: marker
    )
    descriptor = saved_results.reserve_parent("analysis-with-benchmark", job)
    assert descriptor["benchmark"] == marker
    assert descriptor["execution_mode"] == "analyze_saved"
    with registry.result_dependencies._transaction() as connection:
        rows = connection.execute(
            "SELECT source_run_id,candidate_id FROM result_dependencies WHERE dependent_run_id=?",
            ("analysis-with-benchmark",),
        ).fetchall()
    assert set(rows) == {
        ("saved-composition", "composition"),
        ("source-a", "example:single_backtest:fixed"),
    }


def test_v2_unknown_benchmark_fields_are_not_ignored(admitted):  # noqa: F811 - pytest injects imported fixture by name
    from app.runtime.composition_saved_results import validate_analysis_job

    _, _, job = admitted
    job["benchmark"] = saved() | {"reporting_currency": "USD"}
    with pytest.raises(ValueError) as exc:
        validate_analysis_job(job)
    assert exc.value.code == "composition_benchmark_request_invalid"


def test_benchmark_publication_cannot_drop_or_replace_selection():
    from app.runtime.composition_benchmarks import verify_benchmark_publication

    job = {"benchmark": saved()}
    with pytest.raises(ValueError) as exc:
        verify_benchmark_publication({}, job)
    assert exc.value.code == "composition_benchmark_publication_invalid"
    manifest = {
        "benchmark_contract_version": "composition_benchmark_comparison.v1",
        "benchmark": {
            "selection": saved(),
            "comparison": {"schema_version": "composition_benchmark_comparison.v1"},
        },
    }
    verify_benchmark_publication(manifest, job)
    manifest["benchmark"]["selection"]["identity"]["result_hash"] = "sha256:" + "9" * 64
    with pytest.raises(ValueError):
        verify_benchmark_publication(manifest, job)


def test_benchmark_missing_capability_never_dispatches_legacy(tmp_path, monkeypatch):
    from runtime_transport import rust_core_bridge as bridge, EngineServiceError

    binary = tmp_path / "engine.exe"
    binary.write_bytes(b"test-only")
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_BIN", binary)
    monkeypatch.setattr(bridge, "_rust_source_newer_than", lambda path: False)
    monkeypatch.setattr(
        bridge._ENGINE_SERVICE_CLIENT,
        "request",
        lambda *a, **k: {"operations": ["strategy_composition_analysis_files"]},
    )
    monkeypatch.setattr(
        bridge._ENGINE_SERVICE_CLIENT,
        "execute",
        lambda *a, **k: pytest.fail("unsupported benchmark dispatched"),
    )
    with pytest.raises(EngineServiceError) as exc:
        bridge.run_strategy_composition_analysis_files({"benchmark": saved()})
    assert exc.value.code == "composition_analysis_engine_unavailable"
