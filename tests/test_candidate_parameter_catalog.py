"""Saved compact/full parameter representations, independent of strategy family."""

import copy
import itertools
import json

import pytest

from app.api.candidate_parameter_catalog import candidate_parameter_rows
from app.api.composition_queries import CompositionQueries
from app.runtime.composition_sources import CompositionSourceError
from app.runtime.registry import AppRegistry


def publish_catalog(tmp_path, combos, *, full=False, workflow="parameter_matrix"):
    registry = AppRegistry(tmp_path)
    run_id = "saved-matrix"
    root = registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
    root.mkdir(parents=True)
    # Opaque suffixes ensure readers cannot pass by decoding numbers from IDs.
    ids = [f"example:{workflow}:opaque_{i}" for i in range(len(combos))]
    if workflow == "single_backtest":
        ids = ["example:single_backtest:fixed"]
    canonical = {
        "schema_version": "canonical_result_bundle.v1",
        "candidates": [
            {
                "strategy_id": key,
                **({"config": {"resolved_params": params}} if full else {}),
            }
            for key, params in zip(ids, combos)
        ],
    }
    summary = {
        "schema_version": "portfolio_matrix_summary.v1",
        "run_id": run_id,
        "rows": [
            {
                "strategy_id": key,
                "backtest_id": key,
                "semantic_combo": params,
                "semantic_fields": list(params),
            }
            for key, params in zip(ids, combos)
        ],
    }
    artifacts = []
    for name, body in (("canonical", canonical), ("summary", summary)):
        path = root / f"{name}.json"
        path.write_text(json.dumps(body), encoding="utf-8")
        artifacts.append(
            {
                "path": path,
                "artifact_type": name,
                "schema_version": body["schema_version"],
                "row_count": len(combos) if name == "summary" else 1,
            }
        )
    registry.publish_result_package(
        run_id=run_id,
        workflow=workflow,
        candidates=[{"candidate_id": key} for key in ids],
        artifacts=artifacts,
    )
    registry.write_registry_entry(
        {
            "run_id": run_id,
            "status": "completed",
            "module": "autorunner",
            "display_label": "QQQ | Daily SMA Cross | yfinance",
        }
    )
    return CompositionQueries(registry), run_id, ids, root


def test_compact_catalog_recovers_all_declared_parameters_and_searches_titles(tmp_path):
    combos = [{"long_ma": 120 + i, "short_ma": 20} for i in range(171)]
    views, run, ids, _ = publish_catalog(tmp_path, combos)
    all_rows = [
        row
        for page in range(1, 5)
        for row in views.candidates(run, "", page, 50)["rows"]
    ]
    assert len(all_rows) == 171
    assert {r["candidate_id"]: r["parameters"] for r in all_rows} == dict(
        zip(ids, combos)
    )
    assert {r["parameter_status"] for r in all_rows} == {"available"}
    assert views.candidates(run, "qqq", 1, 10)["total_rows"] == 171
    assert views.runs("sources", "qqq daily sma cross", 1, 10)["total_rows"] == 1
    assert (
        views.candidates(run, "long_ma = 290 · short_ma = 20", 1, 10)["rows"][0][
            "candidate_id"
        ]
        == ids[-1]
    )
    assert views.candidates(run, ids[-1], 1, 10)["rows"][0]["parameters"] == combos[-1]
    assert views.candidates(run, "not a parameter", 1, 10)["total_rows"] == 0


@pytest.mark.parametrize("order", list(itertools.permutations(range(3))))
def test_full_compact_and_summary_agree_independent_of_order(tmp_path, order):
    combos = [{"n": 10, "m": 50}, {"weekday": "friday", "month_week": 1}]
    views, run, ids, _ = publish_catalog(tmp_path, combos, full=True)
    package = views.packages.load_committed(run)
    full, summary = [views.sources._json(run, r) for r in package["artifacts"]]
    compact = copy.deepcopy(full)
    for row in compact["candidates"]:
        row.pop("config")
    bodies = [full, compact, summary]
    records = [
        {"schema_version": bodies[i]["schema_version"], "index": i} for i in order
    ]
    rows = candidate_parameter_rows(
        dict(package, artifacts=records), lambda r: bodies[r["index"]], "saved label"
    )
    assert {r["candidate_id"]: r["parameters"] for r in rows} == dict(zip(ids, combos))


@pytest.mark.parametrize(
    "change,match",
    [
        ("different_values", "Ambiguous candidate parameters"),
        ("boolean_as_number", "Ambiguous candidate parameters"),
        ("unknown_candidate", "unknown candidate"),
        ("mismatched_identity", "identities disagree"),
        ("duplicate_candidate", "Duplicate candidate"),
        ("wrong_parameter_names", "names and values disagree"),
        ("wrong_value_type", "parameter"),
        ("other_run", "another run"),
        ("invalid_rows", "Invalid candidate parameter rows"),
        ("invalid_row", "Invalid candidate parameter row"),
    ],
)
def test_conflicting_or_malformed_parameter_evidence_is_not_hidden(
    tmp_path, change, match
):
    views, run, _, _ = publish_catalog(tmp_path, [{"window": 1}], full=True)
    package = views.packages.load_committed(run)
    bodies = {
        r["schema_version"]: views.sources._json(run, r) for r in package["artifacts"]
    }
    summary = bodies["portfolio_matrix_summary.v1"]
    row = summary["rows"][0]
    if change == "different_values":
        row["semantic_combo"]["window"] = 999
    if change == "boolean_as_number":
        row["semantic_combo"]["window"] = True
    if change == "unknown_candidate":
        row["strategy_id"] = "unknown:parameter_matrix:fixed"
    if change == "mismatched_identity":
        row["backtest_id"] = "unknown:parameter_matrix:fixed"
    if change == "duplicate_candidate":
        summary["rows"].append(copy.deepcopy(row))
    if change == "wrong_parameter_names":
        row["semantic_fields"] = ["other"]
    if change == "wrong_value_type":
        row["semantic_combo"] = []
    if change == "other_run":
        summary["run_id"] = "other"
    if change == "invalid_rows":
        summary["rows"] = {}
    if change == "invalid_row":
        summary["rows"] = [None]
    with pytest.raises(ValueError, match=match):
        candidate_parameter_rows(
            package, lambda r: bodies[r["schema_version"]], "saved label"
        )


def test_matrix_summary_hash_is_verified_before_display(tmp_path):
    views, run, _, root = publish_catalog(tmp_path, [{"n": 10}])
    path = root / "summary.json"
    path.write_bytes(path.read_bytes().replace(b'"n": 10', b'"n": 99'))
    with pytest.raises(CompositionSourceError, match="changed after publication"):
        views.candidates(run, "", 1, 10)


def test_missing_evidence_stays_missing_and_does_not_decode_candidate_ids(tmp_path):
    views, run, _, _ = publish_catalog(tmp_path, [{"n": 10}])
    package = views.packages.load_committed(run)
    package["candidates"][0]["candidate_id"] = "s:parameter_matrix:n_10"
    rows = candidate_parameter_rows(
        dict(package, artifacts=[]), lambda _: pytest.fail("unexpected read"), ""
    )
    assert rows == [
        {
            "candidate_id": "s:parameter_matrix:n_10",
            "label": "s:parameter_matrix:n_10",
            "parameters": {},
            "parameter_status": "unavailable",
        }
    ]


def test_fixed_configuration_requires_explicit_empty_parameter_evidence(tmp_path):
    views, run, _, _ = publish_catalog(tmp_path, [{}], workflow="single_backtest")
    row = views.candidates(run, "", 1, 10)["rows"][0]
    assert row["parameter_status"] == "fixed"
    package = views.packages.load_committed(run)
    assert (
        candidate_parameter_rows(dict(package, artifacts=[]), lambda _: {}, "")[0][
            "parameter_status"
        ]
        == "unavailable"
    )


def test_catalog_recovery_never_bypasses_full_source_admission(tmp_path):
    views, run, ids, _ = publish_catalog(tmp_path, [{"n": 10}])
    assert views.candidates(run, "", 1, 10)["rows"][0]["parameters"] == {"n": 10}
    with pytest.raises(CompositionSourceError) as failure:
        views.selection(run, ids[0])
    assert failure.value.code == "source_provenance_missing"

def test_legacy_empty_semantic_fields_preserves_declared_combo():
    candidate = 'example:parameter_matrix:opaque'
    package = {'run_id': 'r', 'candidates': [{'candidate_id': candidate}], 'artifacts': [{'schema_version': 'portfolio_matrix_summary.v1'}]}
    summary = {'run_id': 'r', 'rows': [{'strategy_id': candidate, 'backtest_id': candidate, 'semantic_fields': [], 'semantic_combo': {'short': 10, 'long': 200}}]}
    rows = candidate_parameter_rows(package, lambda _: summary, 'Example')
    assert rows[0]['parameters'] == {'short': 10, 'long': 200}
    summary['rows'][0]['semantic_fields'] = ['other']
    with pytest.raises(ValueError, match='names and values disagree'):
        candidate_parameter_rows(package, lambda _: summary, 'Example')
