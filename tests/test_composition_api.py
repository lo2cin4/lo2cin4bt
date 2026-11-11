"""HTTP/UI projection contract against actual Rust-produced saved evidence."""

import copy
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.api.composition_queries import CompositionQueries, page_result
from app.api.service import AppAPIService
from app.runtime.composition_service import CompositionService
from app.runtime.registry import AppRegistry
from tests.test_composition_saved_pipeline import CANDIDATE, job_for, save_source


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    app = create_app(tmp_path)
    registry = app.state.app_service.registry
    save_source(registry, "source-a", [0.0, 0.1, -0.02, 0.04] * 6)
    save_source(registry, "source-b", [0.0, -0.05, 0.1, -0.01] * 6)
    registry.write_registry_entry(
        {
            "run_id": "source-a",
            "status": "completed",
            "module": "autorunner",
            "display_label": "A | Fixed source | fixture",
        }
    )
    registry.write_registry_entry(
        {
            "run_id": "source-b",
            "status": "completed",
            "module": "autorunner",
            "display_label": "B | Fixed source | fixture",
        }
    )
    job = job_for(registry, ["source-a", "source-b"])
    return TestClient(app, headers={"Idempotency-Key": "api-test-intent"}), app.state.app_service, registry, job


def test_catalog_selection_no_rows_and_no_paths(setup):
    client, _, registry, _ = setup
    runs = client.get("/api/app/compositions/catalog").json()
    assert runs["total_rows"] == 2
    candidates = client.get("/api/app/compositions/sources/source-a/candidates").json()
    assert candidates["rows"][0]["parameters"] == {"window": 10}
    selected = client.get(
        "/api/app/compositions/sources/source-a/selection",
        params={"candidate_id": CANDIDATE},
    )
    assert selected.status_code == 200
    assert selected.json()["identity"]["run_id"] == "source-a"
    assert "tables" not in selected.json()
    assert str(registry.repo_root) not in selected.text
    assert (
        client.get(
            "/api/app/compositions/sources/source-a/selection",
            params={"candidate_id": "other:single_backtest:fixed"},
        ).status_code
        == 409
    )


def test_committed_projection_roundtrip_all_tables_and_tail(setup):
    client, _, registry, job = setup
    run_id = CompositionService(registry).run(job, lambda *_: None)["run_id"]
    overview = client.get(f"/api/app/compositions/{run_id}")
    assert overview.status_code == 200, overview.text
    result = overview.json()
    assert result["status"] == "completed"
    assert len(result["tables"]) == 9
    assert "source_file_hashes" not in result
    charts = client.get(f"/api/app/compositions/{run_id}/charts")
    assert charts.status_code == 200, charts.text
    chart = charts.json()
    assert chart["equity"][0]["equity"] == 100
    assert chart["equity"][-1]["time_ms"] == result["end_time_ms"]
    assert chart["correlations"]
    for role, record in result["tables"].items():
        response = client.get(f"/api/app/compositions/{run_id}/tables/{role}")
        assert response.status_code == 200, response.text
        assert response.json()["total_rows"] == record["row_count"]
        assert len(response.json()["rows"]) <= 10
        final_page = max(1, (record["row_count"] + 9) // 10)
        tail = client.get(
            f"/api/app/compositions/{run_id}/tables/{role}?page={final_page}"
        ).json()
        assert len(tail["rows"]) == (record["row_count"] - (final_page - 1) * 10)
    raw = client.get(
        f"/api/app/compositions/{run_id}/tables/composition_equity/download"
    )
    assert raw.status_code == 200 and raw.content[:4] == b"PAR1"
    assert (
        client.get(f"/api/app/compositions/{run_id}/tables/unknown").status_code == 422
    )
    assert (
        client.get(
            f"/api/app/compositions/{run_id}/tables/composition_equity?page_size=11"
        ).status_code
        == 422
    )
    assert (
        client.get(
            f"/api/app/compositions/{run_id}/tables/composition_equity?page=0"
        ).status_code
        == 422
    )


def test_submit_checks_source_identity_before_queue_or_config_write(setup, monkeypatch):
    client, service, _, job = setup
    calls = []
    monkeypatch.setattr(
        service.scheduler,
        "submit_batch",
        lambda module, paths: calls.append((module, paths))
        or {"batch_id": "test-batch"},
    )
    changed = copy.deepcopy(job)
    changed["sources"][0]["identity"]["result_hash"] = "f" * 64
    response = client.post("/api/app/compositions", json=changed)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "source_changed"
    assert not calls
    assert not (service.repo_root / "workspace" / "compositions").exists()
    response = client.post("/api/app/compositions", json=job)
    assert response.status_code == 200, response.text
    assert len(calls) == 1 and calls[0][0] == "composition"
    assert json.loads(Path(calls[0][1][0]).read_text(encoding="utf-8")) == job


@pytest.mark.parametrize(
    "field,value",
    [
        ("mode", []),
        ("rebalance_schedule", []),
        ("rebalance_fee_bps", True),
        ("rebalance_fee_bps", 1),
        ("rolling_window", 2),
        ("risk_free_rate_annual", -1),
        ("rolling_pairs", [[0, 0]]),
        ("rolling_pairs", [[0, 1], [0, 1]]),
    ],
)
def test_malformed_controls_fail_before_source_io(setup, field, value):
    client, service, _, job = setup
    job["config"][field] = value
    response = client.post("/api/app/compositions", json=job)
    assert response.status_code == 422, response.text
    assert not (service.repo_root / "workspace" / "compositions").exists()


def test_http_size_and_same_origin_boundaries(setup):
    client, _, _, job = setup
    assert (
        client.post(
            "/api/app/compositions", content=b"x" * (128 * 1024 + 1)
        ).status_code
        == 413
    )
    assert (
        client.post(
            "/api/app/compositions",
            json=job,
            headers={"Origin": "https://elsewhere.invalid"},
        ).status_code
        == 403
    )
    assert client.post("/api/app/compositions", content=b"[").status_code == 422


def test_tampered_output_never_becomes_browser_data(setup):
    client, _, registry, job = setup
    run_id = CompositionService(registry).run(job, lambda *_: None)["run_id"]
    _, path = registry.result_packages.require_candidate_artifact(
        run_id, "composition", {"composition_equity"}
    )
    with path.open("ab") as handle:
        handle.write(b"changed")
    assert client.get(f"/api/app/compositions/{run_id}/charts").status_code == 422
    assert (
        client.get(
            f"/api/app/compositions/{run_id}/tables/composition_equity"
        ).status_code
        == 422
    )
    assert (
        client.get(
            f"/api/app/compositions/{run_id}/tables/composition_equity/download"
        ).status_code
        == 409
    )


def test_catalog_has_no_recent_100_or_top_20_cutoff(tmp_path):
    registry = AppRegistry(tmp_path)
    views = CompositionQueries(registry)
    parent = registry.build_run_paths("older-run")["snapshot_dir"] / "managed_artifacts"
    parent.mkdir(parents=True)
    canonical = parent / "canonical.json"
    ids = [f"example:parameter_matrix:window_{i}" for i in range(61)]
    canonical.write_text(
        json.dumps(
            {
                "schema_version": "canonical_result_bundle.v1",
                "candidates": [
                    {"strategy_id": key, "config": {"resolved_params": {"window": i}}}
                    for i, key in enumerate(ids)
                ],
            }
        ),
        encoding="utf-8",
    )
    registry.publish_result_package(
        run_id="older-run",
        workflow="parameter_matrix",
        candidates=[{"candidate_id": key} for key in ids],
        artifacts=[
            {
                "path": canonical,
                "artifact_type": "canonical",
                "schema_version": "canonical_result_bundle.v1",
                "row_count": 1,
            }
        ],
    )
    assert views.candidates("older-run", "window_60", 1, 10)["rows"][0][
        "parameters"
    ] == {"window": 60}
    assert views.candidates("older-run", "", 7, 10)["total_rows"] == 61
    # Catalog is independent of registry.list_runs(), whose cache is recent-100.
    registry.list_runs = lambda **kwargs: []
    assert views.runs("sources", "", 1, 10)["total_rows"] == 1


def _publish_catalog_run(registry, run_id, created_at, config=None):
    parent = registry.build_run_paths(run_id)["snapshot_dir"] / "managed_artifacts"
    parent.mkdir(parents=True)
    candidate = "example:single_backtest:fixed"
    canonical = parent / "canonical.json"
    canonical.write_text(
        json.dumps(
            {
                "schema_version": "canonical_result_bundle.v1",
                "candidates": [{"strategy_id": candidate, "config": {"resolved_params": {}}}],
            }
        ),
        encoding="utf-8",
    )
    registry.publish_result_package(
        run_id=run_id,
        workflow="single_backtest",
        candidates=[{"candidate_id": candidate}],
        artifacts=[
            {
                "path": canonical,
                "artifact_type": "canonical",
                "schema_version": "canonical_result_bundle.v1",
                "row_count": 1,
            }
        ],
    )
    registry.write_registry_entry(
        {
            "run_id": run_id,
            "status": "completed",
            "module": "autorunner",
            "display_label": "QQQ | Same visible title | yfinance",
            "created_at": created_at,
        }
    )
    if config is not None:
        registry.write_snapshot_file(run_id, "strategy_run.json", config)


def test_source_catalog_defaults_to_latest_exact_config_and_can_expand_history(tmp_path):
    registry = AppRegistry(tmp_path)
    base = {
        "schema_version": "strategy_run",
        "platform": {"workflow_id": "single_backtest", "display_label": "Same visible title"},
        "data": {"provider": "yfinance", "end_date": "2026-08-01"},
        "metadata": {"strategy_id": "qqq_sma"},
    }
    _publish_catalog_run(registry, "same-old", "2026-08-01", base)
    _publish_catalog_run(registry, "same-new", "2026-08-02", base)
    changed = copy.deepcopy(base)
    changed["data"]["end_date"] = "2026-09-01"
    _publish_catalog_run(registry, "same-title-different-config", "2026-08-03", changed)
    _publish_catalog_run(registry, "snapshot-missing", "2026-08-04")
    views = CompositionQueries(registry)

    latest = views.runs("sources", "", 1, 10)
    assert latest["total_rows"] == 3
    assert "same-old" not in {row["run_id"] for row in latest["rows"]}
    grouped = next(row for row in latest["rows"] if row["run_id"] == "same-new")
    assert grouped["history_count"] == 2
    assert grouped["is_latest"] is True
    assert next(row for row in latest["rows"] if row["run_id"] == "snapshot-missing")["series_status"] == "isolated"

    history = views.runs("sources", "", 1, 10, include_history=True)
    assert history["total_rows"] == 4
    old = next(row for row in history["rows"] if row["run_id"] == "same-old")
    assert old["history_count"] == 2
    assert old["is_latest"] is False
    assert old["latest_run_id"] == "same-new"
    # Searching an old immutable run while in latest-only mode resolves its series
    # without returning the stale execution as the default source.
    searched = views.runs("sources", "same-old", 1, 10)
    assert [row["run_id"] for row in searched["rows"]] == ["same-new"]


@pytest.mark.parametrize(
    "run_id", ["bad:stream", "bad\\path", "..", "NUL", "con.json", "trailing."]
)
def test_unsafe_run_identity_fails_before_filesystem_access(
    tmp_path, monkeypatch, run_id
):
    views = CompositionQueries(AppRegistry(tmp_path))

    def forbidden(*args, **kwargs):
        pytest.fail("Unsafe identity reached the package filesystem")

    monkeypatch.setattr(views.packages, "load_committed", forbidden)
    monkeypatch.setattr(views.packages, "require_candidate", forbidden)
    for action in (
        lambda: views.candidates(run_id, "", 1, 10),
        lambda: views.manifest(run_id),
        lambda: views.selection(run_id, CANDIDATE),
    ):
        with pytest.raises(ValueError, match="Invalid composition run identity"):
            action()


def test_catalog_response_cannot_expand_into_unbounded_browser_payload():
    with pytest.raises(ValueError, match="response budget"):
        page_result([{"parameters": "x" * (512 * 1024)}], 1, 10)


@pytest.mark.parametrize("reverse", [False, True])
def test_compact_and_full_envelopes_do_not_hide_real_parameters(
    setup, monkeypatch, reverse
):
    _, _, registry, _ = setup
    views = CompositionQueries(registry)
    package = views.packages.load_committed("source-a")
    canonical = next(
        r
        for r in package["artifacts"]
        if r["schema_version"] == "canonical_result_bundle.v1"
    )
    full = views.sources._json("source-a", canonical)
    compact = copy.deepcopy(full)
    compact["candidates"][0].pop("config")
    records = [canonical, dict(canonical, test_compact=True)]
    if reverse:
        records.reverse()
    monkeypatch.setattr(
        views.packages, "load_committed", lambda _: dict(package, artifacts=records)
    )
    monkeypatch.setattr(
        views.sources, "_json", lambda _, r: compact if r.get("test_compact") else full
    )
    assert views.candidates("source-a", "", 1, 10)["rows"][0]["parameters"] == {
        "window": 10
    }
    # Truly conflicting resolved configs must still fail, not pick first/last.
    compact["candidates"][0]["config"] = {"resolved_params": {"window": 999}}
    with pytest.raises(ValueError, match="Ambiguous"):
        views.candidates("source-a", "", 1, 10)


def test_fixed_candidate_uses_verified_config_and_existing_logic_summary():
    from app.api.candidate_parameter_catalog import candidate_parameter_rows

    key = "example:single_backtest:fixed"
    config = {"platform": {"workflow_id": "single_backtest"}, "parameter_domains": {},
              "computed_fields": [{"name": "momentum", "op": "indicator.momentum", "period": 90},
                                  {"name": "sma", "op": "indicator.sma", "period": 250}]}
    body = {"candidates": [{"strategy_id": key, "config": config}]}
    package = {"run_id": "saved", "workflow": "single_backtest", "candidates": [{"candidate_id": key}],
               "artifacts": [{"schema_version": "canonical_result_bundle.v1"}]}
    row = candidate_parameter_rows(package, lambda _: body, "saved")[0]
    assert row["parameter_status"] == "fixed"
    assert row["parameters"] == {}
    assert "90" in str(row["strategy_logic"]) and "250" in str(row["strategy_logic"])


def test_missing_or_mismatched_fixed_config_is_not_claimed_fixed():
    from app.api.candidate_parameter_catalog import candidate_parameter_rows

    key = "example:single_backtest:fixed"
    package = {"run_id": "saved", "workflow": "single_backtest", "candidates": [{"candidate_id": key}],
               "artifacts": [{"schema_version": "canonical_result_bundle.v1"}]}
    for config in [None, {"platform": {"workflow_id": "parameter_matrix"}, "parameter_domains": {}},
                   {"platform": {"workflow_id": "single_backtest"}},
                   {"platform": {"workflow_id": "single_backtest"}, "parameter_domains": {"n": [1, 2]}}]:
        body = {"candidates": [{"strategy_id": key, "config": config}]}
        assert candidate_parameter_rows(package, lambda _: body, "saved")[0]["parameter_status"] == "unavailable"


def test_fixed_configuration_rejects_conflicting_nonempty_matrix_summary():
    from app.api.candidate_parameter_catalog import candidate_parameter_rows

    key = "example:single_backtest:fixed"
    package = {"run_id": "saved", "workflow": "single_backtest", "candidates": [{"candidate_id": key}],
               "artifacts": [{"schema_version": "canonical_result_bundle.v1"},
                             {"schema_version": "portfolio_matrix_summary.v1"}]}
    bodies = {"canonical_result_bundle.v1": {"candidates": [{"strategy_id": key, "config": {
        "platform": {"workflow_id": "single_backtest"}, "parameter_domains": {}}}]},
        "portfolio_matrix_summary.v1": {"run_id": "saved", "rows": [{"strategy_id": key, "semantic_combo": {"n": 10}}]}}
    with pytest.raises(ValueError, match="Ambiguous candidate parameters"):
        candidate_parameter_rows(package, lambda record: bodies[record["schema_version"]], "saved")
