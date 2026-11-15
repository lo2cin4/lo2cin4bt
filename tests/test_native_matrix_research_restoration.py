"""Bounded saved-candidate research regression; no simulations or providers."""
import copy
from pathlib import Path
import unittest

from app.api.payload_builders.parameter_matrix import _ParameterMatrixMixin
from validation_workflow.HeatmapMatrixBuilder_validation_workflow import HeatmapMatrixBuilder
from validation_workflow.RobustSelector_validation_workflow import RobustSelector


class NativeResearchTests(unittest.TestCase):
    def test_native_preserves_canonical_rows_and_adds_descriptive_research(self):
        class Harness(_ParameterMatrixMixin):
            heatmap_builder = HeatmapMatrixBuilder()
            def _now_iso(self):
                return "test"
        rows = [dict(backtest_id=str(i), rank=10+i, params=dict(x=i%3, y=i//3),
                     semantic_combo=dict(x=i%3, y=i//3), sharpe=score,
                     sortino=score, calmar=score, total_return=score, cagr=score,
                     max_drawdown=-0.2, candidate_detail_locator={"id": str(i)})
                for i, score in enumerate([1., 0., -1., None, 0.5, -0.5, 2., 0.2, 0.1])]
        before = copy.deepcopy(rows)
        payload = Harness()._build_native_parameter_matrix_payload(
            run_id="fixture", rows=rows, param_axes=["x", "y"],
            overview_path=Path("saved.json"), result_type="cash_spot", artifact_type="cash_spot_bundle", acceptance_config={"max_drawdown_floor": -1})
        self.assertEqual(rows, before)
        for original, result in zip(before, payload["rows"]):
            for key, value in original.items():
                self.assertEqual(result[key], value)
        self.assertTrue(any(option["id"] == "accepted_candidates" for option in payload["search_source_options"]))
        self.assertTrue(all(row["pre_review_status"] == "pre_review_pass" for row in payload["shortlist_rows"]))
        self.assertIn("robust_score", payload["objectives"])
        self.assertIn("local_plateau_score", payload["objectives"])
        self.assertTrue(payload["parameter_importance"])
        self.assertTrue(payload["cluster_summary"])
        self.assertTrue(payload["plateau_summary"]["top_cells"])
        self.assertEqual(payload["research_basis"]["metric_basis"], "in_sample")
        self.assertNotEqual(payload["ml_search_status"], "completed")
        by_id = {r["backtest_id"]: r for r in payload["rows"]}
        self.assertIsNotNone(by_id["1"]["robust_score"])
        self.assertIsNotNone(by_id["2"]["robust_score"])
        self.assertIsNone(by_id["3"]["robust_score"])
        self.assertIsNone(by_id["3"]["research_rank"])
        self.assertTrue(all(r.get("mean_oos_sharpe") is None for r in payload["rows"]))
        builder = HeatmapMatrixBuilder()
        gate = builder._classify_acceptance({"trade_count": 10}, {"min_trade_count": 999})
        self.assertEqual((gate["state"], gate["reason"], gate["pre_review_status"]),
                         ("Fail", "trade_count_below_threshold", "pre_review_fail"))


    def test_cluster_in_sample_and_real_oos_are_distinct(self):
        selector = RobustSelector()
        rows = [dict(params={"x": i}, sharpe=score, robust_score=score)
                for i, score in enumerate([0., -1.])]
        result = selector.cluster_candidates(rows, n_clusters=1, score_key="sharpe", metric_basis="in_sample")
        cluster = result["clusters"][0]
        self.assertEqual(cluster["mean_sharpe"], -0.5)
        self.assertIsNone(cluster.get("mean_oos_sharpe"))
        legacy = selector.cluster_candidates([dict(params={"x": 1}, mean_oos_sharpe=0.7)], n_clusters=1)
        self.assertEqual(legacy["clusters"][0]["mean_oos_sharpe"], 0.7)


if __name__ == "__main__":
    unittest.main()


def test_research_reuse_identity_force_and_copy_isolation(tmp_path, monkeypatch):
    from validation_workflow import RobustSelector_validation_workflow as selector_module
    class Harness(_ParameterMatrixMixin):
        repo_root = tmp_path
        heatmap_builder = HeatmapMatrixBuilder()
        def _now_iso(self): return "test"
    service = Harness()
    rows = [dict(backtest_id=str(i), params={"x": i, "y": i % 2}, semantic_combo={"x": i, "y": i % 2},
                 sharpe=float(i), max_drawdown=-0.2, Native_result_hash="hash") for i in range(4)]
    calls = []
    original = service.heatmap_builder.build_payload
    def build(**kwargs):
        calls.append(1)
        return original(**kwargs)
    monkeypatch.setattr(service.heatmap_builder, "build_payload", build)
    def run(**changes):
        params = dict(run_id="run", rows=rows, param_axes=["x", "y"], overview_path=Path("summary"),
                      result_type="cash_spot", artifact_type="cash_spot_bundle", reuse_research=True, strategy_summary={"asset": "BTC"})
        params.update(changes)
        return service._build_native_parameter_matrix_payload(**params)
    first = run()
    first["research_basis"]["metric_basis"] = "polluted"
    assert run()["research_basis"]["metric_basis"] == "in_sample"
    assert len(calls) == 1
    changed_rows = copy.deepcopy(rows)
    changed_rows[0]["Native_result_hash"] = "changed-source"
    run(rows=changed_rows)
    run(ranking_config={"weights": {"sharpe": 0.71}})
    monkeypatch.setattr(selector_module, "CLUSTERING_METHOD_VERSION", "changed-method")
    run()
    run(reuse_research=False)
    assert len(calls) == 5


def test_research_cache_seam_rechecks_summary_and_canonical(tmp_path, monkeypatch):
    import hashlib
    import json
    from types import SimpleNamespace
    from app.runtime.result_package import ResultPackageError
    class Harness(_ParameterMatrixMixin):
        repo_root = tmp_path
        heatmap_builder = HeatmapMatrixBuilder()
        def _now_iso(self): return "test"
    service = Harness()
    rows = [dict(backtest_id=str(i), semantic_combo={"x": i, "y": i % 2}, sharpe=float(i), max_drawdown=-0.2) for i in range(4)]
    summary = {"schema_version": "portfolio_matrix_summary.v1", "run_id": "run", "rows": rows}
    path = tmp_path / "summary.json"
    path.write_text(json.dumps(summary), encoding="utf8")
    expected = "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest()
    class Package:
        def verify_artifact_path(self, _run, supplied):
            digest = "sha256:" + hashlib.sha256(Path(supplied).read_bytes()).hexdigest()
            if digest != expected:
                raise ResultPackageError("artifact_hash", "tampered")
            return {"content_hash": digest}
    service.registry = SimpleNamespace(result_packages=Package(), resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    (tmp_path / "canonical_result_bundle.json").write_bytes(path.read_bytes())
    monkeypatch.setattr(service, "_load_portfolio_matrix_summary", lambda _: (path, summary))
    checks = []
    monkeypatch.setattr(service, "_verified_matrix_metadata", lambda *args: checks.append(1))
    kwargs = dict(run_id="run", overview={"result_type": "cash_spot"}, overview_path=path,
                  ranking_config_override={}, acceptance_config_override={}, reuse_research=True)
    service._build_portfolio_parameter_matrix_payload(**kwargs)
    service._build_portfolio_parameter_matrix_payload(**kwargs)
    assert len(checks) == 2
    path.write_text(json.dumps({**summary, "extra": "tampered"}), encoding="utf8")
    import pytest
    with pytest.raises(ResultPackageError, match="artifact_hash"):
        service._build_portfolio_parameter_matrix_payload(**kwargs)


def test_legacy_research_projection_without_method_is_not_reused(tmp_path):
    import pytest
    class Harness(_ParameterMatrixMixin):
        def _chart_path(self, *_): return tmp_path / "old.json"
        def _load_json(self, *_): return {"schema_version": "3.1", "result_type": "cash_spot",
            "research_projection_version": "saved_candidate_research.v1", "rows": []}
        def _load_portfolio_matrix_summary(self, *_): raise RuntimeError("rebuild required")
    (tmp_path / "old.json").write_text("{}")
    with pytest.raises(RuntimeError, match="rebuild required"):
        Harness()._build_parameter_matrix_payload("run")
