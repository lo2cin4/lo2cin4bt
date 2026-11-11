from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from validation_workflow.ResultsExporter_validation_workflow import ResultsExporter


def _exporter(tmp_path: Path) -> ResultsExporter:
    strategy_run = {
        "schema_version": "strategy_run",
        "metadata": {"strategy_id": "wfa_contract_probe"},
        "universe": {"symbols": ["QQQ"]},
    }
    config_data = SimpleNamespace(
        backtester_config={"strategy_run_config": strategy_run},
        wfa_config={"output_csv": False},
    )
    return ResultsExporter(
        results={},
        output_dir=tmp_path,
        config_data=config_data,
    )


def test_wfa_ranking_does_not_replace_missing_oos_metric_with_is_metric(
    tmp_path: Path,
) -> None:
    exporter = _exporter(tmp_path)
    frame = pd.DataFrame(
        [
            {
                "semantic_combo": '{"lookback": 20}',
                "window_id": 1,
                "oos_sharpe": None,
                "is_sharpe": 3.0,
            }
        ]
    )

    exporter._export_ranking_report(  # noqa: SLF001
        "sharpe",
        frame,
        "probe_wfa_sharpe_run",
    )

    assert not list(tmp_path.glob("*ranking*.parquet"))


def test_wfa_ranking_requires_semantic_combo(tmp_path: Path) -> None:
    exporter = _exporter(tmp_path)
    frame = pd.DataFrame([{"semantic_combo": None, "window_id": 1, "oos_sharpe": 1.0}])

    with pytest.raises(ValueError, match="semantic_combo"):
        exporter._export_ranking_report(  # noqa: SLF001
            "sharpe",
            frame,
            "probe_wfa_sharpe_run",
        )


def test_wfa_ranking_requires_requested_oos_metric(tmp_path: Path) -> None:
    exporter = _exporter(tmp_path)
    frame = pd.DataFrame([{"semantic_combo": '{"lookback": 20}', "window_id": 1}])

    with pytest.raises(ValueError, match="oos_sharpe"):
        exporter._export_ranking_report(  # noqa: SLF001
            "sharpe",
            frame,
            "probe_wfa_sharpe_run",
        )


def test_wfa_semantic_combo_extractor_rejects_invalid_contract() -> None:
    with pytest.raises(ValueError, match="semantic_combo"):
        ResultsExporter._extract_semantic_combo_json(None)  # noqa: SLF001
    with pytest.raises(ValueError, match="semantic_combo"):
        ResultsExporter._extract_semantic_combo_json({"semantic_combo": "lookback=20"})


def test_wfa_export_propagates_objective_export_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    exporter = _exporter(tmp_path)
    exporter.results = {"results_by_objective": {"sharpe": [{"window_id": 1}]}}

    def fail_export(*_args: object, **_kwargs: object) -> None:
        raise ValueError("broken WFA artifact")

    monkeypatch.setattr(exporter, "_export_objective_results", fail_export)

    with pytest.raises(RuntimeError, match="WFA result export failed"):
        exporter.export()


def test_wfa_diagnostic_only_export_and_dashboard(tmp_path, monkeypatch):
    from app.api.service import AppAPIService
    from app.runtime.run_orchestration import _RunOrchestrationMixin
    from app.runtime.runtime_support import VALIDATION_WORKFLOW_CANONICAL
    from tests.test_app_api_payloads import publish_test_result_package
    from types import SimpleNamespace
    import json
    monkeypatch.setattr(AppAPIService, '_prewarm_rust_batch_services', lambda self: {'status':'mocked'})
    service=AppAPIService(tmp_path);run_id='c2_diagnostic_only';root=service.registry.build_run_paths(run_id)['snapshot_dir'];out=root/'managed_artifacts'/VALIDATION_WORKFLOW_CANONICAL
    metadata={'workflow':'walk_forward_analysis','row_contract':'selected_optimum_per_window','window_count':1,'selection_outcomes':[{'window_id':1,'objective':'sharpe','status':'not_selected','reason':'no_eligible_candidates'}],'selection_constraints':{'enabled':True,'min_is_exposure_ratio':.05}}
    results={'selected_optimum':pd.DataFrame(columns=['window_id','objective','wfa_row_type']),'candidate_diagnostics':pd.DataFrame([{'window_id':1,'wfa_row_type':'candidate_diagnostic','semantic_combo':'{"lookback":20}','candidate_viability_reasons':'is_exposure_ratio_below_0.05'}]),'metadata':metadata,'window_backtests':[],'wfa_config':{'optimizer':{'primary_objective':'sharpe'}}}
    assert _RunOrchestrationMixin._wfa_results_have_successful_windows(results)
    _RunOrchestrationMixin._export_unified_wfa_payload(results,out)
    selected=out/'wfa_unified_selected_optimum_sharpe.parquet';diag=out/'wfa_unified_candidate_diagnostics.parquet';sidecar=out/'wfa_unified_metadata.json'
    assert selected.exists() and diag.exists() and sidecar.exists()
    root.joinpath('wfa_run.json').write_text(json.dumps({'optimizer':{'primary_objective':'sharpe'}}))
    service.registry.write_registry_entry({'run_id':run_id,'module':VALIDATION_WORKFLOW_CANONICAL,'status':'completed'})
    publish_test_result_package(service.registry,run_id,[{'artifact_type':'wfa_parquet','path':str(selected)},{'artifact_type':'wfa_candidate_diagnostics_parquet','path':str(diag)},{'artifact_type':'audit_sidecar','path':str(sidecar)}],workflow=VALIDATION_WORKFLOW_CANONICAL)
    payload=service.wfa_dashboard(run_id)
    assert payload['rows']==[] and payload['diagnostic_rows'] and payload['batch_metadata']['selection_outcomes']==metadata['selection_outcomes']
