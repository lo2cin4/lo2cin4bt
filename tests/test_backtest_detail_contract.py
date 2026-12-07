import json
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from app.api.backtest_detail_contract import BacktestDetailContractService
from app.api.candidate_detail_contract import CandidateDetailContractError
from app.api.service import AppAPIService
from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.registry import AppRegistry
from app.runtime.detail_projection import _DetailProjectionMixin


def _write(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_detail_index_reader_supports_windows_long_paths(tmp_path: Path) -> None:
    from runtime_contracts.windows_path_io import io_path

    directory = tmp_path / ("nested-" * 12) / ("detail-" * 12)
    directory_io = Path(io_path(directory))
    directory_io.mkdir(parents=True)
    path = directory / ("candidate-" * 10 + ".json")
    assert len(str(path)) > 260
    Path(io_path(path)).write_text('{"schema_version": "backtest_detail_index.v2"}', encoding="utf-8")
    assert BacktestDetailContractService._read_json(path) == {
        "schema_version": "backtest_detail_index.v2"
    }
    source = {
        "schema_version": "canonical_result_bundle.v1",
        "validation": {"status": "valid"},
        "result_hashes": ["a" * 64],
    }
    Path(io_path(path)).write_text(json.dumps(source), encoding="utf-8")
    payload = {"artifact_source_refs": [str(path)], "source_hashes": ["a" * 64]}
    BacktestDetailContractService._validate_canonical_source(payload)
    payload["source_hashes"] = ["b" * 64]
    with pytest.raises(ValueError, match="matching validated canonical result"):
        BacktestDetailContractService._validate_canonical_source(payload)


def _publish_detail(registry: AppRegistry, run_id: str, candidate_id: str, path: Path, schema: str) -> None:
    stored = json.loads(path.read_text(encoding="utf-8"))
    shared = []
    for shared_path in registry.resolve_run_paths(run_id)["shared_series_dir"].rglob("*.json"):
        shared_payload = json.loads(shared_path.read_text(encoding="utf-8"))
        shared.append(
            {
                "path": shared_path,
                "artifact_type": "chart_shared_series_json",
                "schema_version": str(shared_payload["schema_version"]),
                "row_count": 1,
            }
        )
    registry.result_packages.publish(
        run_id=run_id,
        workflow="single",
        candidates=[{"candidate_id": candidate_id}],
        artifacts=[
            {
                "path": path,
                "artifact_type": "backtest_detail_bundle_json",
                "schema_version": str(stored.get("schema_version") or schema),
                "row_count": 1,
                "candidate_id": candidate_id,
            },
            *shared,
        ],
    )


def test_backtest_detail_contract_accepts_matching_validated_source(
    tmp_path: Path,
) -> None:
    registry = AppRegistry(tmp_path)
    run_id = "run-detail"
    backtest_id = "candidate-a"
    paths = registry.build_run_paths(run_id)
    result_hash = "a" * 64
    canonical = paths["snapshot_dir"] / "canonical.json"
    _write(
        canonical,
        {
            "schema_version": "canonical_result_bundle.v1",
            "validation": {"status": "valid"},
            "result_hashes": [result_hash],
        },
    )
    detail = paths["chart_payload_dir"] / "backtest_detail_candidate-a.json"
    payload = {
        "schema_version": "backtest_detail_bundle.v3",
        "contract_id": "lo2cin4bt.backtest_detail_bundle.v3",
        "run_id": run_id,
        "backtest_id": backtest_id,
        "ohlc": [{"time": "2024-01-01", "open": 1, "high": 1, "low": 1, "close": 1}],
        "source_hashes": [result_hash],
        "artifact_source_refs": [str(canonical)],
    }
    SharedChartSeriesStore(registry).write_json(
        detail,
        SharedChartSeriesStore(registry).compact_backtest_detail(run_id, payload),
    )
    _publish_detail(registry, run_id, backtest_id, detail, payload["schema_version"])

    payload = BacktestDetailContractService(registry).load(run_id, backtest_id)

    assert payload["backtest_id"] == backtest_id


def test_backtest_detail_contract_rejects_identity_mismatch(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    paths = registry.build_run_paths("run-detail")
    detail = paths["chart_payload_dir"] / "backtest_detail_candidate-a.json"
    payload = {
        "schema_version": "backtest_detail_bundle.v3",
        "contract_id": "lo2cin4bt.backtest_detail_bundle.v3",
        "run_id": "wrong-run",
        "backtest_id": "candidate-a",
        "ohlc": [{}],
        "source_hashes": ["a" * 64],
        "artifact_source_refs": [],
    }
    store = SharedChartSeriesStore(registry)
    store.write_json(detail, store.compact_backtest_detail("run-detail", payload))
    _publish_detail(registry, "run-detail", "candidate-a", detail, payload["schema_version"])

    with pytest.raises(ValueError, match="identity"):
        BacktestDetailContractService(registry).load("run-detail", "candidate-a")


def test_backtest_detail_contract_rejects_stale_v1_cache(tmp_path: Path) -> None:
    registry = AppRegistry(tmp_path)
    paths = registry.build_run_paths("run-detail")
    detail = paths["chart_payload_dir"] / "backtest_detail_candidate-a.json"
    payload = {
        "schema_version": "backtest_detail_bundle.v1",
        "contract_id": "lo2cin4bt.backtest_detail_bundle.v1",
        "run_id": "run-detail",
        "backtest_id": "candidate-a",
        "ohlc": [{}],
        "source_hashes": ["a" * 64],
        "artifact_source_refs": [],
    }
    store = SharedChartSeriesStore(registry)
    store.write_json(detail, store.compact_backtest_detail("run-detail", payload))
    _publish_detail(registry, "run-detail", "candidate-a", detail, payload["schema_version"])

    with pytest.raises(ValueError, match="BacktestDetailBundle.v3"):
        BacktestDetailContractService(registry).load("run-detail", "candidate-a")


def test_backtest_detail_api_projects_canonical_time_and_annualization() -> None:
    time_context = {
        "execution": {"stream_id": "execution_1m"},
        "decision": {"stream_id": "decision_5m"},
    }
    annualization = {
        "schema_version": "metrics_annualization.v1",
        "basis": "session_close_projection",
        "projection_policy": "last_accepted_equity_per_session",
        "periods_per_year": 252,
        "risk_free_rate_annual": 0.04,
    }
    service = AppAPIService.__new__(AppAPIService)
    service._canonical_backtest_id = lambda _run_id, backtest_id: backtest_id
    service.backtest_detail_contract = SimpleNamespace(
        load=lambda run_id, backtest_id: {
            "schema_version": "backtest_detail_bundle.v3",
            "run_id": run_id,
            "backtest_id": backtest_id,
        }
    )
    service._perpetual_detail_projection = lambda *_: None
    service._cash_ledger_projection = lambda *_: None
    service.metrics_contract_payload = SimpleNamespace(
        load=lambda run_id: {
            "strategy_summary": {
                "time_context": time_context,
                "annualization": annualization,
            },
            "time_context": time_context,
            "annualization": annualization,
            "rows": [
                {
                    "backtest_id": "candidate-a",
                    "projected_session_count": 2,
                    "projected_return_interval_count": 1,
                }
            ],
        }
    )

    payload = service.backtest_detail("run-detail", "candidate-a")

    assert payload["api_projection_schema_version"] == "backtest_detail_api.v2"
    assert payload["time_context"]["decision"]["stream_id"] == "decision_5m"
    assert payload["annualization"]["basis"] == "session_close_projection"
    assert payload["projected_session_count"] == 2
    assert payload["projected_return_interval_count"] == 1


def _service_for_detail_fallback(
    *,
    detail_loads: list[object],
    matrix: object = None,
    candidate_payload: object = None,
    materialize_error: Exception | None = None,
) -> tuple[AppAPIService, list[str]]:
    service = object.__new__(AppAPIService)
    service._canonical_backtest_id = lambda _run_id, backtest_id: backtest_id
    materialized: list[str] = []

    def load_detail(_run_id: str, _backtest_id: str) -> object:
        value = detail_loads.pop(0)
        if isinstance(value, Exception):
            raise value
        return value

    def materialize(run_id: str, backtest_id: str) -> None:
        materialized.append(f"{run_id}:{backtest_id}")
        if materialize_error is not None:
            raise materialize_error

    service.backtest_detail_contract = SimpleNamespace(
        load=load_detail,
        path=lambda _run_id, _backtest_id: Path("detail.json"),
        artifact_path=lambda _run_id, _backtest_id: Path(
            "missing-detail.json"
        ),
    )
    service.runtime = SimpleNamespace(materialize_backtest_detail=materialize)
    service.payloads = SimpleNamespace(
        load_persisted_parameter_matrix_payload=lambda _run_id: matrix
        if matrix is not None
        else (_ for _ in ()).throw(FileNotFoundError("no matrix"))
    )
    service.candidate_detail_contract = SimpleNamespace(
        load=lambda _run_id, _candidate_id, _matrix: candidate_payload
        if candidate_payload is not None
        else {"result": {}, "timeline": {}, "artifact": {}},
        resolve_download=lambda _run_id, _candidate_id, _matrix: (
            Path("candidate-detail.json"), {}
        ),
    )
    service.metrics_contract_payload = SimpleNamespace(
        load=lambda _run_id: {
            "strategy_summary": {"time_context": {"stream": "daily"}},
            "annualization": {"periods_per_year": 252},
            "rows": [
                {
                    "backtest_id": (
                        str(matrix.get("rows", [{}])[0].get("backtest_id"))
                        if isinstance(matrix, dict)
                        else "fixed_fixture:single_backtest:fixed"
                    ),
                    "projected_session_count": 2,
                    "projected_return_interval_count": 1,
                }
            ],
        },
        _strategy_summary=lambda _run_id, _registry_entry: {},
        _read_json=lambda _path, default: default,
    )
    service.registry = SimpleNamespace(
        load_registry_entry=lambda _run_id: {},
        resolve_run_paths=lambda _run_id: {"snapshot_dir": Path("snapshot")},
    )
    return service, materialized


def test_missing_fixed_detail_materializes_once_then_reads_canonical_detail() -> None:
    detail = {
        "schema_version": "backtest_detail_bundle.v3",
        "run_id": "run-fixed",
        "backtest_id": "fixed_fixture:single_backtest:fixed",
    }
    service, materialized = _service_for_detail_fallback(
        detail_loads=[FileNotFoundError("missing"), detail]
    )

    result = service.backtest_detail("run-fixed", "fixed_fixture:single_backtest:fixed")

    assert result["backtest_id"] == "fixed_fixture:single_backtest:fixed"
    assert materialized == ["run-fixed:fixed_fixture:single_backtest:fixed"]


def test_existing_detail_is_read_without_materialization() -> None:
    detail = {
        "schema_version": "backtest_detail_bundle.v3",
        "run_id": "run-fixed",
        "backtest_id": "fixed_fixture:single_backtest:fixed",
    }
    service, materialized = _service_for_detail_fallback(detail_loads=[detail])

    result = service.backtest_detail("run-fixed", "fixed_fixture:single_backtest:fixed")

    assert result["backtest_id"] == "fixed_fixture:single_backtest:fixed"
    assert materialized == []


def test_persisted_matrix_candidate_uses_static_artifact_without_materializing() -> None:
    candidate = {
        "run_id": "run-matrix",
        "candidate_id": "matrix_fixture:parameter_matrix:width_1",
        "status": "available",
    }
    service, materialized = _service_for_detail_fallback(
        detail_loads=[FileNotFoundError("missing")],
        matrix={"rows": [{"backtest_id": "matrix_fixture:parameter_matrix:width_1", "candidate_detail_artifact": {}}]},
        candidate_payload=candidate,
    )
    service._candidate_backtest_detail = lambda _run_id, _backtest_id: candidate

    result = service.backtest_detail("run-matrix", "matrix_fixture:parameter_matrix:width_1")

    assert result is candidate
    assert materialized == []


def test_legacy_matrix_without_descriptor_uses_canonical_materializer() -> None:
    detail = {
        "schema_version": "backtest_detail_bundle.v3",
        "run_id": "run-legacy-matrix",
        "backtest_id": "matrix_fixture:parameter_matrix:width_1",
    }
    service, materialized = _service_for_detail_fallback(
        detail_loads=[FileNotFoundError("missing"), detail],
        matrix={"rows": [{"backtest_id": "matrix_fixture:parameter_matrix:width_1"}]},
    )

    result = service.backtest_detail("run-legacy-matrix", "matrix_fixture:parameter_matrix:width_1")

    assert result["backtest_id"] == "matrix_fixture:parameter_matrix:width_1"
    assert materialized == ["run-legacy-matrix:matrix_fixture:parameter_matrix:width_1"]


def test_parameter_matrix_candidate_without_descriptor_fails_closed() -> None:
    detail = {
        "schema_version": "backtest_detail_api.v3",
        "run_id": "run-legacy-matrix",
        "backtest_id": "matrix_fixture:parameter_matrix:width_1",
        "status": "available",
    }
    service, materialized = _service_for_detail_fallback(
        detail_loads=[FileNotFoundError("missing"), detail],
        matrix={"rows": [{"backtest_id": "matrix_fixture:parameter_matrix:width_1"}]},
    )
    service.candidate_detail_contract.load = lambda *_args: (
        (_ for _ in ()).throw(
            CandidateDetailContractError(
                "artifact_unavailable", "candidate descriptor is missing"
            )
        )
    )

    with pytest.raises(CandidateDetailContractError, match="committed result package"):
        service.parameter_matrix_candidate_detail("run-legacy-matrix", "matrix_fixture:parameter_matrix:width_1")

    assert materialized == []


def test_legacy_detail_metrics_keep_all_contract_keys_without_inventing_values() -> None:
    metrics = _DetailProjectionMixin._detail_metrics_matrix(
        {"Total_return": 0.0, "Max_drawdown": 0.0},
        {"trade_count": 0, "avg_turnover": 0.0, "avg_gross_exposure": 0.0},
    )

    required = {
        "average_loss",
        "average_win",
        "avg_holdings",
        "calmar",
        "gross_loss",
        "gross_profit",
        "kurtosis",
        "max_consecutive_wins",
        "recovery_factor",
        "skewness",
        "win_rate",
    }
    assert required.issubset(metrics)
    assert metrics["calmar"] is None
    assert metrics["win_rate"] is None


def test_insufficient_detail_source_returns_explicit_unavailable_reason() -> None:
    service, materialized = _service_for_detail_fallback(
        detail_loads=[FileNotFoundError("missing")],
        materialize_error=FileNotFoundError("source artifacts unavailable"),
    )

    with pytest.raises(Exception, match="detail_unavailable"):
        service.backtest_detail("run-fixed", "fixed_fixture:single_backtest:fixed")

    assert materialized == ["run-fixed:fixed_fixture:single_backtest:fixed"]


def test_legacy_fixed_id_resolves_from_authoritative_snapshot_and_result_index(
    tmp_path: Path,
) -> None:
    run_id = "run-legacy-fixed"
    paths = AppRegistry(tmp_path).build_run_paths(run_id)
    _write(
        paths["snapshot_dir"] / "backtest_result_index.json",
        {
            "backtests": [
                {
                    "backtest_id": "strategy_base:single_backtest:fixed",
                    "strategy_id": "strategy_base:single_backtest:fixed",
                }
            ]
        },
    )
    _write(
        paths["snapshot_dir"] / "run_snapshot.json",
        {
            "resolved_configs": {
                "backtester_config": {"Backtest_id": "strategy_base"}
            }
        },
    )
    service = object.__new__(AppAPIService)
    service.registry = AppRegistry(tmp_path)

    assert (
        service._canonical_backtest_id(run_id, "strategy_base")
        == "strategy_base:single_backtest:fixed"
    )


def test_legacy_id_mapping_is_typed_unavailable_when_multiple_candidates_match(
    tmp_path: Path,
) -> None:
    run_id = "run-ambiguous"
    paths = AppRegistry(tmp_path).build_run_paths(run_id)
    _write(
        paths["snapshot_dir"] / "backtest_result_index.json",
        {
            "backtests": [
                {"backtest_id": "strategy_base:parameter_matrix:a_1"},
                {"backtest_id": "strategy_base:parameter_matrix:b_2"},
            ]
        },
    )
    _write(
        paths["snapshot_dir"] / "run_snapshot.json",
        {
            "resolved_configs": {
                "backtester_config": {"Backtest_id": "strategy_base"}
            }
        },
    )
    service = object.__new__(AppAPIService)
    service.registry = AppRegistry(tmp_path)

    with pytest.raises(Exception, match="multiple") as exc_info:
        service._canonical_backtest_id(run_id, "strategy_base")
    assert getattr(exc_info.value, "reason_code", "") == "identity_ambiguous"


@pytest.mark.parametrize(
    ("detail_time", "metric_time"),
    [
        ("2009-01-02", "2009-01-02T21:00:00Z"),
        ("2024-01-02T21:00:00Z", "2024-01-02"),
    ],
)
def test_legacy_matrix_alignment_uses_one_to_one_session_labels(
    detail_time: str, metric_time: str
) -> None:
    detail = pd.DataFrame(
        {"Time": [detail_time], "Session_label": ["2009-01-02"]}
    )
    metrics = pd.DataFrame(
        {"Time": [metric_time], "Session_label": ["2009-01-02"]}
    )

    detail_key, metric_key = _DetailProjectionMixin._detail_alignment_keys(
        detail, metrics
    )

    assert detail_key.tolist() == ["session:2009-01-02"]
    assert metric_key.tolist() == ["session:2009-01-02"]


def test_legacy_matrix_alignment_rejects_missing_session_intersection() -> None:
    detail = pd.DataFrame(
        {"Time": ["2009-01-02"], "Session_label": ["2009-01-02"]}
    )
    metrics = pd.DataFrame(
        {"Time": ["2009-01-03T21:00:00Z"], "Session_label": ["2009-01-03"]}
    )

    with pytest.raises(ValueError, match="session label alignment"):
        _DetailProjectionMixin._detail_alignment_keys(detail, metrics)


def test_intraday_alignment_prefers_unique_matching_timestamps_over_repeated_sessions() -> None:
    detail = pd.DataFrame(
        {
            "Time": ["2026-06-01T00:01:00Z", "2026-06-01T00:02:00Z"],
            "Session_label": ["2026-06-01", "2026-06-01"],
        }
    )
    metrics = detail.copy()

    detail_key, metric_key = _DetailProjectionMixin._detail_alignment_keys(
        detail, metrics
    )

    assert detail_key.tolist() == [
        "time:2026-06-01T00:01:00Z",
        "time:2026-06-01T00:02:00Z",
    ]
    assert metric_key.tolist() == detail_key.tolist()


def test_cash_detail_validates_only_selected_candidate_and_shared_authority(tmp_path):
    import hashlib

    run_id = "run-cash"
    source_hash = "a" * 64
    request_hash = "b" * 64
    result_hash = "c" * 64
    digests = {}
    calls = []

    def seal(path, content):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content)
        digests[path] = "sha256:" + hashlib.sha256(content).hexdigest()

    class Package:
        def verify_artifact_path(self, _run_id, path):
            path = Path(path)
            if "sha256:" + hashlib.sha256(path.read_bytes()).hexdigest() != digests[path]:
                raise ValueError("tampered artifact")
            return {"content_hash": digests[path]}

        def require_artifact_path(self, _run_id, path):
            return {"content_hash": digests[Path(path)]}

    natives = []
    cash_by_id = {}
    for candidate_id in ("chosen", "other"):
        curve = tmp_path / candidate_id / "equity.parquet"
        seal(curve, (candidate_id + " curve").encode())
        performance = {"schema_version": "cash_performance.v1", "candidate_id": candidate_id,
            "request_hash": request_hash, "source_bundle_id": "source", "source_content_hash": source_hash,
            "result_hash": result_hash, "currency": "USD", "money_scale": 2,
            "equity_curve": {"sha256": digests[curve][7:], "row_count": 1}}
        seal(curve.parent / "cash_performance.v1.json", json.dumps(performance).encode())
        natives.append({"strategy_id": candidate_id, "request_hash": request_hash, "source_bundle_id": "source",
            "source_content_hash": source_hash, "table_paths": {"equity_curve": str(curve)},
            "run_validation": {"result_validation": {"status": "valid", "result_hash": result_hash}}})
        valuation = {"candidate_id": candidate_id, "request_hash": request_hash, "source_bundle_id": "source",
            "source_content_hash": source_hash, "currency": "USD"}
        cash_by_id[candidate_id] = {"candidate": {"backtest_id": candidate_id, "cash_valuation": valuation},
            "validation": {"run_id": run_id, "candidate_id": candidate_id, "source_bundle_id": "source",
                           "source_content_hash": source_hash}}

    canonical_path = tmp_path / "canonical_result_bundle.json"
    canonical = {"artifact_type": "cash_spot_bundle", "validation": {"status": "valid"},
                 "result_hashes": [result_hash], "candidates": natives}
    seal(canonical_path, json.dumps(canonical).encode())
    metrics = {"run_id": run_id, "source_hashes": [result_hash], "rows": [
        {"backtest_id": candidate_id, **{key: 0.0 for key in
          ("total_return", "cagr", "sharpe", "sortino", "max_drawdown", "calmar", "annualized_std", "std")}}
        for candidate_id in cash_by_id]}
    service = AppAPIService.__new__(AppAPIService)
    service.registry = SimpleNamespace(result_packages=Package(), resolve_run_paths=lambda _: {"snapshot_dir": tmp_path})
    service.metrics_contract_payload = SimpleNamespace(load=lambda _: metrics)
    service._cash_ledger_projection = lambda _, candidate_id: (calls.append(candidate_id) or cash_by_id[candidate_id])

    assert set(service.metrics_overview(run_id)["candidate_metadata"]) == {"chosen", "other"}
    assert calls == ["chosen", "other"]
    calls.clear()
    assert set(service._cash_scoped_metrics_overview(run_id, candidate_ids=["other", "chosen"])["candidate_metadata"]) == {"chosen", "other"}
    assert calls == ["chosen", "other"]
    calls.clear()
    for invalid in (["chosen", "chosen"], ["missing"]):
        with pytest.raises(ValueError, match="candidate identity"):
            service._cash_scoped_metrics_overview(run_id, candidate_ids=invalid)
    with pytest.raises(ValueError, match="mutually exclusive"):
        service._cash_scoped_metrics_overview(run_id, candidate_id="chosen", candidate_ids=["chosen"])
    assert calls == []

    # A different candidate's corrupt bytes no longer block this selected detail.
    other_curve = tmp_path / "other" / "equity.parquet"
    other_curve.write_bytes(b"corrupt")
    with pytest.raises(ValueError, match="tampered artifact"):
        service._cash_scoped_metrics_overview(run_id, candidate_ids=["other"])
    calls.clear()
    _, link = service._cash_verified_performance_link(run_id, "chosen", cash_by_id["chosen"])
    assert link["status"] == "verified"
    assert calls == []  # the selected cash projection was already supplied
    with pytest.raises(ValueError, match="tampered artifact"):
        service.metrics_overview(run_id)  # overview still checks all candidates
    assert calls == ["chosen", "other"]

    chosen_curve = tmp_path / "chosen" / "equity.parquet"
    chosen_curve.write_bytes(b"corrupt")
    assert service._cash_verified_performance_link(run_id, "chosen", cash_by_id["chosen"])[1]["status"] == "error"
    chosen_curve.write_bytes(b"chosen curve")
    cash_by_id["chosen"]["candidate"]["cash_valuation"]["request_hash"] = "d" * 64
    assert service._cash_verified_performance_link(run_id, "chosen", cash_by_id["chosen"])[1]["status"] == "error"
    cash_by_id["chosen"]["candidate"]["cash_valuation"]["request_hash"] = request_hash
    cash_by_id["chosen"]["validation"]["source_content_hash"] = "e" * 64
    with pytest.raises(ValueError, match="native/source/result identity"):
        service._cash_scoped_metrics_overview(run_id, candidate_ids=["chosen"])
    assert service._cash_verified_performance_link(run_id, "chosen", cash_by_id["chosen"])[1]["status"] == "error"
    cash_by_id["chosen"]["validation"]["source_content_hash"] = source_hash
    canonical["result_hashes"] = ["f" * 64]
    canonical_path.write_text(json.dumps(canonical), encoding="utf-8")
    assert service._cash_verified_performance_link(run_id, "chosen", cash_by_id["chosen"])[1]["status"] == "error"


def test_wfa_perpetual_parent_source_requires_exact_child_request(monkeypatch,tmp_path):
    import json
    import copy
    from types import SimpleNamespace
    import backtester.EngineRequest_backtester as requests
    import backtester.SavedBenchmark_backtester as saved
    from dataloader.market_data_bundle import MarketDataBundleV3
    from app.api.perpetual_detail_contract import PerpetualDetailContractService
    snapshot=tmp_path/'child'
    snapshot.mkdir()
    collection=snapshot/'requests.json'
    source=tmp_path/'manifest.json'
    source.write_text('{}')
    req={'strategy':{'strategy_id':'candidate'},'request_hash':'hash','simulation':{'perpetual_execution_spec':{'account':'same'}},'workflow':{'run_scope':'validation_test_window','window':{'history_start':'a','start':'b','end':'c'}}}
    collection.write_text(json.dumps([req]))
    native={'candidate_id':'candidate','request_hash':'hash','execution_spec':{'account':'same'},'source_bundle_id':'bundle','source_content_hash':'seal','summary':{'display_timing':{'history_start':'a','effective_score_start':'b','effective_score_end':'c'}}}
    class Store:
        def load_committed(self,run):return {'artifacts':[{'artifact_type':'engine_request_collection.v2','relative_path':'child/requests.json'}]}
        def verify_artifact_path(self,*args):return {}
    class Registry:
        result_packages=Store()
        app_paths={'root':tmp_path}
        def resolve_run_paths(self,run):return {'snapshot_dir':snapshot}
        def load_registry_entry(self,run):return {'parent_run_id':'parent'}
    monkeypatch.setattr(saved,'_cash_wfa_parent_manifest',lambda *args:source)
    monkeypatch.setattr(requests,'validate_engine_request',lambda _:None)
    import utils.filename_utils as filenames
    monkeypatch.setattr(filenames,'artifact_run_id_from_canonical_id',lambda _: 'child')
    monkeypatch.setattr(MarketDataBundleV3,'open',lambda _:SimpleNamespace(bundle_id='bundle',content_hash='seal',validate_against_engine_request=lambda _:None))
    contract=PerpetualDetailContractService(Registry())
    bound=contract._verified_wfa_parent_source('child','candidate',native)
    assert bound['manifest_path']==source and bound['parent_run_id']=='parent'
    bad=copy.deepcopy(req)
    bad['request_hash']='wrong'
    collection.write_text(json.dumps([bad]))
    with pytest.raises(ValueError,match='request identity'):
        contract._verified_wfa_parent_source('child','candidate',native)
