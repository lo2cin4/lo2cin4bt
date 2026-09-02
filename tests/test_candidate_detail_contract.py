import hashlib
import json
from pathlib import Path

import pytest

from app.api.candidate_detail_contract import (
    CandidateDetailContractError,
    CandidateDetailContractService,
)
from app.runtime.result_package import ResultPackageStore


class FakeRegistry:
    def __init__(self, snapshot_dir: Path):
        self.snapshot_dir = snapshot_dir
        self.result_packages = ResultPackageStore(snapshot_dir)

    def resolve_run_paths(self, run_id: str):
        return {"snapshot_dir": self.snapshot_dir}


def _write_mutated_artifact(
    artifact_path: Path, descriptor: dict, artifact: dict
) -> None:
    content = json.dumps(artifact, separators=(",", ":")).encode("utf-8")
    artifact_path.write_bytes(content)
    descriptor["content_hash"] = "sha256:" + hashlib.sha256(content).hexdigest()
    descriptor["byte_count"] = len(content)


def _fixture(tmp_path: Path):
    managed = tmp_path / "snapshot" / "managed_artifacts"
    artifact_path = managed / "candidate_artifacts" / "detail.json"
    artifact = {
        "schema_version": "candidate_detail_artifact.v1",
        "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
        "artifact_type": "backtest_candidate_detail",
        "run_id": "app-run-1",
        "candidate_id": "candidate-1",
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "result": {
            "candidate_id": "candidate-1",
            "resolved_params": {},
            "final_equity": 1.0,
            "total_return": 0.0,
            "cagr": 0.0,
            "sharpe": 0.0,
            "max_drawdown": 0.0,
            "intraday_max_drawdown": None,
            "days": 1,
            "active_rebalances": 0,
            "average_turnover": 0.0,
            "average_gross_exposure": 0.0,
            "exposure_ratio": 0.0,
            "nonzero_return_days": 0,
            "result_validation": {
                "schema_version": "result_validation_report.v1",
                "status": "valid",
                "result_schema_version": "rust_timeline_result_tables.v1",
                "result_hash": "b" * 64,
                "table_row_counts": {
                    "equity_curve": 1,
                    "execution_equity_curve": 1,
                    "holdings": 0,
                    "rebalance_audit": 0,
                    "rebalance_trades": 0,
                    "risk_gate_events": 0,
                    "settlements": 0,
                },
                "checks": [
                    {
                        "check_id": "bar_time_no_look_ahead",
                        "status": "passed",
                        "message": "validated",
                    }
                ],
                "errors": [],
                "warnings": [],
            },
        },
        "timeline": {
            "start_equity": 1.0,
            "final_equity": 1.0,
            "total_return": 0.0,
            "checkpoints": 1,
            "days": 1,
            "active_rebalances": 0,
            "average_turnover": 0.0,
            "average_gross_exposure": 0.0,
            "intraday_max_drawdown": None,
            "events": [
                {
                    "date": "2024-01-01",
                    "phase": "close",
                    "equity_before_return": 1.0,
                    "equity_before_trade": 1.0,
                    "equity_after_trade": 1.0,
                    "portfolio_return": 0.0,
                    "turnover": 0.0,
                    "trade_cost": 0.0,
                    "borrow_cost": 0.0,
                    "cost_drag": 0.0,
                    "cash_weight": 1.0,
                    "gross_exposure": 0.0,
                    "active_positions": 0,
                    "target_weights": {},
                    "drift_weights": {},
                    "contribution": {},
                    "actions": [],
                }
            ],
            "daily_events": [
                {
                    "date": "2024-01-01",
                    "equity_after_trade": 1.0,
                    "portfolio_return": 0.0,
                    "turnover": 0.0,
                    "trade_cost": 0.0,
                    "borrow_cost": 0.0,
                    "cost_drag": 0.0,
                    "cash_weight": 1.0,
                    "gross_exposure": 0.0,
                    "active_positions": 0,
                    "target_weights": {},
                    "contribution": {},
                }
            ],
            "risk_gate_events": [],
            "settlement_events": [],
            "result_tables": {
                "schema_version": "rust_timeline_result_tables.v1",
                "equity_curve": [
                    {
                        "Time": "2024-01-01",
                        "Session_label": "2024-01-01",
                        "Equity_value": 1.0,
                        "Portfolio_return": 0.0,
                        "Turnover": 0.0,
                        "Trade_cost": 0.0,
                        "Borrow_cost": 0.0,
                        "Cost_drag": 0.0,
                        "Selected_count": 0,
                        "Gross_exposure": 0.0,
                        "Cash_weight": 1.0,
                    }
                ],
                "execution_equity_curve": [
                    {
                        "Time": "2024-01-01",
                        "Session_label": "2024-01-01",
                        "Equity_value": 1.0,
                        "Portfolio_return": 0.0,
                        "Turnover": 0.0,
                        "Trade_cost": 0.0,
                        "Borrow_cost": 0.0,
                        "Cost_drag": 0.0,
                        "Selected_count": 0,
                        "Gross_exposure": 0.0,
                        "Cash_weight": 1.0,
                    }
                ],
                "holdings": [],
                "rebalance_audit": [],
                "rebalance_trades": [],
                "risk_gate_events": [],
                "settlements": [],
            },
            "result_validation": {
                "schema_version": "result_validation_report.v1",
                "status": "valid",
                "result_schema_version": "rust_timeline_result_tables.v1",
                "result_hash": "b" * 64,
                "table_row_counts": {
                    "equity_curve": 1,
                    "execution_equity_curve": 1,
                    "holdings": 0,
                    "rebalance_audit": 0,
                    "rebalance_trades": 0,
                    "risk_gate_events": 0,
                    "settlements": 0,
                },
                "checks": [
                    {
                        "check_id": "bar_time_no_look_ahead",
                        "status": "passed",
                        "message": "validated",
                    }
                ],
                "errors": [],
                "warnings": [],
            },
        },
        "bar_time_audit": {
            "schema_version": "bar_time_audit.v1",
            "contract_id": "lo2cin4bt.bar_time_audit.v1",
            "bar_time_contract_id": "lo2cin4bt.bar_time.v1",
            "bar_time_contract_hash": "c" * 64,
            "stream_graph_hash": "d" * 64,
            "execution_stream_id": "execution_1d",
            "decision_stream_id": "decision_1d",
            "aggregated": False,
            "external_source_bar_count": 2,
            "derived_decision_bar_count": 0,
            "first_external_available_time": "2024-01-01",
            "last_external_available_time": "2024-01-03",
            "first_decision_available_time": "2024-01-01",
            "last_decision_available_time": "2024-01-02",
            "ordering_contract": "available_time,event_time,external_execution_sequence,lifecycle_stage,stream_id,source_sequence",
            "empty_bar_policy": "not_applicable",
            "partial_first_bar_policy": "not_applicable",
            "partial_final_bar_policy": "not_applicable",
            "mapping_count": 1,
            "terminal_decision_count": 1,
            "mappings": [
                {
                    "symbol": "QQQ",
                    "decision_index": 0,
                    "decision_id": "QQQ:decision_1d:0",
                    "decision_stream_id": "decision_1d",
                    "decision_bar_open_time": "2024-01-01",
                    "decision_event_time": "2024-01-01",
                    "decision_available_time": "2024-01-01",
                    "source_count": 1,
                    "source_first_external_execution_sequence": 1,
                    "decision_source_sequence": 1,
                    "execution_stream_id": "execution_1d",
                    "execution_index": 0,
                    "execution_bar_open_time": "2024-01-02",
                    "execution_bar_close_time": "2024-01-03",
                    "execution_available_time": "2024-01-03",
                    "external_execution_sequence": 2,
                    "execution_open_price": 100.0,
                    "lifecycle_stage": "eligible_execution",
                    "ordering_key": "2024-01-02|2024-01-02|00000000000000000002|04:eligible_execution|execution_1d|00000000000000000001",
                    "lifecycle": [
                        {
                            "lifecycle_stage": "decision_event",
                            "lifecycle_rank": 0,
                            "available_time": "2024-01-01",
                            "event_time": "2024-01-01",
                            "external_execution_sequence": 1,
                            "stream_id": "decision_1d",
                            "source_sequence": 1,
                            "ordering_key": "2024-01-01|2024-01-01|00000000000000000001|00:decision_event|decision_1d|00000000000000000001",
                        },
                        {
                            "lifecycle_stage": "decision_available",
                            "lifecycle_rank": 1,
                            "available_time": "2024-01-01",
                            "event_time": "2024-01-01",
                            "external_execution_sequence": 1,
                            "stream_id": "decision_1d",
                            "source_sequence": 1,
                            "ordering_key": "2024-01-01|2024-01-01|00000000000000000001|01:decision_available|decision_1d|00000000000000000001",
                        },
                        {
                            "lifecycle_stage": "eligible_execution",
                            "lifecycle_rank": 4,
                            "available_time": "2024-01-02",
                            "event_time": "2024-01-02",
                            "external_execution_sequence": 2,
                            "stream_id": "execution_1d",
                            "source_sequence": 1,
                            "ordering_key": "2024-01-02|2024-01-02|00000000000000000002|04:eligible_execution|execution_1d|00000000000000000001",
                        },
                        {
                            "lifecycle_stage": "execution_close",
                            "lifecycle_rank": 6,
                            "available_time": "2024-01-03",
                            "event_time": "2024-01-03",
                            "external_execution_sequence": 2,
                            "stream_id": "execution_1d",
                            "source_sequence": 1,
                            "ordering_key": "2024-01-03|2024-01-03|00000000000000000002|06:execution_close|execution_1d|00000000000000000001",
                        },
                    ],
                    "signal_action": None,
                    "action_id": None,
                    "action_status": None,
                    "action_reason": None,
                    "eligible_fill_id": None,
                    "aggregation_lineage": [],
                }
            ],
            "terminal_decisions": [
                {
                    "symbol": "QQQ",
                    "decision_id": "QQQ:decision_1d:1",
                    "decision_stream_id": "decision_1d",
                    "decision_bar_open_time": "2024-01-02",
                    "decision_index": 1,
                    "decision_event_time": "2024-01-02",
                    "decision_available_time": "2024-01-02",
                    "source_count": 1,
                    "source_first_external_execution_sequence": 2,
                    "decision_source_sequence": 2,
                    "aggregation_lineage": [],
                    "signal_action": None,
                    "status": "no_signal",
                    "reason": None,
                    "action_id": None,
                    "eligible_fill_id": None,
                    "execution_index": None,
                }
            ],
        },
    }
    content = json.dumps(artifact, separators=(",", ":")).encode("utf-8")
    artifact_path.parent.mkdir(parents=True)
    artifact_path.write_bytes(content)
    descriptor = {
        "schema_version": "candidate_artifact_descriptor.v1",
        "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
        "artifact_type": "backtest_candidate_detail",
        "run_id": "app-run-1",
        "candidate_id": "candidate-1",
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "hash_algorithm": "sha256",
        "content_hash": "sha256:" + hashlib.sha256(content).hexdigest(),
        "relative_path": "candidate_artifacts/detail.json",
        "path": str(artifact_path),
        "byte_count": len(content),
        "row_count": 2,
        "mapping_count": 1,
        "terminal_decision_count": 1,
    }
    matrix = {
        "run_id": "app-run-1",
        "rows": [
            {"backtest_id": "candidate-1", "candidate_detail_artifact": descriptor}
        ]
    }
    registry = FakeRegistry(tmp_path / "snapshot")
    registry.result_packages.publish(
        run_id="app-run-1",
        workflow="single",
        candidates=[{"candidate_id": "candidate-1"}],
        artifacts=[
            {
                "path": artifact_path,
                "artifact_type": "backtest_candidate_detail",
                "schema_version": "candidate_detail_artifact.v1",
                "row_count": 1,
                "candidate_id": "candidate-1",
            }
        ],
    )
    service = CandidateDetailContractService(registry)
    return service, matrix, descriptor, artifact_path


def test_candidate_detail_loads_full_rust_artifact_without_recompute(tmp_path):
    service, matrix, _, _ = _fixture(tmp_path)

    payload = service.load("app-run-1", "candidate-1", matrix)

    assert payload["status"] == "available"
    assert payload["artifact_run_id"] == "app-run-1"
    assert "path" not in payload["artifact"]
    assert payload["timeline"]["events"]
    assert payload["bar_time_audit"]["terminal_decisions"]


def test_candidate_detail_download_resolves_original_bytes_without_read_bytes(
    tmp_path, monkeypatch
):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)

    def fail_full_read(_self):
        raise AssertionError("download resolver must not materialize the artifact")

    monkeypatch.setattr(Path, "read_bytes", fail_full_read)
    resolved_path, public_descriptor = service.resolve_download(
        "app-run-1", "candidate-1", matrix
    )

    assert resolved_path == artifact_path.resolve()
    assert public_descriptor["content_hash"] == descriptor["content_hash"]
    assert public_descriptor["byte_count"] == descriptor["byte_count"]
    assert "path" not in public_descriptor


def test_candidate_detail_treats_result_hash_as_rust_owned_for_audit_mutation(tmp_path):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    artifact = json.loads(artifact_path.read_text())
    artifact["bar_time_audit"]["terminal_decisions"][0]["decision_index"] = 2
    artifact["bar_time_audit"]["terminal_decisions"][0]["decision_id"] = (
        "QQQ:decision_1d:2"
    )

    _write_mutated_artifact(artifact_path, descriptor, artifact)

    with pytest.raises(
        CandidateDetailContractError, match="decision indexes are not continuous"
    ) as error:
        service.load("app-run-1", "candidate-1", matrix)
    assert "result hash" not in str(error.value).lower()


@pytest.mark.parametrize("failure", ["missing", "stale", "escape", "hash", "identity"])
def test_candidate_detail_rejects_invalid_or_incompatible_artifacts(tmp_path, failure):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    if failure == "missing":
        artifact_path.unlink()
    elif failure == "stale":
        descriptor["schema_version"] = "candidate_artifact_descriptor.v0"
    elif failure == "escape":
        descriptor["path"] = str(tmp_path / "outside.json")
    elif failure == "hash":
        descriptor["content_hash"] = "sha256:" + "0" * 64
    elif failure == "identity":
        descriptor["candidate_id"] = "candidate-2"

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code in {
        "artifact_unavailable",
        "artifact_stale",
        "artifact_path_escape",
        "artifact_hash_mismatch",
        "artifact_identity_mismatch",
    }


def test_candidate_without_descriptor_is_typed_unavailable(tmp_path):
    service, matrix, _, _ = _fixture(tmp_path)
    matrix["rows"][0].pop("candidate_detail_artifact")

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_unavailable"


def test_candidate_detail_rejects_descriptor_metadata_and_path_mismatches(tmp_path):
    service, matrix, descriptor, _ = _fixture(tmp_path)
    descriptor["byte_count"] += 1
    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)
    assert error.value.code == "artifact_metadata_mismatch"

    service, matrix, descriptor, _ = _fixture(tmp_path / "relative-path")
    descriptor["relative_path"] = "candidate_artifacts/other.json"
    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)
    assert error.value.code == "artifact_path_mismatch"


@pytest.mark.parametrize(
    "mutation",
    [
        "missing",
        "bool",
        "non_numeric_string",
        "numeric_string",
        "fractional",
        "negative",
        "zero",
        "mismatch",
    ],
)
def test_candidate_detail_download_rejects_invalid_byte_count_as_typed_contract(
    tmp_path, mutation
):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    if mutation == "missing":
        descriptor.pop("byte_count")
    elif mutation == "bool":
        descriptor["byte_count"] = True
    elif mutation == "non_numeric_string":
        descriptor["byte_count"] = "not-an-integer"
    elif mutation == "numeric_string":
        descriptor["byte_count"] = str(artifact_path.stat().st_size)
    elif mutation == "fractional":
        descriptor["byte_count"] = float(artifact_path.stat().st_size) + 0.5
    elif mutation == "negative":
        descriptor["byte_count"] = -1
    elif mutation == "zero":
        descriptor["byte_count"] = 0
    else:
        descriptor["byte_count"] = artifact_path.stat().st_size + 1

    with pytest.raises(CandidateDetailContractError) as error:
        service.resolve_download("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_metadata_mismatch"


def test_candidate_detail_rejects_url_run_identity_mismatch(tmp_path):
    service, matrix, _, _ = _fixture(tmp_path)

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("different-url-run", "candidate-1", matrix)

    assert error.value.code == "package_not_committed"


@pytest.mark.parametrize("identity_source", ["matrix", "descriptor", "artifact"])
def test_candidate_detail_rejects_missing_or_empty_run_identity(
    tmp_path, identity_source
):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    if identity_source == "matrix":
        matrix.pop("run_id")
    elif identity_source == "descriptor":
        descriptor["run_id"] = ""
    else:
        artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
        artifact["run_id"] = ""
        _write_mutated_artifact(artifact_path, descriptor, artifact)

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_identity_mismatch"


@pytest.mark.parametrize("result_run_id", [None, "", "other-run"])
def test_candidate_detail_rejects_missing_or_mismatched_persisted_result_run_identity(
    tmp_path, result_run_id
):
    service, matrix, _, _ = _fixture(tmp_path)
    matrix["result"] = {} if result_run_id is None else {"run_id": result_run_id}

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_identity_mismatch"


def test_candidate_detail_download_rejects_wrong_artifact_envelope_run_identity(
    tmp_path,
):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    artifact["run_id"] = "other-run"
    _write_mutated_artifact(artifact_path, descriptor, artifact)

    with pytest.raises(CandidateDetailContractError) as error:
        service.resolve_download("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_identity_mismatch"


def test_candidate_detail_rejects_wrong_artifact_run_identity(tmp_path):
    service, matrix, descriptor, _ = _fixture(tmp_path)
    descriptor["run_id"] = "engine-batch-other"

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_identity_mismatch"


def test_candidate_detail_rejects_corrupt_json_with_matching_hash(tmp_path):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    content = b"not-json"
    artifact_path.write_bytes(content)
    descriptor["content_hash"] = "sha256:" + hashlib.sha256(content).hexdigest()
    descriptor["byte_count"] = len(content)

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_corrupt"


def test_candidate_detail_rejects_wrong_request_identity(tmp_path):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    artifact["request_id"] = "request-other"
    content = json.dumps(artifact, separators=(",", ":")).encode("utf-8")
    artifact_path.write_bytes(content)
    descriptor["content_hash"] = "sha256:" + hashlib.sha256(content).hexdigest()
    descriptor["byte_count"] = len(content)

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_identity_mismatch"


def test_candidate_detail_rejects_wrong_artifact_run_in_content(tmp_path):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    artifact["run_id"] = "engine-batch-other"
    content = json.dumps(artifact, separators=(",", ":")).encode("utf-8")
    artifact_path.write_bytes(content)
    descriptor["content_hash"] = "sha256:" + hashlib.sha256(content).hexdigest()
    descriptor["byte_count"] = len(content)

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_identity_mismatch"


@pytest.mark.parametrize(
    "corruption",
    ["result_shape", "timeline_shape", "audit_mapping_count", "missing_no_look_ahead"],
)
def test_candidate_detail_rejects_semantically_corrupt_artifact(tmp_path, corruption):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    if corruption == "result_shape":
        artifact["result"].pop("result_validation")
    elif corruption == "timeline_shape":
        artifact["timeline"]["result_tables"].pop("equity_curve")
    elif corruption == "audit_mapping_count":
        artifact["bar_time_audit"]["terminal_decision_count"] = 0
    else:
        artifact["result"]["result_validation"]["checks"] = []
    content = json.dumps(artifact, separators=(",", ":")).encode("utf-8")
    artifact_path.write_bytes(content)
    descriptor["content_hash"] = "sha256:" + hashlib.sha256(content).hexdigest()
    descriptor["byte_count"] = len(content)

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_corrupt"


@pytest.mark.parametrize(
    ("corruption", "expected_message"),
    [
        ("empty_event_row", "candidate detail date must be a non-empty string"),
        ("empty_equity_row", "result table equity_curve row is missing Time"),
        (
            "duplicate_decision_index",
            "candidate detail audit decision_id is duplicated",
        ),
        (
            "mismatched_action_mapping",
            "candidate detail audit fill is absent from result tables",
        ),
        (
            "invalid_terminal_status",
            "candidate detail terminal no-signal semantics are invalid",
        ),
        (
            "timestamp_reversal",
            "candidate detail terminal decision ordering is invalid",
        ),
        (
            "gapped_decision_index",
            "candidate detail audit decision indexes are not continuous for QQQ",
        ),
    ],
)
def test_candidate_detail_rejects_semantic_relationship_corruption(
    tmp_path, corruption, expected_message
):
    service, matrix, descriptor, artifact_path = _fixture(tmp_path)
    artifact = json.loads(artifact_path.read_text(encoding="utf-8"))
    if corruption == "empty_event_row":
        artifact["timeline"]["events"] = [{}]
    elif corruption == "empty_equity_row":
        artifact["timeline"]["result_tables"]["equity_curve"] = [{}]
    elif corruption == "duplicate_decision_index":
        terminal = artifact["bar_time_audit"]["terminal_decisions"][0].copy()
        artifact["bar_time_audit"]["terminal_decisions"].append(terminal)
        artifact["bar_time_audit"]["terminal_decision_count"] = 2
    elif corruption == "mismatched_action_mapping":
        artifact["bar_time_audit"]["mappings"] = [
            {
                "symbol": "QQQ",
                "decision_index": 0,
                "decision_id": "QQQ:decision_1d:0",
                "decision_stream_id": "decision_1d",
                "decision_bar_open_time": "2024-01-01",
                "decision_event_time": "2024-01-01",
                "decision_available_time": "2024-01-01",
                "source_count": 1,
                "source_first_external_execution_sequence": 1,
                "decision_source_sequence": 1,
                "execution_stream_id": "execution_1d",
                "execution_index": 0,
                "execution_bar_open_time": "2024-01-01",
                "execution_bar_close_time": "2024-01-03",
                "execution_available_time": "2024-01-03",
                "external_execution_sequence": 2,
                "execution_open_price": 100.0,
                "lifecycle_stage": "eligible_execution",
                "ordering_key": "2024-01-01|2024-01-01|00000000000000000002|04:eligible_execution|execution_1d|00000000000000000001",
                "lifecycle": [
                    {
                        "lifecycle_stage": "decision_event",
                        "lifecycle_rank": 0,
                        "available_time": "2024-01-01",
                        "event_time": "2024-01-01",
                        "external_execution_sequence": 1,
                        "stream_id": "decision_1d",
                        "source_sequence": 1,
                        "ordering_key": "2024-01-01|2024-01-01|00000000000000000001|00:decision_event|decision_1d|00000000000000000001",
                    },
                    {
                        "lifecycle_stage": "decision_available",
                        "lifecycle_rank": 1,
                        "available_time": "2024-01-01",
                        "event_time": "2024-01-01",
                        "external_execution_sequence": 1,
                        "stream_id": "decision_1d",
                        "source_sequence": 1,
                        "ordering_key": "2024-01-01|2024-01-01|00000000000000000001|01:decision_available|decision_1d|00000000000000000001",
                    },
                    {
                        "lifecycle_stage": "signal",
                        "lifecycle_rank": 2,
                        "available_time": "2024-01-01",
                        "event_time": "2024-01-01",
                        "external_execution_sequence": 1,
                        "stream_id": "decision_1d",
                        "source_sequence": 1,
                        "ordering_key": "2024-01-01|2024-01-01|00000000000000000001|02:signal|decision_1d|00000000000000000001",
                    },
                    {
                        "lifecycle_stage": "order",
                        "lifecycle_rank": 3,
                        "available_time": "2024-01-02",
                        "event_time": "2024-01-02",
                        "external_execution_sequence": 2,
                        "stream_id": "execution_1d",
                        "source_sequence": 1,
                        "ordering_key": "2024-01-02|2024-01-02|00000000000000000002|03:order|execution_1d|00000000000000000001",
                    },
                    {
                        "lifecycle_stage": "eligible_execution",
                        "lifecycle_rank": 4,
                        "available_time": "2024-01-03",
                        "event_time": "2024-01-02",
                        "external_execution_sequence": 2,
                        "stream_id": "execution_1d",
                        "source_sequence": 1,
                        "ordering_key": "2024-01-03|2024-01-02|00000000000000000002|04:eligible_execution|execution_1d|00000000000000000001",
                    },
                    {
                        "lifecycle_stage": "eligible_fill",
                        "lifecycle_rank": 5,
                        "available_time": "2024-01-03",
                        "event_time": "2024-01-03",
                        "external_execution_sequence": 2,
                        "stream_id": "execution_1d",
                        "source_sequence": 1,
                        "ordering_key": "2024-01-03|2024-01-03|00000000000000000002|05:eligible_fill|execution_1d|00000000000000000001",
                    },
                    {
                        "lifecycle_stage": "execution_close",
                        "lifecycle_rank": 6,
                        "available_time": "2024-01-03",
                        "event_time": "2024-01-03",
                        "external_execution_sequence": 2,
                        "stream_id": "execution_1d",
                        "source_sequence": 1,
                        "ordering_key": "2024-01-03|2024-01-03|00000000000000000002|06:execution_close|execution_1d|00000000000000000001",
                    },
                ],
                "signal_action": "enter",
                "action_id": "missing-action",
                "action_status": "filled",
                "action_reason": None,
                "eligible_fill_id": "missing-fill",
                "aggregation_lineage": [],
            }
        ]
        artifact["bar_time_audit"]["mapping_count"] = 1
        artifact["bar_time_audit"]["terminal_decision_count"] = 0
        artifact["bar_time_audit"]["terminal_decisions"] = []
    elif corruption == "invalid_terminal_status":
        artifact["bar_time_audit"]["terminal_decisions"][0]["status"] = "filled"
    else:
        terminal = artifact["bar_time_audit"]["terminal_decisions"][0].copy()
        index = 2 if corruption == "timestamp_reversal" else 3
        terminal["decision_index"] = index
        terminal["decision_id"] = f"QQQ:decision_1d:{index}"
        terminal["decision_bar_open_time"] = "2024-01-02"
        terminal["decision_event_time"] = (
            "2023-12-31" if corruption == "timestamp_reversal" else "2024-01-02"
        )
        terminal["decision_available_time"] = terminal["decision_event_time"]
        artifact["bar_time_audit"]["terminal_decisions"].append(terminal)
        artifact["bar_time_audit"]["terminal_decision_count"] = 2
    content = json.dumps(artifact, separators=(",", ":")).encode("utf-8")
    artifact_path.write_bytes(content)
    descriptor["content_hash"] = "sha256:" + hashlib.sha256(content).hexdigest()
    descriptor["byte_count"] = len(content)

    with pytest.raises(CandidateDetailContractError) as error:
        service.load("app-run-1", "candidate-1", matrix)

    assert error.value.code == "artifact_corrupt"
    assert str(error.value) == expected_message
    assert "result hash" not in str(error.value).lower()


def test_candidate_detail_public_response_contains_no_absolute_path(tmp_path):
    service, matrix, _, _ = _fixture(tmp_path)

    payload = service.load("app-run-1", "candidate-1", matrix)

    serialized = json.dumps(payload)
    assert "path" not in payload["artifact"]
    assert str(tmp_path) not in serialized


SEALED_EXACT_400_ROOT = Path(
    r"D:\Company\reports\trading\lo2cin4bt\_evidence\exact-400-acceptance"
)
SEALED_EXACT_400_ROOT = SEALED_EXACT_400_ROOT / "sealed_exact_400_20260818T093809Z"
SEALED_EXACT_400_PRIMARY = SEALED_EXACT_400_ROOT / "primary_result.json"
SEALED_EXACT_400_SNAPSHOT = SEALED_EXACT_400_ROOT / "snapshot"


@pytest.mark.skipif(
    not SEALED_EXACT_400_PRIMARY.exists(),
    reason="sealed exact-400 evidence is not present in this Company workspace",
)
def test_candidate_detail_loads_current_rust_artifact_shape_without_shadowing():
    primary = json.loads(SEALED_EXACT_400_PRIMARY.read_text(encoding="utf-8"))
    result_rows = primary["result"]["results"]
    first_row = result_rows[0]
    candidate_id = first_row["candidate_id"]
    descriptor = next(
        item
        for item in primary["candidate_artifact_index"]
        if item["candidate_id"] == candidate_id
    )
    matrix = {
        "run_id": "sealed_exact_400_20260818T093809Z",
        "rows": [
            {
                **first_row,
                "backtest_id": candidate_id,
                "candidate_detail_artifact": descriptor,
            }
        ]
    }
    service = CandidateDetailContractService(FakeRegistry(SEALED_EXACT_400_SNAPSHOT))
    service.registry.result_packages.publish(
        run_id="sealed_exact_400_20260818T093809Z",
        workflow="matrix",
        candidates=[{"candidate_id": candidate_id}],
        artifacts=[
            {
                "path": Path(str(descriptor["path"])),
                "artifact_type": "backtest_candidate_detail",
                "schema_version": "candidate_detail_artifact.v1",
                "row_count": 1,
                "candidate_id": candidate_id,
            }
        ],
    )

    payload = service.load(
        "sealed_exact_400_20260818T093809Z",
        candidate_id,
        matrix,
    )

    assert payload["status"] == "available"
    assert payload["bar_time_audit"]["mappings"]
    assert payload["result"]["result_validation"]["status"] == "valid"
