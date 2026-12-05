from __future__ import annotations

from copy import deepcopy
import json
from pathlib import Path
import subprocess
from typing import Any

import pytest


REPO_ROOT = Path(__file__).resolve().parents[1]
FIXTURES_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "engine-request-profile-fixtures-v2.json"
)
AUTHORITY_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "execution-capability-authority-v1.json"
)
ALLOWED_RUNTIME_USAGE_SITES = {
    "multi_asset.condition",
    "multi_asset.indicators",
    "multi_asset.rebalance_trigger",
}


def _requests() -> dict[str, dict[str, Any]]:
    payload = json.loads(FIXTURES_PATH.read_text(encoding="utf-8"))
    return {
        request["strategy"]["strategy_profile_id"]: request
        for request in payload["requests"]
    }


def _weight_request(profile: str) -> dict[str, Any]:
    from backtester.EngineRequest_backtester import build_engine_request
    from tests.support.weight_baseline_fixtures import load_weight_config

    fixture = {
        "selection_timing_portfolio": "selection_timing",
        "calendar_event_portfolio": "btc_calendar",
        "pair_spread_portfolio": "pair_spread",
    }[profile]
    return build_engine_request(load_weight_config(fixture))


def _archetype_request(profile: str, workflow: str) -> dict[str, Any]:
    if profile != "selection_timing_portfolio":
        return _weight_request(profile)
    from backtester.EngineRequest_backtester import build_engine_request
    from tests.support.weight_baseline_fixtures import load_weight_config

    config = load_weight_config("qqq_sma_cross")
    if workflow == "single_backtest":
        config["platform"]["workflow_id"] = workflow
        config["parameter_domains"] = {}
        config.pop("combo_limits", None)
        for field, period in zip(config["computed_fields"], (20, 120), strict=True):
            field["period"] = period
    return build_engine_request(config)


def _preflight(**kwargs: Any) -> Any:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        preflight_execution_capability,
    )

    return preflight_execution_capability(**kwargs)


def test_cash_wfa_admission_uses_bounded_full_and_rejects_unsupported():
    from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
    from validation_workflow.WalkForwardEngine_validation_workflow import WalkForwardEngine
    from backtester.ExecutionCapabilityPreflight_backtester import ExecutionCapabilityPreflightError

    loaded = ConfigLoader().load_config(str(REPO_ROOT / "backtester/contracts/strategy/examples/wfa-run-qqq-yfinance-daily-sma-cross-example.json"))
    assert loaded is not None
    from backtester.EngineRequest_backtester import build_engine_request

    config = loaded.backtester_config["strategy_run_config"]
    admission = WalkForwardEngine.admission_request(config, loaded.wfa_config)
    assert admission["workflow"]["run_scope"] == "single"
    assert admission["workflow"]["window"] is None
    window = {"history_start": "2024-01-02", "start": "2024-01-03", "end": "2024-01-04"}
    request = build_engine_request(config, run_scope="validation_train_window", window=window)
    assert request["workflow"]["run_scope"] == "validation_train_window"
    assert request["workflow"]["window"] == window
    assert _preflight(engine_request=request, requested_materialization="full").result_materialization == "full"
    for change in ("summary", "schema", "scope", "asof", "profile", "timing"):
        altered = deepcopy(request)
        kwargs = {}
        if change == "summary":
            kwargs["requested_materialization"] = "summary_only"
        if change == "schema":
            altered["simulation"]["cash_quantity_capability"]["schema_version"] = "cash_quantity_execution.v99"
        if change == "scope":
            altered["workflow"]["run_scope"] = "statistics"
        if change == "asof":
            altered["data_requirements"]["external_features"] = [{"alignment": {"policy_version": "asof_available.v1"}}]
        if change == "profile":
            altered["strategy"]["strategy_profile_id"] = "unknown_test_profile"
        if change == "timing":
            altered["simulation"]["cash_quantity_capability"]["execution_timing"]["mode"] = "scheduled_bar_proxy"
        with pytest.raises(ExecutionCapabilityPreflightError):
            _preflight(engine_request=altered, **kwargs)


def _registry_supported_operation_usage_pairs() -> set[tuple[str, str]]:
    from backtester.ops.registry import build_registry

    return {
        (str(spec["canonical_id"]), str(usage["site"]))
        for spec in build_registry().all_ops()
        for usage in spec.get("usage_sites", [])
        if usage.get("site") in ALLOWED_RUNTIME_USAGE_SITES
        and usage.get("support") == "supported"
    }


def _declared_operation_usage_pairs(
    authority: dict[str, Any],
) -> list[tuple[str, str]]:
    declaration = authority["operation_usage_capabilities"]
    by_site = declaration["pairs_by_usage_site"]
    return [
        (str(op), str(site))
        for site, operations in by_site.items()
        for op in operations
    ]


def test_authority_covers_active_modes_and_keeps_rust_as_route_owner() -> None:
    from backtester.ops.support_checker import SUPPORTED_TIMELINE_ACTIONS

    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    modes = json.loads(
        (
            REPO_ROOT
            / "backtester"
            / "contracts"
            / "strategy"
            / "mode-registry-v1.json"
        ).read_text(encoding="utf-8")
    )
    active_profiles = {
        item["id"]
        for item in modes["strategy_profiles"]
        if item["status"] == "active"
    }

    assert set(authority["profiles"]) == active_profiles
    assert set(authority["workflows"]) == set(modes["workflow_ids"])
    assert authority["route_authority"] == {
        "owner": "rust_only",
        "path": "rust/lo2cin4bt_core/src/runtime_route.rs",
        "symbol": "classify_runtime_route",
    }
    assert "route" not in authority["profiles"]["selection_timing_portfolio"]
    assert authority["timeline_action_authority"]["symbol"] == (
        "SUPPORTED_TIMELINE_ACTIONS"
    )
    assert all(
        set(profile["allowed_actions"]) <= SUPPORTED_TIMELINE_ACTIONS
        for profile in authority["profiles"].values()
    )


@pytest.mark.parametrize(
    ("profile", "candidate_count", "expected"),
    [
        ("selection_timing_portfolio", 1, "full"),
        ("pair_spread_portfolio", 1, "full"),
        ("calendar_event_portfolio", 2, "full"),
        ("selection_timing_portfolio", 2, "summary_only"),
    ],
)
def test_existing_archetype_fixtures_are_accepted(
    profile: str,
    candidate_count: int,
    expected: str,
) -> None:
    workflow = "parameter_matrix" if candidate_count > 1 else "single_backtest"
    request = _archetype_request(profile, workflow)

    result = _preflight(
        engine_request=request,
        candidate_count=candidate_count,
        direct_artifacts_enabled=True,
    )

    assert result.result_materialization == expected
    assert result.route_authority["owner"] == "rust_only"
    assert result.detail_index_contract["index_schema"] == (
        "candidate_detail_index.v1"
    )


def test_every_tracked_strategy_example_compiles_and_passes_preflight() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    completed = subprocess.run(
        [
            "git",
            "ls-files",
            "backtester/contracts/strategy/examples/strategy-run-*.json",
        ],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    examples = [REPO_ROOT / line for line in completed.stdout.splitlines() if line]
    assert examples

    failures: dict[str, str] = {}
    for path in examples:
        try:
            config = json.loads(path.read_text(encoding="utf-8"))
            _preflight(engine_request=build_engine_request(config))
        except Exception as exc:  # noqa: BLE001 - collect every tracked example
            failures[path.name] = str(exc)

    assert failures == {}


def test_every_tracked_v230_strategy_fixture_compiles_and_passes_preflight() -> None:
    from backtester.EngineRequest_backtester import build_engine_request

    completed = subprocess.run(
        ["git", "ls-files", "tests/fixtures/v230/strategy-run-*.json"],
        cwd=REPO_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    fixtures = [REPO_ROOT / line for line in completed.stdout.splitlines() if line]
    assert fixtures
    for path in fixtures:
        config = json.loads(path.read_text(encoding="utf-8"))
        _preflight(engine_request=build_engine_request(config))


def test_operation_usage_authority_exactly_matches_current_registry_support() -> None:
    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    declared = _declared_operation_usage_pairs(authority)
    supported = _registry_supported_operation_usage_pairs()

    assert len(declared) == len(set(declared))
    assert set(declared) == supported
    assert len(declared) == 75


@pytest.mark.parametrize(
    ("op", "usage_site"),
    [
        ("indicator.ema", "multi_asset.indicators"),
        ("indicator.rsi", "multi_asset.indicators"),
        ("rolling.sum", "multi_asset.indicators"),
        ("math.add", "multi_asset.indicators"),
        ("cross_section.rank", "multi_asset.indicators"),
        ("calendar.month_end", "multi_asset.condition"),
        ("calendar.quarter_end", "multi_asset.rebalance_trigger"),
    ],
)
def test_representative_non_default_current_blocks_pass_preflight(
    op: str,
    usage_site: str,
) -> None:
    request = deepcopy(_requests()["selection_timing_portfolio"])
    decision = request["strategy"]["decision_plan"]
    if usage_site == "multi_asset.indicators":
        decision["computed_fields"].append({"name": "representative", "op": op})
    elif usage_site == "multi_asset.condition":
        decision["selection"]["eligible"] = {"op": op}
        decision["required_operations"].remove("gt")
    else:
        decision["rebalance"]["trigger"] = {"op": op}
        decision["required_operations"].remove("calendar.every_session")
    decision["required_operations"] = sorted(
        set(decision["required_operations"] + [op])
    )

    from backtester.EngineRequest_backtester import engine_request_hash

    request["request_hash"] = engine_request_hash(request)
    result = _preflight(engine_request=request, candidate_count=1)

    assert {item["op"] for item in result.building_block_usages} >= {op}


def test_removed_current_pair_is_rejected_until_authority_is_restored(
    tmp_path: Path,
) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    authority["operation_usage_capabilities"]["pairs_by_usage_site"][
        "multi_asset.indicators"
    ].remove("indicator.ema")
    changed = tmp_path / "authority.json"
    changed.write_text(json.dumps(authority), encoding="utf-8")
    request = deepcopy(_requests()["selection_timing_portfolio"])
    request["strategy"]["decision_plan"]["computed_fields"].append(
        {"name": "undeclared_ema", "op": "indicator.ema", "source": "close", "period": 5}
    )
    request["strategy"]["decision_plan"]["required_operations"].append(
        "indicator.ema"
    )

    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(
            engine_request=request,
            candidate_count=1,
            authority_path=changed,
        )

    assert caught.value.code == (
        "execution_capability_undeclared_building_block_usage"
    )
    assert caught.value.details["op"] == "indicator.ema"


def test_duplicate_operation_usage_declaration_invalidates_authority(
    tmp_path: Path,
) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    operations = authority["operation_usage_capabilities"]["pairs_by_usage_site"][
        "multi_asset.indicators"
    ]
    operations.append(operations[0])
    changed = tmp_path / "authority.json"
    changed.write_text(json.dumps(authority), encoding="utf-8")

    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(
            engine_request=deepcopy(_requests()["selection_timing_portfolio"]),
            candidate_count=1,
            authority_path=changed,
        )
    assert caught.value.code == "execution_capability_authority_invalid"


@pytest.mark.parametrize(
    ("mutation", "expected_code"),
    [
        (
            lambda request: request["strategy"].__setitem__(
                "strategy_profile_id", "future_profile"
            ),
            "execution_capability_unknown_profile",
        ),
        (
            lambda request: request["workflow"].__setitem__(
                "workflow_id", "future_workflow"
            ),
            "execution_capability_unknown_workflow",
        ),
        (
            lambda request: request["strategy"]["decision_plan"][
                "computed_fields"
            ].append({"name": "future", "op": "indicator.future"}),
            "execution_capability_undeclared_building_block",
        ),
        (
            lambda request: request["strategy"]["decision_plan"].__setitem__(
                "future_lane", {"op": "gt", "field": "close", "value": 0}
            ),
            "execution_capability_undeclared_usage",
        ),
    ],
)
def test_future_capabilities_fail_closed(
    mutation: Any,
    expected_code: str,
) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    request = _weight_request("selection_timing_portfolio")
    mutation(request)
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(engine_request=request, candidate_count=1)

    assert caught.value.code == expected_code
    assert caught.value.details


def test_unsupported_materialization_combination_fails_closed() -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    request = _weight_request("calendar_event_portfolio")
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(
            engine_request=request,
            candidate_count=2,
            requested_materialization="summary_only",
        )
    assert caught.value.code == "execution_capability_unsupported_combination"


@pytest.mark.parametrize("invalid_count", ["not-an-integer", 1.5, object()])
def test_invalid_candidate_count_has_stable_preflight_error(invalid_count: Any) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(
            engine_request=deepcopy(_requests()["selection_timing_portfolio"]),
            candidate_count=invalid_count,
        )
    assert caught.value.code == "execution_capability_invalid_candidate_count"


@pytest.mark.parametrize(
    ("mutation", "expected_code"),
    [
        (
            lambda authority: authority.pop("candidate_detail_contract"),
            "execution_capability_missing_artifact_contract",
        ),
        (
            lambda authority: authority["candidate_detail_contract"].__setitem__(
                "reader_evidence", []
            ),
            "execution_capability_missing_reader_writer_evidence",
        ),
        (
            lambda authority: authority["candidate_detail_contract"].__setitem__(
                "acceptance_tests", []
            ),
            "execution_capability_missing_acceptance_tests",
        ),
        (
            lambda authority: authority["candidate_detail_contract"].__setitem__(
                "required_table_alternatives", {}
            ),
            "execution_capability_missing_artifact_contract",
        ),
    ],
)
def test_missing_detail_contract_evidence_fails_closed(
    tmp_path: Path,
    mutation: Any,
    expected_code: str,
) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    mutation(authority)
    changed = tmp_path / "authority.json"
    changed.write_text(json.dumps(authority), encoding="utf-8")
    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(
            engine_request=deepcopy(_requests()["selection_timing_portfolio"]),
            candidate_count=1,
            authority_path=changed,
        )
    assert caught.value.code == expected_code


@pytest.mark.parametrize(
    ("field", "expected_code"),
    [
        ("producer_evidence", "execution_capability_missing_output_producer_evidence"),
        (
            "reader_evidence",
            "execution_capability_missing_output_reader_writer_evidence",
        ),
        (
            "writer_evidence",
            "execution_capability_missing_output_reader_writer_evidence",
        ),
        ("acceptance_tests", "execution_capability_missing_output_acceptance_tests"),
    ],
)
def test_selected_output_combination_requires_bound_evidence(
    tmp_path: Path,
    field: str,
    expected_code: str,
) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    full_contract = next(
        item
        for item in authority["output_capabilities"]
        if item["materialization"] == "full"
    )
    full_contract[field] = []
    changed = tmp_path / "authority.json"
    changed.write_text(json.dumps(authority), encoding="utf-8")

    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(
            engine_request=_weight_request("pair_spread_portfolio"),
            candidate_count=1,
            authority_path=changed,
        )
    assert caught.value.code == expected_code


def test_selected_output_combination_must_be_declared(tmp_path: Path) -> None:
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    authority["output_capabilities"] = []
    changed = tmp_path / "authority.json"
    changed.write_text(json.dumps(authority), encoding="utf-8")

    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        _preflight(
            engine_request=deepcopy(_requests()["pair_spread_portfolio"]),
            candidate_count=1,
            authority_path=changed,
        )
    assert caught.value.code == "execution_capability_missing_output_combination_evidence"


@pytest.mark.parametrize(
    ("case_id", "profile", "workflow_id", "candidate_count", "expected_mode"),
    [
        ("selection_single_full", "selection_timing_portfolio", "single_backtest", 1, "full"),
        (
            "selection_parameter_matrix_summary",
            "selection_timing_portfolio",
            "parameter_matrix",
            2,
            "summary_only",
        ),
        ("pair_spread_full", "pair_spread_portfolio", "single_backtest", 1, "full"),
        (
            "calendar_parameter_matrix_full",
            "calendar_event_portfolio",
            "parameter_matrix",
            2,
            "full",
        ),
    ],
)
def test_admitted_archetype_output_combination_round_trips_canonical_index(
    tmp_path: Path,
    case_id: str,
    profile: str,
    workflow_id: str,
    candidate_count: int,
    expected_mode: str,
) -> None:
    from app.runtime.candidate_detail_locator import load_candidate_detail_index
    from backtester.UnifiedBacktestRunner_backtester import (
        UnifiedBacktestRunnerBacktester,
    )

    request = _archetype_request(profile, workflow_id)
    preflight = _preflight(
        engine_request=request,
        candidate_count=candidate_count,
        direct_artifacts_enabled=True,
    )
    assert preflight.result_materialization == expected_mode

    managed_root = tmp_path / case_id
    managed_root.mkdir()
    storage_run_id = f"{case_id}_storage"
    candidates: list[dict[str, Any]] = []
    table_paths: list[str] = []
    candidate_ids: set[str] = set()
    for index in range(candidate_count):
        candidate_id = f"{case_id}:parameter_matrix:candidate_{index}"
        candidate_ids.add(candidate_id)
        table_path = managed_root / f"candidate_{index}_equity_curve.parquet"
        table_path.write_bytes(b"bounded-table-placeholder")
        table_paths.append(str(table_path))
        candidates.append(
            {
                "candidate_index": index,
                "candidate_id": candidate_id,
                "tables": {"equity_curve": {"path": str(table_path), "row_count": 1}},
            }
        )
    locator_path = managed_root / f"{case_id}_candidate_detail_locator.json"
    locator_path.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_locator_manifest.v1",
                "run_id": storage_run_id,
                "candidate_count": candidate_count,
                "candidates": candidates,
                "table_paths": {"equity_curve": table_paths},
            }
        ),
        encoding="utf-8",
    )
    metadata = UnifiedBacktestRunnerBacktester()._capture_shared_artifact_metadata(  # noqa: SLF001
        artifact_bundle={
            "schema_version": "rust_portfolio_result_bundle.v1",
            "run_id": storage_run_id,
            "candidate_count": candidate_count,
            "locator_path": str(locator_path),
        },
        managed_root=managed_root,
        expected_candidate_ids=candidate_ids,
    )

    assert "table_paths" not in metadata
    assert "candidate_refs" not in metadata
    for candidate_id in candidate_ids:
        loaded = load_candidate_detail_index(
            metadata,
            managed_root=managed_root,
            candidate_id=candidate_id,
        )
        assert loaded["candidate_id"] == candidate_id


def test_full_and_summary_share_one_o1_candidate_detail_index_contract() -> None:
    authority = json.loads(AUTHORITY_PATH.read_text(encoding="utf-8"))
    contract = authority["candidate_detail_contract"]

    assert contract["required_for_materializations"] == ["full", "summary_only"]
    assert contract["cardinality"] == "one_index_per_run"
    assert contract["index_schema"] == "candidate_detail_index.v1"
    assert not any("paths" in key for key in contract)


def test_dataloader_reuses_preflight_and_does_not_call_connector_on_rejection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from autorunner import DataLoader_autorunner as module
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )

    connector_called = False

    def reject(*_args: Any, **_kwargs: Any) -> None:
        raise ExecutionCapabilityPreflightError(
            "execution_capability_test_rejection",
            "focused rejection",
            details={"phase": "before_connector"},
        )

    class ConnectorProbe:
        def __init__(self, **_kwargs: Any) -> None:
            pass

        def load_bundle(self, *_args: Any, **_kwargs: Any) -> None:
            nonlocal connector_called
            connector_called = True

    monkeypatch.setattr(module, "preflight_execution_capability", reject)
    monkeypatch.setattr(module, "MultiAssetMarketDataLoader", ConnectorProbe)

    with pytest.raises(ExecutionCapabilityPreflightError) as caught:
        module.DataLoaderAutorunner().load_market_data_bundle(
            deepcopy(_requests()["selection_timing_portfolio"]),
            output_root=tmp_path,
        )

    assert caught.value.code == "execution_capability_test_rejection"
    assert connector_called is False


def test_app_preflight_rejection_preserves_code_and_skips_dataloader(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.runtime.runtime import AppRuntimeService
    from backtester.ExecutionCapabilityPreflight_backtester import (
        ExecutionCapabilityPreflightError,
    )
    from app.runtime import run_orchestration as orchestration

    output_preparation_called = False
    dataloader_constructed = False
    dataloader_called = False

    def reject(*_args: Any, **_kwargs: Any) -> None:
        raise ExecutionCapabilityPreflightError(
            "execution_capability_test_rejection",
            "focused app rejection",
            details={"phase": "before_dataloader"},
        )

    class DataLoaderProbe:
        def __init__(self, **_kwargs: Any) -> None:
            nonlocal dataloader_constructed
            dataloader_constructed = True

        def load_market_data_bundle(self, *_args: Any, **_kwargs: Any) -> None:
            nonlocal dataloader_called
            dataloader_called = True

    monkeypatch.setattr("autorunner.StrategyPreparation_autorunner.preflight_execution_capability", reject)
    runtime = AppRuntimeService(tmp_path)

    def prepare_probe(*_args: Any, **_kwargs: Any) -> None:
        nonlocal output_preparation_called
        output_preparation_called = True

    monkeypatch.setattr(runtime, "_prepare_managed_autorunner_outputs", prepare_probe)
    monkeypatch.setattr(
        orchestration,
        "_autorunner_data_loader_cls",
        lambda: DataLoaderProbe,
    )
    config_path = (
        REPO_ROOT
        / "tests" / "fixtures" / "retired-strategy-run-btcusdt-binance-1m-sma-10-20-example.json"
    )

    result = runtime.run_autorunner_config(
        str(config_path), lambda _stage, _message: None
    )

    assert result["status"] == "failed"
    assert result["failure"]["error_code"] == "execution_capability_test_rejection"
    assert result["failure"]["stage"] == "execution_capability_preflight"
    stage_status = runtime.registry.load_stage_status(result["run_id"])
    config_stage = next(
        item for item in stage_status["stages"] if item["stage"] == "config_validation"
    )
    assert config_stage["status"] == "failed"
    assert output_preparation_called is False
    assert dataloader_constructed is False
    assert dataloader_called is False
