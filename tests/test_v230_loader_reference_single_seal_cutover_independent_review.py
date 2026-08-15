"""Independent design-review probes for the loader single-seal RED contract.

These probes do not implement the loader cutover.  They expose contract and
test seams that could otherwise let a Python projection/copy path satisfy the
current RED suite without meeting the production boundary.
"""

from __future__ import annotations

import ast
import hashlib
import inspect
import json
import textwrap
from pathlib import Path
from typing import Any

import pytest

import dataloader.bundle_loader as loader_module
from dataloader.market_data_bundle import (
    ReferenceIngressArtifact,
    SessionWindow,
    _validated_reference_ingresses,
)
from dataloader.market_data_loader import MultiAssetMarketDataLoader
from runtime_contracts.provider_authority import MarketDataContractError


REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACT = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-loader-v3-reference-handoff-v1.example.json"
)
PROVIDER_FEATURE = CONTRACT.with_name("external-feature-time-v1.example.json")
LOCAL_FEATURE = CONTRACT.with_name("external-feature-time-local-file-v1.example.json")
ORIGINAL_RED = (
    REPO_ROOT / "tests" / "test_v230_loader_reference_single_seal_cutover_red.py"
)


def _json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _capability(
    *, root: Path, relative: str, content_hash: str, source_id: str
) -> dict[str, Any]:
    return {
        "schema_version": "loader_artifact_capability.v1",
        "ownership_token": f"loader-cap-{source_id.replace('_', '-')}",
        "allocator_root": str(root.resolve()),
        "artifact_relative_path": relative,
        "expected_hash": content_hash,
        "stream_role": "reference",
        "canonical_source_id": source_id,
        "cleanup_authority": "exact_allocator_issued_root_only",
    }


def _metadata_accounting_for_descriptor(
    descriptor_without_accounting: dict[str, Any],
) -> dict[str, Any]:
    windows = [
        item.to_manifest() if isinstance(item, SessionWindow) else dict(item)
        for item in descriptor_without_accounting["session_windows"]
    ]
    descriptor = dict(descriptor_without_accounting)
    descriptor["session_windows"] = windows

    def encoded_bytes(value: Any) -> int:
        return len(
            json.dumps(
                value,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
            ).encode("utf-8")
        )

    return {
        "reserved_rows": 1 + len(windows),
        "reserved_encoded_bytes": encoded_bytes(descriptor)
        + sum(encoded_bytes(window) for window in windows),
        "reservation_phase": "before_python_materialization",
    }


def _method_callgraph(root: str) -> dict[str, str]:
    """Collect loader ``self._helper`` methods reachable from one method."""

    pending = [root]
    collected: dict[str, str] = {}
    while pending:
        name = pending.pop()
        if name in collected:
            continue
        method = getattr(MultiAssetMarketDataLoader, name, None)
        assert callable(method), f"active v3 collector is missing: {name}"
        source = textwrap.dedent(inspect.getsource(method))
        collected[name] = source
        tree = ast.parse(source)
        for node in ast.walk(tree):
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and isinstance(node.func.value, ast.Name)
                and node.func.value.id == "self"
                and node.func.attr.startswith("_")
            ):
                pending.append(node.func.attr)
    return collected


def _feature_pair(tmp_path: Path) -> list[dict[str, Any]]:
    provider = _json(PROVIDER_FEATURE)
    provider["feature_id"] = "provider_direction"
    local = _json(LOCAL_FEATURE)
    local["feature_id"] = "local_direction"
    local["source"]["path"] = str(tmp_path / "source-reference.csv")
    return [provider, local]


def _raw_artifacts(
    tmp_path: Path, features: list[dict[str, Any]]
) -> tuple[ReferenceIngressArtifact, ...]:
    windows = (
        SessionWindow(
            session_label="2024-03-11",
            open_timestamp="2024-03-11T00:00:00Z",
            close_timestamp="2024-03-11T06:30:00Z",
        ),
    )
    artifacts: list[ReferenceIngressArtifact] = []
    for index, feature in enumerate(features):
        root = tmp_path / f"owned-reference-{index}"
        path = root / "reference.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(f"reference-{index}".encode())
        provider = "yfinance" if feature["source"]["kind"] == "provider_bars" else "csv"
        connector = (
            "yfinance_python_v1"
            if feature["source"]["kind"] == "provider_bars"
            else "csv_rust_v1"
        )
        content_hash = hashlib.sha256(path.read_bytes()).hexdigest()
        capability = _capability(
            root=root,
            relative=path.name,
            content_hash=content_hash,
            source_id=str(feature["feature_id"]),
        )
        source_identity = {
            "schema_version": "connector_source_identity.v1",
            "stream_role": "reference",
            "source_kind": str(feature["source"]["kind"]),
            "canonical_source_id": str(feature["feature_id"]),
            "provider_id": provider,
            "connector_id": connector,
        }
        descriptor = {
            "feature_spec": feature,
            "artifact_root": str(root.resolve()),
            "artifact_relative_path": path.name,
            "content_hash": content_hash,
            "capability": capability,
            "connector_id": connector,
            "source_identity": source_identity,
            "session_windows": windows,
            "calendar_rules_version": "fixture-2024-v1",
        }
        artifacts.append(
            ReferenceIngressArtifact(
                feature_spec=feature,
                artifact_root=root,  # type: ignore[call-arg]
                artifact_relative_path=path.name,  # type: ignore[call-arg]
                content_hash=content_hash,  # type: ignore[call-arg]
                capability=capability,  # type: ignore[call-arg]
                metadata_accounting=_metadata_accounting_for_descriptor(  # type: ignore[call-arg]
                    descriptor
                ),
                connector_id=connector,
                source_identity=source_identity,  # type: ignore[call-arg]
                session_windows=windows,
                calendar_rules_version="fixture-2024-v1",
            )
        )
    return tuple(artifacts)


def test_contract_binds_execution_artifact_before_the_one_rust_seal() -> None:
    contract = _json(CONTRACT)
    binding = contract["execution_binding"]
    assert binding == {
        "artifact_type": "ExecutionIngressArtifact",
        "artifact_fields": [
            "artifact_root",
            "artifact_relative_path",
            "content_hash",
            "capability",
            "metadata_accounting",
            "provider_id",
            "connector_id",
            "source_identity",
            "session_windows",
            "calendar_rules_version",
        ],
        "artifact_path_policy": "resolved_root_plus_relative_path_contained_within_declared_owned_root",
        "content_hash_algorithm": "sha256_file_bytes",
        "hash_verification_authority": "rust_atomic_seal_while_reading",
        "source_identity": "exact_execution_connector_request_identity_v1",
        "source_identity_snapshot": "deep_immutable",
        "session_windows_snapshot": "deep_immutable",
    }


def test_real_collector_callgraph_contains_no_legacy_projection_or_tabular_work() -> (
    None
):
    sources = _method_callgraph("_collect_v3_atomic_ingress_handoff")
    callgraph = "\n".join(sources.values())
    forbidden = {
        "_with_external_features",
        "_load_external_feature_frame",
        "_project_reference_feature_artifact",
        "_ingress_to_active_bundle_projection",
        "_project_sealed_provider_artifact",
        "_read_tabular_frame",
        "pd.read_parquet",
        "pq.ParquetFile",
        ".pivot(",
        ".pivot_table(",
        ".sort_index(",
        ".sort_values(",
        ".reindex(",
        ".fillna(",
        ".ffill(",
        ".bfill(",
        "shutil.copy2",
    }
    found = sorted(token for token in forbidden if token in callgraph)
    assert not found, f"forbidden active-v3 Python callgraph tokens: {found}"


def test_active_seal_adapter_has_no_python_parquet_or_second_copy() -> None:
    assert not hasattr(loader_module, "seal_execution_ingress_as_v3")
    seal_source = inspect.getsource(
        loader_module._BundleLoaderMixin._collect_v3_atomic_ingress_handoff
    )
    forbidden = {
        "shutil.copy2",
        "pq.ParquetFile",
        "pq.write_table",
        "pa.table",
        "pd.Timestamp",
    }
    found = sorted(token for token in forbidden if token in seal_source)
    assert not found, f"Python work remains before the Rust atomic seal: {found}"
    assert (
        seal_source.count("run_market_data_bundle_v3_atomic_ingress_seal_via_cli") == 1
    )


def test_reference_handoff_rejects_reordered_artifacts_with_a_typed_code(
    tmp_path: Path,
) -> None:
    features = _feature_pair(tmp_path)
    artifacts = _raw_artifacts(tmp_path, features)
    with pytest.raises(MarketDataContractError) as captured:
        _validated_reference_ingresses(
            declared=features,
            supplied=tuple(reversed(artifacts)),
            execution_stream_id="execution_1d",
            destination_calendar_id="XNYS",
            destination_timezone="America/New_York",
        )
    assert captured.value.code == "reference_ingress_order_mismatch"


def test_original_red_happy_fixture_carries_all_declared_artifact_bindings() -> None:
    source = ORIGINAL_RED.read_text(encoding="utf-8")
    reference_fixture = source[
        source.index("def _reference_artifacts(") : source.index(
            "def _execution_artifact(", source.index("def _reference_artifacts(")
        )
    ]
    execution_fixture = source[
        source.index("def _execution_artifact(") : source.index(
            "def _artifact_path(", source.index("def _execution_artifact(")
        )
    ]
    assert "artifact_root=" in reference_fixture
    assert "artifact_relative_path=" in reference_fixture
    assert "content_hash=" in reference_fixture
    assert "capability=" in reference_fixture
    assert "metadata_accounting=" in reference_fixture
    assert "source_identity=" in reference_fixture
    assert "artifact_root=root" in execution_fixture
    assert "artifact_relative_path=relative" in execution_fixture
    assert "content_hash=_sha256(path)" in execution_fixture
    assert "capability = _capability" in execution_fixture
    assert "capability=capability" in execution_fixture
    assert (
        "metadata_accounting=_metadata_accounting_for_descriptor" in execution_fixture
    )
    assert "source_identity = _source_identity" in execution_fixture
    assert "source_identity=source_identity" in execution_fixture


def test_original_cancel_red_checks_cleanup_of_artifacts_created_before_cancel() -> (
    None
):
    source = ORIGINAL_RED.read_text(encoding="utf-8")
    start = source.index("def test_cancel_after_real_sources_cleans_all_owned_roots")
    body = source[start:]
    assert "_handoff_value" not in body
    assert "_install_real_boundary_spies" in body
    assert "len(state.source_calls) == 3" in body
    assert "all(not root.exists() for root in state.owned_roots)" in body
    assert "state.borrowed_local_source.is_file()" in body


def test_contract_makes_session_metadata_caps_cumulative_and_preallocation() -> None:
    limits = _json(CONTRACT)["resource_limits"]
    assert limits["python_handoff_metadata_scope"] == (
        "execution_and_all_reference_artifact_descriptors_and_session_windows_combined"
    )
    assert limits["python_handoff_metadata_enforcement"] == (
        "before_python_list_arrow_or_json_materialization"
    )
    assert limits["connector_batch_scope"] == "each_connector_batch_before_decode"
    assert limits["metadata_budget_observer"] == (
        "IngressHandoffMetadataBudget.reserve_before_materialize"
    )
    assert limits["metadata_reservation_unit"] == (
        "one_artifact_descriptor_or_one_session_window"
    )
    assert limits["canonical_metadata_encoding"] == (
        "canonical_json_utf8_sort_keys_compact_separators"
    )
    assert limits["descriptor_byte_scope"] == (
        "complete_descriptor_without_metadata_accounting_plus_each_session_window_canonical_bytes"
    )
    assert limits["metadata_accounting_authority"] == (
        "producer_computed_caller_reported_values_forbidden"
    )
    assert limits["aggregate_builder_boundary"] == (
        "build_v3_atomic_ingress_seal_request_after_all_reservations"
    )
    assert limits["aggregate_materializer_boundary"] == (
        "materialize_v3_atomic_ingress_seal_request_after_budget_snapshot"
    )
    assert limits["overflow_side_effects"] == (
        "zero_aggregate_builder_json_arrow_materializer_and_rust_seal_calls_close_open_resources"
    )


def test_contract_closes_failure_codes_and_safe_cleanup_ownership() -> None:
    contract = _json(CONTRACT)
    assert contract["failure_semantics"] == {
        "execution_missing_artifact": "execution_ingress_artifact_missing",
        "execution_outside_artifact_root": "execution_ingress_artifact_outside_owned_root",
        "execution_tampered_artifact": "execution_ingress_artifact_hash_mismatch",
        "reference_missing_artifact": "reference_ingress_artifact_missing",
        "reference_outside_artifact_root": "reference_ingress_artifact_outside_owned_root",
        "reference_tampered_artifact": "reference_ingress_artifact_hash_mismatch",
        "reference_cardinality": "reference_ingress_cardinality_mismatch",
        "reference_duplicate_feature": "reference_ingress_duplicate_feature",
        "reference_reordered_feature": "reference_ingress_order_mismatch",
        "reference_identity": "reference_ingress_identity_mismatch",
        "unallocated_artifact_root": ("ingress_artifact_ownership_capability_invalid"),
        "ownership_token_mismatch": ("ingress_artifact_ownership_capability_invalid"),
        "symlink_or_reparse_artifact_root": (
            "ingress_artifact_ownership_capability_invalid"
        ),
        "handoff_metadata_limit": "ingress_handoff_metadata_limit_exceeded",
        "canceled_before_seal": "canceled_before_bundle_seal",
        "public_bundle_count": 0,
    }
    assert contract["artifact_ownership"] == {
        "owner_before_seal": "loader_handoff",
        "capability_allocator": (
            "loader_mints_one_root_and_unforgeable_token_before_each_connector_call"
        ),
        "root_authority": "exact_allocator_issued_root_only",
        "token_binding": (
            "connector_returned_token_and_root_must_match_the_same_allocator_issue"
        ),
        "symlink_reparse_policy": (
            "reject_any_root_or_relative_component_with_symlink_or_reparse_identity"
        ),
        "cleanup_scope": "validated_connector_owned_artifact_roots_only",
        "local_input_files": "borrowed_never_deleted",
        "cleanup_order": "close_handles_then_remove_validated_owned_roots",
        "success": "remove_owned_connector_artifact_roots_after_seal_returns",
        "error": "remove_owned_connector_artifact_roots_before_reraising",
        "pre_seal_cancel": "close_and_remove_already_created_owned_connector_artifact_roots",
    }
