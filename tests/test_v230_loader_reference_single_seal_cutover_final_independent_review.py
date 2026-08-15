"""Final independent review probes for the Loader single-seal RED contract.

These tests review the contract and its RED gates only.  They do not implement
the loader cutover or relax any production prerequisite.
"""

from __future__ import annotations

import ast
import copy
import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, ValidationError  # type: ignore[import-untyped]
from referencing import Registry, Resource  # type: ignore[import-untyped]

import dataloader.market_data_bundle as bundle_module

REPO_ROOT = Path(__file__).resolve().parents[1]
HANDOFF_SCHEMA = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "market-data-loader-v3-reference-handoff-v1.schema.json"
)
HANDOFF_EXAMPLE = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-loader-v3-reference-handoff-v1.example.json"
)
EXTERNAL_FEATURE_SCHEMA = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "external-feature-time-v1.schema.json"
)
ORIGINAL_RED = (
    REPO_ROOT / "tests" / "test_v230_loader_reference_single_seal_cutover_red.py"
)


def _json(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def _contract_validator(schema: dict[str, Any]) -> Draft202012Validator:
    external_feature_schema = _json(EXTERNAL_FEATURE_SCHEMA)
    registry = Registry().with_resource(
        str(external_feature_schema["$id"]),
        Resource.from_contents(external_feature_schema),
    )
    return Draft202012Validator(schema, registry=registry)


def _encoded_bytes(value: Any) -> int:
    return len(
        json.dumps(
            value,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
    )


@pytest.mark.parametrize(
    "container_path",
    [
        (),
        ("source",),
        ("source", "window"),
        ("bar_spec",),
        ("availability",),
        ("alignment",),
        ("alignment", "order_cutoff"),
        ("validator_replay",),
    ],
)
def test_atomic_seal_payload_closes_reference_feature_identity(
    container_path: tuple[str, ...],
) -> None:
    schema = _json(HANDOFF_SCHEMA)
    happy = _json(HANDOFF_EXAMPLE)["happy_path"]
    payload = {
        "schema_version": "market_data_loader_v3_atomic_ingress_seal_request.v1",
        "execution_artifact": copy.deepcopy(happy["execution_artifact"]),
        "reference_artifacts": copy.deepcopy(happy["reference_artifacts"]),
        "aggregate_metadata": copy.deepcopy(happy["aggregate_metadata"]),
    }
    container = payload["reference_artifacts"][0]["feature_spec"]
    for key in container_path:
        container = container[key]
    container["review_unknown_identity_field"] = "must-be-rejected"
    atomic_schema = {
        "$schema": schema["$schema"],
        "$defs": schema["$defs"],
        "$ref": "#/$defs/atomicSealPayload",
    }
    with pytest.raises(ValidationError):
        _contract_validator(atomic_schema).validate(payload)


def test_display_only_feature_text_is_valid_but_excluded_from_identity() -> None:
    schema = _json(HANDOFF_SCHEMA)
    happy = _json(HANDOFF_EXAMPLE)["happy_path"]
    original = copy.deepcopy(happy["reference_artifacts"][0]["feature_spec"])
    changed = copy.deepcopy(original)
    changed["availability"]["display_value"] = "A different display-only label"
    feature_schema = _json(EXTERNAL_FEATURE_SCHEMA)
    _contract_validator(feature_schema).validate(original)
    _contract_validator(feature_schema).validate(changed)
    assert bundle_module._canonical_external_feature_identity(  # noqa: SLF001
        original
    ) == bundle_module._canonical_external_feature_identity(changed)  # noqa: SLF001
    assert schema["$defs"]["referenceArtifact"]["properties"]["feature_spec"] == {
        "$ref": "https://lo2cin4bt/contracts/runtime/external-feature-time-v1.schema.json"
    }


def test_metadata_byte_reservations_bound_full_descriptor_payloads() -> None:
    happy = _json(HANDOFF_EXAMPLE)["happy_path"]
    descriptors = [
        happy["execution_artifact"],
        *happy["reference_artifacts"],
    ]
    canonical_descriptor_bytes = []
    for descriptor in descriptors:
        without_accounting = {
            key: value
            for key, value in descriptor.items()
            if key != "metadata_accounting"
        }
        encoded = _encoded_bytes(without_accounting) + sum(
            _encoded_bytes(window) for window in without_accounting["session_windows"]
        )
        canonical_descriptor_bytes.append(encoded)
        assert descriptor["metadata_accounting"]["reserved_encoded_bytes"] == encoded
    assert happy["aggregate_metadata"]["reserved_encoded_bytes"] == sum(
        canonical_descriptor_bytes
    )


def test_forged_cleanup_probe_asserts_unallocated_artifact_itself_survives() -> None:
    tree = ast.parse(ORIGINAL_RED.read_text(encoding="utf-8"))
    target = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name
        == "test_real_v3_rejects_forged_or_alias_owned_root_without_external_cleanup"
    )
    body = ast.unparse(target)
    assert "state.unallocated_paths" in body
    assert "state.owned_paths" in body
    assert "state.external_sentinel.parent" in body
    assert ".is_file()" in body
