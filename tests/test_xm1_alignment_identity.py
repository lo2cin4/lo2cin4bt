from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator, ValidationError


ROOT = Path(__file__).resolve().parents[1]
PUBLIC_CONFIG = ROOT / "backtester" / "contracts" / "strategy" / "examples" / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
MDB_SCHEMA = ROOT / "backtester" / "contracts" / "runtime" / "market-data-bundle-v3.schema.json"


def _config() -> dict[str, Any]:
    return json.loads(PUBLIC_CONFIG.read_text(encoding="utf-8"))


def _feature(policy: str | None = None) -> dict[str, Any]:
    feature = deepcopy(_config()["data"]["external_features"][0])
    if policy == "asof_available.v1":
        feature["alignment"]["policy_version"] = policy
        feature["alignment"]["session_relation"] = "latest_available_at_destination_cutoff"
        feature["alignment"]["carry_policy"] = "bounded_by_max_age"
    return feature


def _canonical(feature: dict[str, Any]) -> dict[str, Any]:
    from dataloader.market_data_bundle import _canonical_external_feature_identity

    return _canonical_external_feature_identity(feature)


def _digest(identity: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def test_legacy_identity_omits_policy_and_is_deterministic() -> None:
    identity = _canonical(_feature())
    assert "policy_version" not in identity["alignment"]
    assert identity["alignment"] == {
        "destination_execution_stream_id": "execution_daily",
        "destination_calendar_id": "XNYS",
        "destination_timezone": "America/New_York",
        "session_relation": "same_official_session_label",
        "carry_policy": "forbidden",
        "order_cutoff": {
            "model": "explicit_utc_timestamp_evidence",
            "timestamp_field": "order_cutoff_timestamp",
            "destination_open_field": "destination_open_timestamp",
            "comparison": "available_time <= order_cutoff < destination_session_open",
        },
        "close_action": "pre_scheduled_destination_session_close",
        "missing_destination_close": "fail_run",
    }
    assert _digest(identity) == _digest(_canonical(_feature()))


def test_asof_identity_preserves_policy_and_uses_a_distinct_namespace() -> None:
    strict = _canonical(_feature())
    asof = _canonical(_feature("asof_available.v1"))
    assert asof["alignment"]["policy_version"] == "asof_available.v1"
    assert asof["alignment"]["session_relation"] == "latest_available_at_destination_cutoff"
    assert asof["alignment"]["carry_policy"] == "bounded_by_max_age"
    assert _digest(asof) != _digest(strict)


@pytest.mark.parametrize(
    "mutation",
    [
        lambda feature: feature.__setitem__("calendar_id", "XNYS"),
        lambda feature: feature.__setitem__("timezone", "UTC"),
        lambda feature: feature["availability"].__setitem__("lag", "PT2S"),
        lambda feature: feature["availability"].__setitem__("max_age", "P2D"),
    ],
)
def test_each_source_availability_identity_input_changes_namespace(mutation: Any) -> None:
    baseline = _canonical(_feature())
    changed = _feature()
    mutation(changed)
    assert _digest(_canonical(changed)) != _digest(baseline)


def test_mdb_schema_accepts_identity_branch_and_rejects_unknown_or_mixed_policy() -> None:
    manifest = json.loads(
        (ROOT / "backtester" / "contracts" / "runtime" / "examples" / "market-data-bundle-v3.example.json").read_text(encoding="utf-8")
    )
    schema = json.loads(MDB_SCHEMA.read_text(encoding="utf-8"))
    validator = Draft202012Validator(schema)
    validator.validate(manifest)
    identity = _canonical(_feature("asof_available.v1"))
    manifest["reference_streams"][0]["feature_identity"] = identity
    assert manifest["reference_streams"][0]["feature_identity"] == identity
    validator.validate(manifest)
    unknown_identity = deepcopy(identity)
    unknown_identity["alignment"]["policy_version"] = "future.v9"
    unknown_identity["alignment"]["session_relation"] = "same_official_session_label"
    unknown_identity["alignment"]["carry_policy"] = "forbidden"
    manifest["reference_streams"][0]["feature_identity"] = unknown_identity
    with pytest.raises(ValidationError):
        validator.validate(manifest)
    mixed_identity = deepcopy(identity)
    mixed_identity["alignment"]["session_relation"] = "same_official_session_label"
    mixed_identity["alignment"]["carry_policy"] = "forbidden"
    manifest["reference_streams"][0]["feature_identity"] = mixed_identity
    with pytest.raises(ValidationError):
        validator.validate(manifest)
    missing_identity = deepcopy(identity)
    missing_identity["alignment"].pop("policy_version")
    manifest["reference_streams"][0]["feature_identity"] = missing_identity
    with pytest.raises(ValidationError):
        validator.validate(manifest)
    null_identity = deepcopy(identity)
    null_identity["alignment"]["policy_version"] = None
    manifest["reference_streams"][0]["feature_identity"] = null_identity
    with pytest.raises(ValidationError):
        validator.validate(manifest)


def test_v3_requirements_reject_reusing_legacy_sealed_identity_for_asof_request() -> None:
    from dataloader.market_data_bundle import _validate_v3_reference_requirements

    manifest = json.loads(
        (ROOT / "backtester" / "contracts" / "runtime" / "examples" / "market-data-bundle-v3.example.json").read_text(encoding="utf-8")
    )
    feature = deepcopy(manifest["reference_streams"][0]["feature_identity"])
    feature["availability"]["display_value"] = "fixture display"
    _validate_v3_reference_requirements(
        manifest=manifest,
        requirements={"external_features": [feature]},
    )
    feature["alignment"]["policy_version"] = "asof_available.v1"
    feature["alignment"]["session_relation"] = "latest_available_at_destination_cutoff"
    feature["alignment"]["carry_policy"] = "bounded_by_max_age"
    with pytest.raises(ValueError, match="identity does not match"):
        _validate_v3_reference_requirements(
            manifest=manifest,
            requirements={"external_features": [feature]},
        )
