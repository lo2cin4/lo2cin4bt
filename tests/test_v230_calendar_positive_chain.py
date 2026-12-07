"""Positive calendar-chain harness; Rust execution is explicitly A-gated."""

from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from pathlib import Path
import subprocess

import pyarrow.parquet as pq
import pytest

from runtime_transport import EngineServiceClient
from runtime_transport import rust_core_bridge as bridge

from tests.support.v230_calendar_chain_fixture import (
    build_atomic_request,
    build_calendar_chain_case,
    build_draft_manifest,
    build_private_qqq_vix_case,
    build_qqq_vix_regression_case,
    explicit_engine_binary,
    stage_synthetic_ingress,
    validate_causal_rows,
    validate_request_integrity,
)


def _client(binary: Path) -> EngineServiceClient:
    def start() -> subprocess.Popen[str]:
        return subprocess.Popen(
            [str(binary)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            bufsize=1,
        )

    return EngineServiceClient(
        start,
        availability_check=lambda: True,
        readiness_timeout=60,
    )


def _run_actual_chain(
    case,
    tmp_path: Path,
    client: EngineServiceClient,
    *,
    run_root: Path | None = None,
) -> tuple[Path, dict, dict]:
    run_root = (run_root or tmp_path).resolve()
    validate_causal_rows(case)
    validate_request_integrity(case.request)
    ingress = stage_synthetic_ingress(case, run_root / "ingress")
    atomic_request = build_atomic_request(case, ingress)
    draft = build_draft_manifest(case, atomic_request)
    sealed_root = run_root / "sealed"
    sealed_root.mkdir()

    seal_result = bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(
        atomic_request,
        draft_manifest=draft,
        output_root=sealed_root,
        batch_rows=8_192,
        timeout=120,
    )
    bundle_root = Path(str(seal_result["bundle_root"])).resolve()
    manifest = json.loads((bundle_root / "manifest.json").read_text(encoding="utf-8"))
    _replay = bridge.run_market_data_bundle_v3_replay_via_cli(
        {
            "manifest": manifest,
            "bundle_root": str(bundle_root),
            "batch_rows": 8_192,
        },
        timeout=120,
    )
    response = client.execute_engine_request(
        case.request,
        manifest,
        market_data_bundle_root=str(bundle_root),
        timeout=120,
        artifact_output_dir=str(run_root / "result"),
        artifact_run_id=case.request["request_id"],
    )
    return bundle_root, manifest, response


def _persist_private_2000_evidence(
    *,
    case,
    binary: Path,
    binary_sha256: str,
    bundle_root: Path,
    manifest: dict,
    response: dict,
    evidence_root: Path,
) -> None:
    repo_root = Path(__file__).resolve().parents[1]

    def repo_relative(path: Path) -> str:
        raw = str(path)
        if raw.startswith("\\\\?\\"):
            raw = raw[4:]
        return Path(raw).resolve().relative_to(repo_root).as_posix()

    result_root = evidence_root / "result"
    equity_paths = sorted(result_root.rglob("equity_curve.parquet"))
    if len(equity_paths) != 1:
        raise AssertionError(
            f"expected exactly one persisted equity_curve.parquet, got {equity_paths}"
        )
    equity_table = pq.read_table(equity_paths[0])
    nav_column = next(
        (
            name
            for name in ("equity", "nav", "NAV", "Equity_value")
            if name in equity_table.column_names
        ),
        None,
    )
    cash_column = next(
        (
            name
            for name in ("cash", "cash_balance", "Cash_value")
            if name in equity_table.column_names
        ),
        None,
    )
    cash_weight_column = (
        "Cash_weight" if "Cash_weight" in equity_table.column_names else None
    )
    if nav_column is None or (cash_column is None and cash_weight_column is None):
        raise AssertionError(
            f"equity artifact lacks cash/NAV columns: {equity_table.column_names}"
        )
    nav_values = [float(value) for value in equity_table[nav_column].to_pylist()]
    if cash_column is not None:
        cash_values = [float(value) for value in equity_table[cash_column].to_pylist()]
        cash_oracle_source = cash_column
    else:
        cash_weights = [
            float(value) for value in equity_table[cash_weight_column].to_pylist()
        ]
        cash_values = [
            nav * weight for nav, weight in zip(nav_values, cash_weights, strict=True)
        ]
        cash_oracle_source = "Equity_value*Cash_weight"
    if len(nav_values) < 250 or len(cash_values) < 250:
        raise AssertionError("private 2000 evidence has fewer than 250 warmup rows")
    execution_identity = {}
    results = response.get("results")
    if isinstance(results, list) and results and isinstance(results[0], dict):
        execution_identity = dict(results[0].get("execution_identity") or {})
    relative_files = {}
    for path in sorted(evidence_root.rglob("*")):
        if not path.is_file() or path.name == "private_2000_actual.json":
            continue
        relative = repo_relative(path)
        relative_files[relative] = hashlib.sha256(path.read_bytes()).hexdigest()
    evidence = {
        "schema_version": "v230_private_qqq_vix_actual_evidence.v1",
        "case": "private_qqq_vix_2000_start_actual_chain",
        "request_binding": {
            "request_id": case.request["request_id"],
            "request_hash": case.request.get("request_hash"),
            "execution_identity": execution_identity,
            "manifest_content_hash": manifest.get("seal", {}).get("content_hash"),
        },
        "binary": {
            "path": binary.as_posix(),
            "sha256": binary_sha256,
        },
        "paths": {
            "evidence_root": repo_relative(evidence_root),
            "bundle_root": repo_relative(bundle_root),
            "result_root": repo_relative(result_root),
            "equity_curve": repo_relative(equity_paths[0]),
        },
        "date_grid": {
            "start": str(case.resolution.sessions[0]),
            "end": str(case.resolution.sessions[-1]),
            "session_count": len(case.resolution.sessions),
            "execution_rows": len(case.execution_rows),
            "reference_rows": len(case.reference_rows),
        },
        "readiness_oracle": {
            "calendar_id": manifest["execution_stream"]["calendar_id"],
            "timezone": manifest["execution_stream"]["timezone"],
            "reference_feature_id": manifest["reference_streams"][0]["feature_id"],
            "response_status": response.get("status", "ok"),
            "response_nonempty": bool(response),
        },
        "nav_cash_oracle": {
            "nav_column": nav_column,
            "cash_column": cash_column or cash_weight_column,
            "cash_oracle_source": cash_oracle_source,
            "rows": len(nav_values),
            "warmup_rows": 250,
            "warmup_nav": nav_values[:250],
            "warmup_cash": cash_values[:250],
            "first_nav": nav_values[0],
            "last_nav": nav_values[-1],
            "first_cash": cash_values[0],
            "last_cash": cash_values[-1],
        },
        "file_sha256": relative_files,
    }
    evidence_path = evidence_root / "private_2000_actual.json"
    evidence_path.write_text(
        json.dumps(evidence, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


@pytest.mark.parametrize(
    ("start_label", "end_exclusive"),
    [
        ("2000-01-03", "2000-12-31"),
        ("2006-09-11", "2007-10-01"),
    ],
)
def test_calendar_fixture_builds_resolved_250d_request(
    tmp_path: Path,
    start_label: str,
    end_exclusive: str,
) -> None:
    case = build_calendar_chain_case(
        start_label=start_label,
        end_exclusive=end_exclusive,
    )
    validate_causal_rows(case)
    validate_request_integrity(case.request)
    ingress = stage_synthetic_ingress(case, tmp_path / "ingress")
    atomic_request = build_atomic_request(case, ingress)
    draft = build_draft_manifest(case, atomic_request)

    assert case.request["data_requirements"]["start_date"] == start_label
    assert (
        case.request["data_requirements"]["external_features"][0]["source"]["window"][
            "start"
        ]
        == f"{start_label}T00:00:00Z"
    )
    assert atomic_request["schema_version"] == (
        "market_data_loader_v3_atomic_ingress_seal_request.v1"
    )
    assert len(atomic_request["reference_artifacts"]) == 1
    assert draft["schema_version"] == "market_data_bundle.v3"
    assert draft["execution_stream"]["calendar_id"] == "XNYS"
    assert draft["execution_stream"]["timezone"] == case.resolution.timezone
    assert draft["calendars"]["XNYS"]["timezone"] == case.resolution.timezone
    assert draft["reference_streams"][0]["feature_id"] == "vix_close"


def test_calendar_fixture_tamper_negative_preserves_request_hash_boundary() -> None:
    case = build_calendar_chain_case(
        start_label="2006-09-11",
        end_exclusive="2007-10-01",
    )
    tampered = deepcopy(case.request)
    tampered["strategy"]["strategy_id"] = "tampered-candidate"
    with pytest.raises(ValueError, match="request hash mismatch"):
        validate_request_integrity(tampered)


def test_qqq_vix_regression_fixture_preserves_strategy_semantics() -> None:
    case = build_qqq_vix_regression_case()
    validate_causal_rows(case)

    data = case.config["data"]
    feature = data["external_features"][0]
    computed = case.config["computed_fields"][0]
    signals = case.config["signals"]
    allocation = case.config["allocation"]
    actions = case.config["fill_model"]["actions"]

    assert case.request["data_requirements"]["symbols"] == ["QQQ"]
    assert feature["feature_id"] == "vix_close"
    assert feature["source"]["symbol"] == "^VIX"
    assert feature["calendar_id"] == "XNYS"
    assert feature["source"]["window"] == {
        "start": "2006-09-11T00:00:00Z",
        "end_exclusive": "2026-09-10T00:00:00Z",
    }
    assert computed["name"] == "vix_zscore_250"
    assert computed["source"] == "vix_close"
    assert computed["period"] == 250
    assert signals["entry"] == {
        "field": "vix_zscore_250",
        "op": "gt",
        "value": 7,
    }
    assert signals["exit"] == {
        "field": "vix_zscore_250",
        "op": "le",
        "value": 0,
    }
    assert allocation["method"] == "position_state"
    assert allocation["target_weight"] == 1.0
    assert allocation["cash_policy"] == "keep_unallocated_cash"
    assert [action["offset_bars"] for action in actions] == [1, 1]
    assert {action["signal"] for action in actions} == {"entry", "exit"}
    assert all(row["symbol"] == "QQQ" for row in case.execution_rows)


def test_qqq_vix_regression_2000_start_variant_only_shifts_dates() -> None:
    original = build_qqq_vix_regression_case()
    variant = build_qqq_vix_regression_case(start_label="2000-01-03")

    assert variant.start_label == "2000-01-03"
    assert variant.end_exclusive == "2026-09-10"
    assert variant.request["request_id"] == (
        "qqq-vix-calendar-regression-2000-01-03"
    )
    assert variant.request["data_requirements"]["start_date"] == "2000-01-03"
    assert variant.request["data_requirements"]["end_date"] == "2026-09-09"
    assert variant.config["data"]["external_features"][0]["source"]["window"] == {
        "start": "2000-01-03T00:00:00Z",
        "end_exclusive": "2026-09-10T00:00:00Z",
    }
    assert variant.config["signals"] == original.config["signals"]
    assert variant.config["computed_fields"] == original.config["computed_fields"]
    assert variant.config["allocation"] == original.config["allocation"]
    assert variant.config["fill_model"] == original.config["fill_model"]
    assert variant.config["risk"] == original.config["risk"]
    assert variant.config["data"]["external_features"][0]["calendar_id"] == (
        original.config["data"]["external_features"][0]["calendar_id"]
    )
    assert variant.resolution.timezone == original.resolution.timezone
    assert len(variant.resolution.sessions) > len(original.resolution.sessions)


def test_calendar_actual_chain_is_deferred_until_verified_a_binary(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verified = explicit_engine_binary()
    if verified is None:
        pytest.skip(
            "A engine binary path/hash are not supplied; Rust/Cargo execution is "
            "intentionally deferred"
        )
    binary, _digest = verified
    case = build_calendar_chain_case(
        start_label="2006-09-11",
        end_exclusive="2007-10-01",
    )
    client = _client(binary)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", client)
    bundle_root, manifest, response = _run_actual_chain(case, tmp_path, client)

    assert (bundle_root / "manifest.json").is_file()
    assert manifest["execution_stream"]["calendar_id"] == "XNYS"
    assert manifest["reference_streams"][0]["feature_id"] == "vix_close"
    assert (
        response["results"][0]["execution_identity"]["candidate_id"]
        == case.request["strategy"]["strategy_id"]
    )


def test_private_qqq_vix_actual_chain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verified = explicit_engine_binary()
    if verified is None:
        pytest.skip(
            "A engine binary path/hash are not supplied; Rust/Cargo execution is "
            "intentionally deferred"
        )
    binary, _digest = verified
    case = build_private_qqq_vix_case()
    client = _client(binary)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", client)
    bundle_root, manifest, response = _run_actual_chain(case, tmp_path, client)

    assert (bundle_root / "manifest.json").is_file()
    assert manifest["execution_stream"]["calendar_id"] == "XNYS"
    assert manifest["reference_streams"][0]["feature_id"] == "vix_close"
    assert response


def test_private_qqq_vix_2000_start_actual_chain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verified = explicit_engine_binary()
    if verified is None:
        pytest.skip(
            "A engine binary path/hash are not supplied; Rust/Cargo execution is "
            "intentionally deferred"
        )
    binary, _digest = verified
    case = build_private_qqq_vix_case(start_label="2000-01-03")
    client = _client(binary)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", client)
    evidence_root = (
        Path(__file__).resolve().parent
        / "repo-tracked_evidence"
        / "v230_private_2000_actual_20260922"
    )
    if evidence_root.exists():
        raise AssertionError(f"refusing to replace existing evidence: {evidence_root}")
    evidence_root.mkdir(parents=True)
    bundle_root, manifest, response = _run_actual_chain(
        case,
        tmp_path,
        client,
        run_root=evidence_root,
    )

    assert len(case.resolution.sessions) > 5_000
    assert case.request["data_requirements"]["start_date"] == "2000-01-03"
    assert case.request["data_requirements"]["end_date"] == "2026-09-09"
    assert (bundle_root / "manifest.json").is_file()
    assert manifest["execution_stream"]["calendar_id"] == "XNYS"
    assert manifest["reference_streams"][0]["feature_id"] == "vix_close"
    assert response
    _persist_private_2000_evidence(
        case=case,
        binary=binary,
        binary_sha256=_digest,
        bundle_root=bundle_root,
        manifest=manifest,
        response=response,
        evidence_root=evidence_root,
    )


def test_public_2000_calendar_actual_chain(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    verified = explicit_engine_binary()
    if verified is None:
        pytest.skip(
            "A engine binary path/hash are not supplied; Rust/Cargo execution is "
            "intentionally deferred"
        )
    binary, _digest = verified
    case = build_calendar_chain_case(
        start_label="2000-01-03",
        end_exclusive="2000-12-31",
    )
    client = _client(binary)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", client)
    bundle_root, manifest, response = _run_actual_chain(case, tmp_path, client)

    assert (bundle_root / "manifest.json").is_file()
    assert manifest["execution_stream"]["calendar_id"] == "XNYS"
    assert manifest["reference_streams"][0]["feature_id"] == "vix_close"
    assert response
