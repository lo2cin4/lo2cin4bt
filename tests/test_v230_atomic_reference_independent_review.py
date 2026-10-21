"""Independent review probes for the atomic reference-ingress cutover.

These tests encode two production boundaries which are easy to satisfy in a
direct helper test while still being absent from the active loader/service
route.  They intentionally stay outside production code.
"""

from __future__ import annotations

import copy
import inspect
import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from runtime_transport.rust_core_bridge import _rust_target_root
from dataloader.market_data_bundle import MarketDataBundleV3
from dataloader.market_data_loader import MultiAssetMarketDataLoader


REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-bundle-v3.example.json"
)
FEATURE_PATH = MANIFEST_PATH.with_name("external-feature-time-v1.example.json")
INGRESS_ROOT = REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1"
DEBUG_ENGINE = (
    _rust_target_root()
    / "debug"
    / ("engine_service_cli.exe" if os.name == "nt" else "engine_service_cli")
)


def _request(request_id: str, output_root: Path) -> dict[str, object]:
    return {
        "protocol_version": "engine_service.v1",
        "request_id": request_id,
        "command": "execute",
        "operation": "market_data_bundle_v3_seal",
        "payload": {
            "draft_manifest": json.loads(MANIFEST_PATH.read_text(encoding="utf-8")),
            "ingress_root": str(INGRESS_ROOT.resolve()),
            "output_root": str(output_root.resolve()),
            "batch_rows": 2,
        },
        "deadline_unix_ms": int(time.time() * 1000) + 30_000,
        "resource_budget": {
            "max_operation_ms": 30_000,
            "max_payload_bytes": 8 * 1024 * 1024,
        },
    }


def _send(process: subprocess.Popen[str], payload: dict[str, object]) -> None:
    assert process.stdin is not None
    process.stdin.write(json.dumps(payload, separators=(",", ":")) + "\n")
    process.stdin.flush()


def test_active_v3_loader_forwards_frozen_reference_artifacts_to_atomic_seal() -> None:
    """The active loader, not only a direct helper caller, must hand refs to Rust."""

    source = inspect.getsource(MultiAssetMarketDataLoader.load_bundle)
    coordinator = inspect.getsource(
        MultiAssetMarketDataLoader._collect_v3_atomic_ingress_handoff
    )
    assert "frames = self.load(" not in source
    assert "reference_artifacts" in coordinator
    assert "run_market_data_bundle_v3_atomic_ingress_seal_via_cli" in coordinator


def test_full_reference_time_contract_is_part_of_request_manifest_identity() -> None:
    """Changing max-age semantics must invalidate an already sealed identity."""

    bundle = MarketDataBundleV3.open(MANIFEST_PATH)
    execution = bundle.read_manifest()["execution_stream"]
    feature = json.loads(FEATURE_PATH.read_text(encoding="utf-8"))
    request = {
        "data_requirements": {
            "bundle_schema_version": "market_data_bundle.v3",
            "symbols": list(execution["symbols"]),
            "external_features": [feature],
            "bar_time": {
                "session_model": {
                    "calendar_id": execution["calendar_id"],
                    "timezone": execution["timezone"],
                    "session_scope": execution["session_scope"],
                },
                "price_model": {"price_basis": execution["price_basis"]},
                "streams": [
                    {
                        "stream_id": execution["stream_id"],
                        "source": {"provider_id": execution["provider_id"]},
                        "bar_spec": copy.deepcopy(execution["bar_spec"]),
                        "timestamp_semantics": copy.deepcopy(
                            execution["timestamp_semantics"]
                        ),
                    }
                ],
            },
        },
        "strategy": {"stream_binding": {"execution_stream_id": execution["stream_id"]}},
    }
    bundle.validate_against_engine_request(request)

    changed = copy.deepcopy(request)
    changed["data_requirements"]["external_features"][0]["availability"][  # type: ignore[index]
        "max_age"
    ] = "PT1H"
    with pytest.raises(ValueError, match="identity"):
        bundle.validate_against_engine_request(changed)


def test_cancel_before_atomic_reference_publish_leaves_zero_public_bundle(
    tmp_path: Path,
) -> None:
    """An accepted pre-commit cancel must stop the seal before final rename."""

    assert DEBUG_ENGINE.is_file(), "build the focused debug engine before this probe"
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "pre_rename",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "2000",
    }
    process = subprocess.Popen(
        [str(DEBUG_ENGINE)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        env=environment,
    )
    try:
        target_id = "atomic-reference-cancel-target"
        _send(process, _request(target_id, tmp_path))
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            staging = list(tmp_path.glob(".lo2cin4bt-mdbv3-seal-*"))
            if staging and (staging[0] / "manifest.json").is_file():
                break
            time.sleep(0.02)
        else:
            raise AssertionError("seal never reached the pre-rename cancellation point")

        _send(
            process,
            {
                "protocol_version": "engine_service.v1",
                "request_id": "atomic-reference-cancel-control",
                "command": "cancel",
                "payload": {"target_request_id": target_id},
                "deadline_unix_ms": int(time.time() * 1000) + 10_000,
                "resource_budget": {
                    "max_operation_ms": 10_000,
                    "max_payload_bytes": 1024,
                },
            },
        )

        assert process.stdout is not None
        terminal: dict[str, dict[str, object]] = {}
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline and len(terminal) < 2:
            line = process.stdout.readline()
            if not line:
                raise AssertionError(
                    process.stderr.read() if process.stderr else "engine exited"
                )
            response = json.loads(line)
            if response.get("status") != "progress":
                terminal[str(response["request_id"])] = response

        assert terminal["atomic-reference-cancel-control"]["status"] == "ok"
        canceled = terminal[target_id]
        assert canceled["status"] == "error"
        assert canceled["error"]["code"] == "canceled"  # type: ignore[index]
        assert not list(tmp_path.glob("mdbv3-sha256-*"))
    finally:
        process.kill()
        process.wait(timeout=5)
