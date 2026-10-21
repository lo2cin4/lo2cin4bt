"""Phase 1 public atomic-seal acceptance probes.

Public draft interface::

    seal_market_data_bundle_v3(
        draft_manifest,
        ingress_root,
        output_root,
        batch_rows=8_192,
        timeout=30,
    ) -> {status, bundle_id, content_hash, bundle_root, idempotent}

Python is transport only.  Rust owns typed validation, logical hashes,
eligibility derivation, manifest-last durability, and the atomic final rename.
"""

from __future__ import annotations

import importlib
import json
import os
import subprocess
import time
from pathlib import Path

import pytest

from runtime_transport.rust_core_bridge import _rust_target_root


REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = (
    REPO_ROOT
    / "backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
)
INGRESS_ROOT = REPO_ROOT / "tests/fixtures/v230/cross-market-replay-v1"
DEBUG_ENGINE = (
    _rust_target_root()
    / "debug"
    / ("engine_service_cli.exe" if os.name == "nt" else "engine_service_cli")
)
RELEASE_ENGINE = (
    _rust_target_root()
    / "release"
    / ("engine_service_cli.exe" if os.name == "nt" else "engine_service_cli")
)
KERNEL_SOURCE = REPO_ROOT / "rust/lo2cin4bt_core/src/market_data_kernel.rs"
CARGO_LOCK = REPO_ROOT / "rust/lo2cin4bt_core/Cargo.lock"


def _public_seal_entrypoint():
    module = importlib.import_module("dataloader.market_data_bundle")
    assert hasattr(module, "seal_market_data_bundle_v3"), (
        "RED V230_GAP_MDB_V3_ATOMIC_SEAL_UNAVAILABLE"
    )
    return module.seal_market_data_bundle_v3


def _draft() -> dict:
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def _seal_envelope(output_root: Path, request_id: str) -> dict:
    return {
        "protocol_version": "engine_service.v1",
        "request_id": request_id,
        "command": "execute",
        "operation": "market_data_bundle_v3_seal",
        "payload": {
            "draft_manifest": _draft(),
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


def _spawn_debug_engine(environment: dict[str, str]) -> subprocess.Popen[str]:
    assert DEBUG_ENGINE.is_file(), "run cargo build --locked before atomic kill probes"
    assert DEBUG_ENGINE.stat().st_mtime_ns >= max(
        KERNEL_SOURCE.stat().st_mtime_ns, CARGO_LOCK.stat().st_mtime_ns
    ), "debug engine is stale relative to the kernel/lock identity"
    return subprocess.Popen(
        [str(DEBUG_ENGINE)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        env=environment,
    )


def _send(process: subprocess.Popen[str], envelope: dict) -> None:
    assert process.stdin is not None
    process.stdin.write(json.dumps(envelope, separators=(",", ":")) + "\n")
    process.stdin.flush()


def _terminal(process: subprocess.Popen[str], request_id: str) -> dict:
    assert process.stdout is not None
    while True:
        line = process.stdout.readline()
        assert line, process.stderr.read() if process.stderr else "engine exited"
        response = json.loads(line)
        if (
            response.get("request_id") == request_id
            and response.get("status") != "progress"
        ):
            return response


def _wait_for_single(root: Path, pattern: str, *, timeout: float = 10.0) -> Path:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        candidates = list(root.glob(pattern))
        if len(candidates) == 1:
            return candidates[0]
        time.sleep(0.02)
    raise AssertionError(f"expected one {pattern} under {root}")


def test_atomic_seal_then_public_replay(tmp_path: Path) -> None:
    seal = _public_seal_entrypoint()(_draft(), INGRESS_ROOT, tmp_path, batch_rows=2)
    root = Path(seal["bundle_root"])
    manifest = json.loads((root / "manifest.json").read_text(encoding="utf-8"))
    module = importlib.import_module("dataloader.market_data_bundle")
    replay = module.validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)
    assert seal["status"] == replay["status"] == "pass"
    assert seal["content_hash"] == replay["sealed_identity"]


def test_atomic_seal_exposes_only_complete_manifest_and_tables(tmp_path: Path) -> None:
    result = _public_seal_entrypoint()(_draft(), INGRESS_ROOT, tmp_path, batch_rows=2)
    root = Path(result["bundle_root"])
    assert (root / "manifest.json").is_file()
    assert not (root / ".seal-owner-initial.json").exists()
    assert not (root / ".seal-owner-ready.json").exists()
    assert not (root / ".seal-owner.lock").exists()
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-seal-*"))


def test_atomic_seal_failure_never_exposes_readable_final(tmp_path: Path) -> None:
    import shutil

    ingress = tmp_path / "ingress"
    output = tmp_path / "output"
    shutil.copytree(INGRESS_ROOT, ingress)
    output.mkdir()
    (ingress / "tables/execution_rows.parquet").write_bytes(b"corrupt")
    with pytest.raises(Exception):
        _public_seal_entrypoint()(_draft(), ingress, output, batch_rows=2)
    assert not list(output.glob("mdbv3-sha256-*"))
    assert not list(output.glob(".lo2cin4bt-mdbv3-seal-*"))


def test_atomic_seal_preflights_ingress_parquet_footer_before_builder(
    tmp_path: Path,
) -> None:
    import shutil

    ingress = tmp_path / "ingress"
    output = tmp_path / "output"
    shutil.copytree(INGRESS_ROOT, ingress)
    output.mkdir()
    metadata_bytes = 16 * 1024 * 1024 + 1
    (ingress / "tables/execution_rows.parquet").write_bytes(
        (b"\0" * metadata_bytes) + metadata_bytes.to_bytes(4, "little") + b"PAR1"
    )
    with pytest.raises(Exception, match="Parquet footer metadata"):
        _public_seal_entrypoint()(_draft(), ingress, output, batch_rows=2)
    assert not list(output.glob("mdbv3-sha256-*"))


def test_atomic_seal_rejects_source_and_output_path_escape(tmp_path: Path) -> None:
    draft = _draft()
    draft["tables"]["execution_rows"]["path"] = "../escape.parquet"
    output = tmp_path / "output"
    output.mkdir()
    with pytest.raises(Exception, match="unsafe MarketDataBundle table path"):
        _public_seal_entrypoint()(draft, INGRESS_ROOT, output, batch_rows=2)


def test_atomic_seal_is_idempotent_only_for_exact_sealed_identity(
    tmp_path: Path,
) -> None:
    seal_fn = _public_seal_entrypoint()
    first = seal_fn(_draft(), INGRESS_ROOT, tmp_path, batch_rows=2)
    second = seal_fn(_draft(), INGRESS_ROOT, tmp_path, batch_rows=2)
    assert first["idempotent"] is False
    assert second["idempotent"] is True


def test_atomic_seal_rejects_existing_identity_with_tampered_manifest(
    tmp_path: Path,
) -> None:
    seal_fn = _public_seal_entrypoint()
    first = seal_fn(_draft(), INGRESS_ROOT, tmp_path, batch_rows=2)
    manifest_path = Path(first["bundle_root"]) / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["seal"]["content_hash"] = "f" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(Exception, match="conflicts with a different identity"):
        seal_fn(_draft(), INGRESS_ROOT, tmp_path, batch_rows=2)


def test_atomic_seal_rejects_caller_batch_above_server_ceiling(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="8192"):
        _public_seal_entrypoint()(_draft(), INGRESS_ROOT, tmp_path, batch_rows=8193)


def test_post_writer_corruption_is_rejected_before_final_publish(
    tmp_path: Path,
) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_CORRUPT_STAGED_TABLE": "execution_rows",
    }
    process = _spawn_debug_engine(environment)
    _send(process, _seal_envelope(tmp_path, "corrupt-staged"))
    response = _terminal(process, "corrupt-staged")
    process.kill()
    process.wait(timeout=5)
    assert response["status"] == "error"
    assert not list(tmp_path.glob("mdbv3-sha256-*"))
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-seal-*"))


def test_kill_after_control_lock_before_initial_marker_recovers(tmp_path: Path) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "after_control_lock",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    first = _spawn_debug_engine(environment)
    _send(first, _seal_envelope(tmp_path, "control-only"))
    sidecar = _wait_for_single(tmp_path, ".lo2cin4bt-mdbv3-control-*")
    assert (sidecar / "owner.lock").is_file()
    assert not (sidecar / "initial.json").exists()
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-seal-*"))
    first.kill()
    first.wait(timeout=5)

    second = _spawn_debug_engine(os.environ.copy())
    _send(second, _seal_envelope(tmp_path, "control-recovery"))
    response = _terminal(second, "control-recovery")
    second.kill()
    second.wait(timeout=5)
    assert response["status"] == "ok"
    assert response["result"]["stale_staging_recovered"] == 1
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-control-*"))


def test_truncated_initial_marker_without_staging_is_cleaned(tmp_path: Path) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "after_initial",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    first = _spawn_debug_engine(environment)
    _send(first, _seal_envelope(tmp_path, "truncate-initial"))
    sidecar = _wait_for_single(tmp_path, ".lo2cin4bt-mdbv3-control-*")
    initial = sidecar / "initial.json"
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not initial.is_file():
        time.sleep(0.02)
    assert initial.is_file()
    first.kill()
    first.wait(timeout=5)
    initial.write_bytes(b"{")

    second = _spawn_debug_engine(os.environ.copy())
    _send(second, _seal_envelope(tmp_path, "truncate-initial-recovery"))
    response = _terminal(second, "truncate-initial-recovery")
    second.kill()
    second.wait(timeout=5)
    assert response["status"] == "ok"
    assert response["result"]["stale_staging_recovered"] == 1


@pytest.mark.parametrize("pause_point", ["after_staging", "after_ready"])
def test_kill_during_staging_or_ready_recovers_exact_owned_tree(
    tmp_path: Path, pause_point: str
) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": pause_point,
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    first = _spawn_debug_engine(environment)
    _send(first, _seal_envelope(tmp_path, f"kill-{pause_point}"))
    staging = _wait_for_single(tmp_path, ".lo2cin4bt-mdbv3-seal-*")
    deadline = time.monotonic() + 10
    while (
        time.monotonic() < deadline
        and not (staging / ".seal-owner-initial.json").is_file()
    ):
        time.sleep(0.02)
    assert (staging / ".seal-owner-initial.json").is_file()
    if pause_point == "after_ready":
        deadline = time.monotonic() + 10
        while (
            time.monotonic() < deadline
            and not (staging / ".seal-owner-ready.json").is_file()
        ):
            time.sleep(0.02)
        assert (staging / ".seal-owner-ready.json").is_file()
    first.kill()
    first.wait(timeout=5)

    second = _spawn_debug_engine(os.environ.copy())
    _send(second, _seal_envelope(tmp_path, f"recover-{pause_point}"))
    response = _terminal(second, f"recover-{pause_point}")
    second.kill()
    second.wait(timeout=5)
    assert response["status"] == "ok"
    assert response["result"]["stale_staging_recovered"] == 1
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-seal-*"))
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-control-*"))


def test_truncated_ready_marker_cleans_only_owned_staging(tmp_path: Path) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "after_ready",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    first = _spawn_debug_engine(environment)
    _send(first, _seal_envelope(tmp_path, "truncate-ready"))
    sidecar = _wait_for_single(tmp_path, ".lo2cin4bt-mdbv3-control-*")
    staging = _wait_for_single(tmp_path, ".lo2cin4bt-mdbv3-seal-*")
    ready = sidecar / "ready.json"
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and not ready.is_file():
        time.sleep(0.02)
    assert ready.is_file()
    first.kill()
    first.wait(timeout=5)
    ready.write_bytes(b"{")

    second = _spawn_debug_engine(os.environ.copy())
    _send(second, _seal_envelope(tmp_path, "truncate-ready-recovery"))
    response = _terminal(second, "truncate-ready-recovery")
    second.kill()
    second.wait(timeout=5)
    assert response["status"] == "ok"
    assert response["result"]["stale_staging_recovered"] == 1
    assert not staging.exists()


@pytest.mark.parametrize("marker_payload", [None, b"{"])
def test_invalid_or_missing_sidecar_authority_never_deletes_exact_prefix_staging(
    tmp_path: Path, marker_payload: bytes | None
) -> None:
    token = "f" * 64
    sidecar = tmp_path / f".lo2cin4bt-mdbv3-control-{token}"
    staging = tmp_path / f".lo2cin4bt-mdbv3-seal-{token}"
    sidecar.mkdir()
    (sidecar / "owner.lock").write_bytes(b"")
    if marker_payload is not None:
        (sidecar / "initial.json").write_bytes(marker_payload)
    staging.mkdir()
    sentinel = staging / "external-sentinel"
    sentinel.write_text("preserve", encoding="utf-8")

    with pytest.raises(Exception, match="quarantined"):
        _public_seal_entrypoint()(_draft(), INGRESS_ROOT, tmp_path, batch_rows=2)
    assert sentinel.read_text(encoding="utf-8") == "preserve"


def test_kill_before_rename_recovers_only_stale_owned_staging(tmp_path: Path) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "pre_rename",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    first = _spawn_debug_engine(environment)
    _send(first, _seal_envelope(tmp_path, "kill-window"))
    deadline = time.monotonic() + 10
    staging: Path | None = None
    while time.monotonic() < deadline:
        candidates = list(tmp_path.glob(".lo2cin4bt-mdbv3-seal-*"))
        if candidates and (candidates[0] / "manifest.json").is_file():
            staging = candidates[0]
            break
        time.sleep(0.02)
    assert staging is not None
    assert staging.parent.resolve() == tmp_path.resolve()
    assert (staging / ".seal-owner-initial.json").is_file()
    assert (staging / ".seal-owner-ready.json").is_file()
    assert list(tmp_path.glob(".lo2cin4bt-mdbv3-control-*"))
    first.kill()
    first.wait(timeout=5)
    assert not list(tmp_path.glob("mdbv3-sha256-*"))

    second = _spawn_debug_engine(os.environ.copy())
    _send(second, _seal_envelope(tmp_path, "recover-window"))
    response = _terminal(second, "recover-window")
    second.kill()
    second.wait(timeout=5)
    assert response["status"] == "ok"
    assert response["result"]["stale_staging_recovered"] == 1
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-seal-*"))
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-control-*"))
    assert Path(response["result"]["bundle_root"]).joinpath("manifest.json").is_file()


def test_concurrent_same_bundle_publish_then_stale_pre_rename_recovers(
    tmp_path: Path,
) -> None:
    paused_environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "pre_rename",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    stale = _spawn_debug_engine(paused_environment)
    _send(stale, _seal_envelope(tmp_path, "stale-concurrent"))
    stale_staging = _wait_for_single(tmp_path, ".lo2cin4bt-mdbv3-seal-*")
    deadline = time.monotonic() + 10
    while (
        time.monotonic() < deadline and not (stale_staging / "manifest.json").is_file()
    ):
        time.sleep(0.02)
    assert (stale_staging / "manifest.json").is_file()

    publisher = _spawn_debug_engine(os.environ.copy())
    _send(publisher, _seal_envelope(tmp_path, "concurrent-publisher"))
    published = _terminal(publisher, "concurrent-publisher")
    publisher.kill()
    publisher.wait(timeout=5)
    assert published["status"] == "ok"
    final_root = Path(published["result"]["bundle_root"])
    assert (final_root / "manifest.json").is_file()
    assert not (final_root / ".seal-owner-ready.json").exists()

    stale.kill()
    stale.wait(timeout=5)
    recovery = _spawn_debug_engine(os.environ.copy())
    _send(recovery, _seal_envelope(tmp_path, "concurrent-recovery"))
    recovered = _terminal(recovery, "concurrent-recovery")
    recovery.kill()
    recovery.wait(timeout=5)
    assert recovered["status"] == "ok"
    assert recovered["result"]["idempotent"] is True
    assert recovered["result"]["stale_staging_recovered"] == 1
    assert not stale_staging.exists()
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-control-*"))


def test_locked_release_binary_contains_no_debug_fault_hook_names() -> None:
    assert RELEASE_ENGINE.is_file()
    assert RELEASE_ENGINE.stat().st_mtime_ns >= max(
        KERNEL_SOURCE.stat().st_mtime_ns, CARGO_LOCK.stat().st_mtime_ns
    )
    payload = RELEASE_ENGINE.read_bytes()
    for forbidden in [
        b"LO2CIN4BT_TEST_CORRUPT_STAGED_TABLE",
        b"LO2CIN4BT_TEST_SEAL_PAUSE_POINT",
        b"LO2CIN4BT_TEST_SEAL_PAUSE_MS",
    ]:
        assert forbidden not in payload


def test_kill_after_rename_replays_final_then_cleans_sidecar(tmp_path: Path) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "post_rename",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    first = _spawn_debug_engine(environment)
    _send(first, _seal_envelope(tmp_path, "post-rename-kill"))
    deadline = time.monotonic() + 10
    final_root: Path | None = None
    while time.monotonic() < deadline:
        candidates = list(tmp_path.glob("mdbv3-sha256-*"))
        if candidates and (candidates[0] / ".seal-owner-ready.json").is_file():
            final_root = candidates[0]
            break
        time.sleep(0.02)
    assert final_root is not None
    first.kill()
    first.wait(timeout=5)
    assert (final_root / "manifest.json").is_file()

    second = _spawn_debug_engine(os.environ.copy())
    _send(second, _seal_envelope(tmp_path, "post-rename-recover"))
    response = _terminal(second, "post-rename-recover")
    second.kill()
    second.wait(timeout=5)
    assert response["status"] == "ok"
    assert response["result"]["idempotent"] is True
    assert response["result"]["stale_staging_recovered"] == 1
    assert (final_root / "manifest.json").is_file()
    assert not (final_root / ".seal-owner-initial.json").exists()
    assert not (final_root / ".seal-owner-ready.json").exists()
    assert not list(tmp_path.glob(".lo2cin4bt-mdbv3-control-*"))


def test_kill_between_final_marker_cleanup_steps_preserves_authority_and_recovers(
    tmp_path: Path,
) -> None:
    environment = {
        **os.environ,
        "LO2CIN4BT_TEST_SEAL_PAUSE_POINT": "after_initial_final_marker_cleanup",
        "LO2CIN4BT_TEST_SEAL_PAUSE_MS": "10000",
    }
    first = _spawn_debug_engine(environment)
    _send(first, _seal_envelope(tmp_path, "partial-final-marker-cleanup"))
    final_root = _wait_for_single(tmp_path, "mdbv3-sha256-*")
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        initial_missing = not (final_root / ".seal-owner-initial.json").exists()
        ready_present = (final_root / ".seal-owner-ready.json").is_file()
        if initial_missing and ready_present:
            break
        time.sleep(0.02)
    assert not (final_root / ".seal-owner-initial.json").exists()
    assert (final_root / ".seal-owner-ready.json").is_file()
    sidecar = _wait_for_single(tmp_path, ".lo2cin4bt-mdbv3-control-*")
    first.kill()
    first.wait(timeout=5)
    assert sidecar.is_dir()

    second = _spawn_debug_engine(os.environ.copy())
    _send(second, _seal_envelope(tmp_path, "partial-final-marker-recovery"))
    response = _terminal(second, "partial-final-marker-recovery")
    second.kill()
    second.wait(timeout=5)
    assert response["status"] == "ok"
    assert response["result"]["idempotent"] is True
    assert response["result"]["stale_staging_recovered"] == 1
    assert (final_root / "manifest.json").is_file()
    assert not (final_root / ".seal-owner-initial.json").exists()
    assert not (final_root / ".seal-owner-ready.json").exists()
    assert not sidecar.exists()
