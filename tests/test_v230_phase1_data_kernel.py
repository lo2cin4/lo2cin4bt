from __future__ import annotations

import concurrent.futures
import hashlib
import json
import os
import shutil
import subprocess
import time
import tomllib
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from runtime_transport import EngineServiceError
from dataloader.market_data_bundle import (
    seal_market_data_bundle_v3,
    validate_market_data_bundle,
    validate_market_data_bundle_v3_replay,
)
from tests.v230_contract_oracle import (
    logical_rows_hash,
    market_data_bundle_seal_hash,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "market-data-bundle-v3.example.json"
)
FIXTURE_ROOT = REPO_ROOT / "tests" / "fixtures" / "v230" / "cross-market-replay-v1"
from runtime_transport.rust_core_bridge import _rust_target_root

ENGINE_BINARY = _rust_target_root() / "release" / (
    "engine_service_cli.exe" if os.name == "nt" else "engine_service_cli"
)
RUST_CRATE = REPO_ROOT / "rust" / "lo2cin4bt_core"


def _resolve_project_rust_authority() -> tuple[str, Path, Path, Path]:
    toolchain = tomllib.loads(
        (REPO_ROOT / "rust-toolchain.toml").read_text(encoding="utf-8")
    )
    channel = str(toolchain["toolchain"]["channel"])
    rustup_command = shutil.which("rustup")
    assert rustup_command is not None
    rustup_path = Path(rustup_command).resolve()
    # Capture the selected host layout once. The graph probe below still clears
    # polluted per-test variables and explicitly uses these verified paths.
    cargo_home = Path(os.environ.get("CARGO_HOME") or rustup_path.parent.parent)
    rustup_home = Path(
        os.environ.get("RUSTUP_HOME") or Path.home() / ".rustup"
    )
    environment = os.environ.copy()
    environment["CARGO_HOME"] = str(cargo_home)
    environment["RUSTUP_HOME"] = str(rustup_home)
    for key in (
        "LO2CIN4BT_RUST_HOME",
        "LO2CIN4BT_CARGO_HOME",
        "RUST_HOME",
        "RUSTUP_TOOLCHAIN",
        "CARGO_TARGET_DIR",
        "RUSTFLAGS",
        "CARGO_ENCODED_RUSTFLAGS",
    ):
        environment.pop(key, None)
    candidates = sorted((rustup_home / "toolchains").glob(f"{channel}-*/bin/cargo*"))
    installed = [p for p in candidates if p.name in {"cargo", "cargo.exe"}]
    if len(installed) == 1:
        cargo_path = installed[0].resolve()
        version = subprocess.run(
            [str(cargo_path), "--version"], capture_output=True, text=True,
            timeout=30, check=True, env=environment,
        ).stdout.split()
        assert version[:2] == ["cargo", channel], version
        return channel, cargo_path, cargo_home, rustup_home
    completed = subprocess.run(
        [str(rustup_path), "which", "cargo", "--toolchain", channel],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="strict",
        timeout=30,
        check=False,
        env=environment,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    cargo_path = Path(completed.stdout.strip()).resolve()
    assert cargo_path.is_file()
    return channel, cargo_path, cargo_home, rustup_home


PROJECT_RUST_CHANNEL, PROJECT_CARGO, PROJECT_CARGO_HOME, PROJECT_RUSTUP_HOME = (
    _resolve_project_rust_authority()
)


def _resolved_production_serde_json_graph(target_dir: Path) -> str:
    environment = os.environ.copy()
    for key in (
        "LO2CIN4BT_RUST_HOME",
        "LO2CIN4BT_CARGO_HOME",
        "RUST_HOME",
        "RUSTUP_TOOLCHAIN",
        "CARGO_TARGET_DIR",
        "RUSTFLAGS",
        "CARGO_ENCODED_RUSTFLAGS",
    ):
        environment.pop(key, None)
    environment["CARGO_HOME"] = str(PROJECT_CARGO_HOME)
    environment["RUSTUP_HOME"] = str(PROJECT_RUSTUP_HOME)
    environment["CARGO_NET_OFFLINE"] = "true"
    environment["CARGO_TARGET_DIR"] = str(target_dir)
    completed = subprocess.run(
        [
            str(PROJECT_CARGO),
            "tree",
            "--locked",
            "--offline",
            "-e",
            "normal,build,features",
            "-i",
            "serde_json",
        ],
        cwd=RUST_CRATE,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="strict",
        timeout=60,
        check=False,
        env=environment,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return completed.stdout


def _manifest() -> dict[str, Any]:
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def test_rust_dependency_graph_limits_float_roundtrip_to_the_core(
    tmp_path: Path,
) -> None:
    vendor = RUST_CRATE / "vendor" / "serde_jcs-0.2.0"
    gate = json.loads(
        (vendor / "LO2CIN4BT-FEATURE-GATE.json").read_text(encoding="utf-8")
    )
    assert gate["allowed_serde_json_features"] == ["std", "float_roundtrip"]
    assert gate["forbidden_vendor_serde_json_features"] == ["float_roundtrip"]
    assert gate["normalized_edges"] == [
        "lo2cin4bt_core -> serde_json/float_roundtrip",
        "lo2cin4bt_core -> serde_json/std",
        "serde_jcs@0.2.0[path] -> serde_json/std",
    ]
    for relative, expected_hash in gate["locked_files"].items():
        assert (
            hashlib.sha256((RUST_CRATE / relative).read_bytes()).hexdigest()
            == expected_hash
        )
    root_manifest = (RUST_CRATE / "Cargo.toml").read_text(encoding="utf-8")
    vendor_manifest = (vendor / "Cargo.toml").read_text(encoding="utf-8")
    production_dependency = vendor_manifest.split("[dependencies.serde_json]", 1)[
        1
    ].split("[dev-dependencies.serde_json]", 1)[0]
    assert 'serde_json = { version = "1.0", default-features = false, features = ["std", "float_roundtrip"] }' in root_manifest
    assert '"std"' in production_dependency
    assert "float_roundtrip" not in production_dependency
    provenance = vendor / "LO2CIN4BT-PATCH.md"
    assert provenance.is_file()
    assert (
        "d3a60f3fda61525e439ef6d67422118f11e986566997d9021c56867ad814a0aa"
        in provenance.read_text(encoding="utf-8")
    )
    assert PROJECT_RUST_CHANNEL == "1.96.0"
    resolved_graph = _resolved_production_serde_json_graph(tmp_path / "cargo-target")
    assert resolved_graph.count('serde_json feature "std"') == 1
    assert resolved_graph.count('serde_json feature "float_roundtrip"') == 1
    assert str(vendor) in resolved_graph


def test_rust_feature_graph_resolver_ignores_polluted_environment(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    bogus = str(tmp_path / "bogus")
    for key in (
        "LO2CIN4BT_RUST_HOME",
        "LO2CIN4BT_CARGO_HOME",
        "RUST_HOME",
        "RUSTUP_HOME",
        "CARGO_HOME",
        "RUSTUP_TOOLCHAIN",
        "CARGO_TARGET_DIR",
        "RUSTFLAGS",
        "CARGO_ENCODED_RUSTFLAGS",
    ):
        monkeypatch.setenv(key, bogus)
    resolved_graph = _resolved_production_serde_json_graph(tmp_path / "isolated-target")
    assert resolved_graph.count('serde_json feature "std"') == 1
    assert resolved_graph.count('serde_json feature "float_roundtrip"') == 1


def test_vendored_serde_jcs_upstream_integrity_manifest_is_exact() -> None:
    vendor = RUST_CRATE / "vendor" / "serde_jcs-0.2.0"
    rows = {}
    for line in (
        (vendor / "UPSTREAM-INTEGRITY.sha256").read_text(encoding="utf-8").splitlines()
    ):
        expected_hash, relative = line.split("  ", 1)
        rows[relative] = expected_hash
    protected = {
        "LICENSE-APACHE",
        "LICENSE-MIT",
        "README.md",
        "Cargo.lock",
        *{
            path.relative_to(vendor).as_posix()
            for path in (vendor / "src").rglob("*")
            if path.is_file()
        },
        *{
            path.relative_to(vendor).as_posix()
            for path in (vendor / "tests").rglob("*")
            if path.is_file()
        },
    }
    assert set(rows) == protected
    for relative, expected_hash in rows.items():
        assert (
            hashlib.sha256((vendor / relative).read_bytes()).hexdigest()
            == expected_hash
        )


def _copied_bundle(tmp_path: Path) -> Path:
    destination = tmp_path / "bundle"
    shutil.copytree(FIXTURE_ROOT, destination)
    return destination


def _table_spec(manifest: dict[str, Any], table_id: str) -> dict[str, Any]:
    tables = manifest["tables"]
    if table_id == "execution_rows":
        return tables["execution_rows"]
    if table_id == "eligibility_mapping":
        return tables["eligibility_mapping"]
    prefix, key = table_id.split(".", 1)
    return tables[prefix][key]


def _rewrite_table(
    root: Path,
    manifest: dict[str, Any],
    table_id: str,
    table: pa.Table,
) -> None:
    spec = _table_spec(manifest, table_id)
    pq.write_table(table, root / spec["path"], row_group_size=2)


def _reseal_table(
    manifest: dict[str, Any], table_id: str, rows: list[dict[str, Any]]
) -> None:
    spec = _table_spec(manifest, table_id)
    spec["row_count"] = len(rows)
    logical_hash = logical_rows_hash(rows, spec["ordered_fields"])
    spec["logical_rows_hash"] = logical_hash
    manifest["lineage"]["source_units"][table_id][0]["logical_rows_hash"] = logical_hash
    if table_id == "execution_rows":
        manifest["lineage"]["execution"]["source_hash"] = logical_hash
    elif table_id.startswith("reference_rows."):
        feature_id = table_id.split(".", 1)[1]
        manifest["lineage"]["references"][feature_id]["source_hash"] = logical_hash
    elif table_id.startswith("session_windows."):
        calendar_id = table_id.split(".", 1)[1]
        manifest["calendars"][calendar_id]["logical_rows_hash"] = logical_hash
    seal_hash = market_data_bundle_seal_hash(manifest)
    manifest["seal"]["content_hash"] = seal_hash
    manifest["bundle_id"] = f"mdbv3-sha256-{seal_hash}"


def _reseal_manifest(manifest: dict[str, Any]) -> None:
    seal_hash = market_data_bundle_seal_hash(manifest)
    manifest["seal"]["content_hash"] = seal_hash
    manifest["bundle_id"] = f"mdbv3-sha256-{seal_hash}"


def _declare_unverified_execution_table(
    manifest: dict[str, Any], *, row_count: int
) -> None:
    fake_hash = "a" * 64
    spec = _table_spec(manifest, "execution_rows")
    spec["row_count"] = row_count
    spec["logical_rows_hash"] = fake_hash
    manifest["lineage"]["execution"]["source_hash"] = fake_hash
    manifest["lineage"]["source_units"]["execution_rows"][0]["logical_rows_hash"] = (
        fake_hash
    )
    _reseal_manifest(manifest)


def _run_engine_once(
    manifest: dict[str, Any],
    bundle_root: Path,
    scratch_root: Path,
) -> dict[str, Any]:
    assert ENGINE_BINARY.is_file(), "build the locked release engine before this test"
    scratch_root.mkdir()
    environment = os.environ.copy()
    environment["TMP"] = str(scratch_root)
    environment["TEMP"] = str(scratch_root)
    process = subprocess.Popen(
        [str(ENGINE_BINARY)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        env=environment,
    )
    assert process.stdin is not None
    assert process.stdout is not None
    execute = {
        "protocol_version": "engine_service.v1",
        "request_id": "phase1-cleanup",
        "command": "execute",
        "operation": "market_data_bundle_v3_replay",
        "payload": {
            "manifest": manifest,
            "bundle_root": str(bundle_root),
            "batch_rows": 2,
        },
        "deadline_unix_ms": int(time.time() * 1000) + 30_000,
        "resource_budget": {
            "max_operation_ms": 30_000,
            "max_payload_bytes": 8 * 1024 * 1024,
        },
    }
    process.stdin.write(json.dumps(execute, separators=(",", ":")) + "\n")
    process.stdin.flush()
    terminal: dict[str, Any] | None = None
    while terminal is None:
        line = process.stdout.readline()
        assert line, (
            process.stderr.read() if process.stderr is not None else "engine exited"
        )
        response = json.loads(line)
        if (
            response.get("request_id") == "phase1-cleanup"
            and response.get("status") != "progress"
        ):
            terminal = response
    shutdown = {
        "protocol_version": "engine_service.v1",
        "request_id": "phase1-shutdown",
        "command": "shutdown",
        "operation": None,
        "payload": {},
        "deadline_unix_ms": int(time.time() * 1000) + 5_000,
        "resource_budget": {"max_operation_ms": 5_000},
    }
    process.stdin.write(json.dumps(shutdown, separators=(",", ":")) + "\n")
    process.stdin.flush()
    while True:
        response = json.loads(process.stdout.readline())
        if response.get("request_id") == "phase1-shutdown":
            break
    process.wait(timeout=5)
    assert process.returncode == 0
    return terminal


def test_runtime_rejects_physical_parquet_tamper(tmp_path: Path) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / spec["path"])
    close_index = table.schema.get_field_index("close")
    changed = table.set_column(
        close_index,
        table.schema.field(close_index),
        pa.array([50.25, 51.5, 60.5, 62.5], type=pa.float64()),
    )
    _rewrite_table(root, manifest, "execution_rows", changed)
    with pytest.raises(EngineServiceError, match="logical_rows_hash mismatch"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_rejects_arrow_schema_tamper(tmp_path: Path) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / spec["path"])
    volume_index = table.schema.get_field_index("volume")
    changed = table.set_column(
        volume_index,
        pa.field("volume", pa.int64(), nullable=False),
        pa.array([1_000_000, 1_100_000, 900_000, 1_200_000], type=pa.int64()),
    )
    _rewrite_table(root, manifest, "execution_rows", changed)
    with pytest.raises(EngineServiceError, match="type/order/nullability mismatch"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_recomputes_eligibility_instead_of_trusting_resealed_table(
    tmp_path: Path,
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "eligibility_mapping")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    rows[0]["eligible"] = False
    rows[0]["reason"] = "available_after_cutoff"
    changed = pa.Table.from_pylist(rows, schema=table.schema)
    _rewrite_table(root, manifest, "eligibility_mapping", changed)
    _reseal_table(manifest, "eligibility_mapping", rows)
    with pytest.raises(EngineServiceError, match="eligibility mapping mismatch"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_filters_cutoff_before_tie_breaking_candidates(tmp_path: Path) -> None:
    """A newer post-cutoff row cannot hide an older eligible row."""

    import datetime

    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    stream = manifest["reference_streams"][0]
    stream["source"] = {
        "kind": "local_file",
        "path": "reference_market_direction.csv",
        "event_time_column": "event_timestamp",
        "available_time_column": "available_timestamp",
    }
    stream["availability_identity"] = {
        "model": "explicit_column",
        "lag": "PT0S",
        "lag_semantics": "not_applicable_explicit_column",
        "identity_component": "explicit_available_time",
        "event_time_field": "event_timestamp",
        "available_time_field": "available_timestamp",
        "max_age": "P1D",
    }
    stream["feature_identity"]["source"] = dict(stream["source"])
    stream["feature_identity"]["availability"] = dict(stream["availability_identity"])
    manifest["lineage"]["references"]["reference_market_direction"][
        "availability_model"
    ] = "explicit_column:PT0S:explicit_available_time"

    session_id = "session_windows.XKRX"
    session_spec = _table_spec(manifest, session_id)
    session_table = pq.read_table(root / session_spec["path"])
    session_rows = session_table.to_pylist()
    session_rows[0]["close_timestamp"] = session_rows[0][
        "close_timestamp"
    ] + datetime.timedelta(hours=8, minutes=1)
    _rewrite_table(
        root,
        manifest,
        session_id,
        pa.Table.from_pylist(session_rows, schema=session_table.schema),
    )
    _reseal_table(manifest, session_id, session_rows)

    reference_id = "reference_rows.reference_market_direction"
    reference_spec = _table_spec(manifest, reference_id)
    reference_table = pq.read_table(root / reference_spec["path"])
    reference_rows = reference_table.to_pylist()
    cutoff = pq.read_table(
        root / _table_spec(manifest, "eligibility_mapping")["path"]
    ).to_pylist()[0]["order_cutoff_timestamp"]
    reference_rows.insert(
        1,
        {
            **reference_rows[0],
            "source_row_id": "ks11-20240308-post-cutoff",
            "event_timestamp": cutoff + datetime.timedelta(seconds=1),
            "available_timestamp": cutoff + datetime.timedelta(seconds=2),
        },
    )
    _rewrite_table(
        root,
        manifest,
        reference_id,
        pa.Table.from_pylist(reference_rows, schema=reference_table.schema),
    )
    _reseal_table(manifest, reference_id, reference_rows)
    _reseal_manifest(manifest)

    report = validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)
    assert report["status"] == "pass"


def test_dispatcher_rejects_missing_and_unknown_versions() -> None:
    with pytest.raises(ValueError, match="schema_version is required"):
        validate_market_data_bundle({})
    with pytest.raises(ValueError, match="unsupported MarketDataBundle"):
        validate_market_data_bundle({"schema_version": "market_data_bundle.v999"})


def test_dispatcher_v3_error_has_no_compatibility_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_market_data_bundle_v3_replay_via_cli",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError("rust-v3-error")),
    )
    with pytest.raises(RuntimeError, match="rust-v3-error"):
        validate_market_data_bundle(_manifest(), bundle_root=FIXTURE_ROOT)


def test_dispatcher_rejects_retired_bundle_version() -> None:
    with pytest.raises(ValueError, match="unsupported MarketDataBundle"):
        validate_market_data_bundle({"schema_version": "market_data_bundle.v2"})


@pytest.mark.parametrize(
    "mutate",
    [
        lambda m: m["execution_stream"].__setitem__(
            "bar_spec", {"aggregation": "time"}
        ),
        lambda m: m["reference_streams"][0].__setitem__(
            "source", {"kind": "provider_bars"}
        ),
        lambda m: m["tables"]["execution_rows"]["ordered_fields"][1].__setitem__(
            "semantic_role", "row_identity"
        ),
        lambda m: m["lineage"]["source_units"]["execution_rows"][0].__setitem__(
            "kind", "derived_table"
        ),
    ],
    ids=["bar-spec", "reference-source", "semantic-role", "source-unit"],
)
def test_runtime_rejects_resealed_behavior_schema_tamper(mutate: Any) -> None:
    manifest = _manifest()
    mutate(manifest)
    _reseal_manifest(manifest)
    with pytest.raises(EngineServiceError):
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=2)


def test_runtime_rejects_resealed_mapping_field_tamper() -> None:
    manifest = _manifest()
    manifest["mapping_derivation_policy"]["reference_fields"]["event_time"] = (
        "available_timestamp"
    )
    _reseal_manifest(manifest)
    with pytest.raises(EngineServiceError, match="eligibility policy"):
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=2)


@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("execution_stream_id", "wrong_stream"),
        ("symbol", "WRONG"),
        ("session_label", "2099-01-01"),
    ],
)
def test_runtime_rejects_resealed_execution_binding_tamper(
    tmp_path: Path, column: str, value: str
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    rows[0][column] = value
    _rewrite_table(
        root,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    with pytest.raises(EngineServiceError, match="binding is invalid"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


@pytest.mark.parametrize(
    ("table_id", "column", "value", "message"),
    [
        (
            "reference_rows.reference_market_direction",
            "feature_id",
            "wrong_feature",
            "feature_id binding is invalid",
        ),
        (
            "reference_rows.reference_market_direction",
            "source_session_label",
            "2099-01-01",
            "source session 2099-01-01 is missing",
        ),
        (
            "session_windows.XKRX",
            "calendar_id",
            "WRONG",
            "invalid session evidence",
        ),
    ],
    ids=["reference-feature", "reference-session", "calendar-id"],
)
def test_runtime_rejects_resealed_raw_reference_and_calendar_bindings(
    tmp_path: Path,
    table_id: str,
    column: str,
    value: str,
    message: str,
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, table_id)
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    rows[0][column] = value
    _rewrite_table(
        root, manifest, table_id, pa.Table.from_pylist(rows, schema=table.schema)
    )
    _reseal_table(manifest, table_id, rows)
    with pytest.raises(EngineServiceError, match=message):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_accepts_intraday_execution_rows_within_session(tmp_path: Path) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    manifest["execution_stream"]["stream_id"] = "execution_5m"
    manifest["reference_streams"][0]["feature_identity"]["alignment"][
        "destination_execution_stream_id"
    ] = "execution_5m"
    manifest["execution_stream"]["bar_spec"] = {
        "aggregation": "time",
        "step": 5,
        "unit": "minute",
        "price_type": "last",
        "partial_final_bar_policy": "omit",
    }
    session_spec = _table_spec(manifest, "session_windows.XNYS")
    sessions = {
        row["session_label"]: row
        for row in pq.read_table(root / session_spec["path"]).to_pylist()
    }
    execution_spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / execution_spec["path"])
    rows = table.to_pylist()
    for row in rows:
        row["execution_stream_id"] = "execution_5m"
        event = sessions[row["session_label"]]["open_timestamp"] + __import__(
            "datetime"
        ).timedelta(minutes=5)
        row["event_timestamp"] = event
        row["available_timestamp"] = event + __import__("datetime").timedelta(seconds=1)
    _rewrite_table(
        root,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    report = validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)
    assert report["status"] == "pass"


def _rewrite_intraday_execution(
    tmp_path: Path,
    *,
    step: int,
    partial_policy: str,
    target_event: str,
) -> tuple[dict[str, Any], Path]:
    import datetime

    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    manifest["execution_stream"]["stream_id"] = f"execution_{step}m"
    manifest["reference_streams"][0]["feature_identity"]["alignment"][
        "destination_execution_stream_id"
    ] = f"execution_{step}m"
    manifest["execution_stream"]["bar_spec"] = {
        "aggregation": "time",
        "step": step,
        "unit": "minute",
        "price_type": "last",
        "partial_final_bar_policy": partial_policy,
    }
    session_spec = _table_spec(manifest, "session_windows.XNYS")
    sessions = {
        row["session_label"]: row
        for row in pq.read_table(root / session_spec["path"]).to_pylist()
    }
    execution_spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / execution_spec["path"])
    rows = table.to_pylist()
    for row in rows:
        row["execution_stream_id"] = f"execution_{step}m"
        session = sessions[row["session_label"]]
        event = session["open_timestamp"] + datetime.timedelta(minutes=step)
        if row["session_label"] == "2024-07-03":
            if target_event == "close":
                event = session["close_timestamp"]
            elif target_event == "off_grid":
                event = session["open_timestamp"] + datetime.timedelta(minutes=step + 1)
        row["event_timestamp"] = event
        row["available_timestamp"] = event + datetime.timedelta(seconds=1)
    _rewrite_table(
        root,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    return manifest, root


def test_runtime_accepts_explicit_partial_final_intraday_bar(tmp_path: Path) -> None:
    manifest, root = _rewrite_intraday_execution(
        tmp_path, step=60, partial_policy="emit", target_event="close"
    )
    assert (
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)["status"]
        == "pass"
    )


def test_runtime_rejects_forbidden_partial_final_intraday_bar(tmp_path: Path) -> None:
    manifest, root = _rewrite_intraday_execution(
        tmp_path, step=60, partial_policy="omit", target_event="close"
    )
    with pytest.raises(EngineServiceError, match="binding is invalid"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_rejects_off_grid_intraday_bar(tmp_path: Path) -> None:
    manifest, root = _rewrite_intraday_execution(
        tmp_path, step=60, partial_policy="emit", target_event="off_grid"
    )
    with pytest.raises(EngineServiceError, match="binding is invalid"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_rejects_provider_reference_symbol_mismatch(tmp_path: Path) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "reference_rows.reference_market_direction")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    rows[0]["symbol"] = "WRONG"
    _rewrite_table(
        root,
        manifest,
        "reference_rows.reference_market_direction",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "reference_rows.reference_market_direction", rows)
    with pytest.raises(
        EngineServiceError, match="session/availability evidence is invalid"
    ):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_accepts_local_file_explicit_later_available_time() -> None:
    manifest = _manifest()
    stream = manifest["reference_streams"][0]
    stream["source"] = {
        "kind": "local_file",
        "path": "reference_market_direction.csv",
        "event_time_column": "event_timestamp",
        "available_time_column": "available_timestamp",
    }
    stream["availability_identity"] = {
        "model": "explicit_column",
        "lag": "PT0S",
        "lag_semantics": "not_applicable_explicit_column",
        "identity_component": "explicit_available_time",
        "event_time_field": "event_timestamp",
        "available_time_field": "available_timestamp",
        "max_age": "P1D",
    }
    stream["feature_identity"]["source"] = dict(stream["source"])
    stream["feature_identity"]["availability"] = dict(stream["availability_identity"])
    manifest["lineage"]["references"]["reference_market_direction"][
        "availability_model"
    ] = "explicit_column:PT0S:explicit_available_time"
    _reseal_manifest(manifest)
    assert (
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=2)[
            "status"
        ]
        == "pass"
    )


def test_runtime_rejects_fake_session_close_model_substring() -> None:
    manifest = _manifest()
    manifest["reference_streams"][0]["availability_identity"]["model"] = (
        "fake_session_close_model"
    )
    _reseal_manifest(manifest)
    with pytest.raises(EngineServiceError):
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=2)


def test_runtime_rejects_resealed_illegal_stream_identifier_even_when_rows_match(
    tmp_path: Path,
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    manifest["execution_stream"]["stream_id"] = "Illegal-Stream"
    spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    for row in rows:
        row["execution_stream_id"] = "Illegal-Stream"
    _rewrite_table(
        root,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    with pytest.raises(EngineServiceError, match="identifiers are invalid"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_rejects_resealed_empty_provider_id() -> None:
    manifest = _manifest()
    manifest["execution_stream"]["provider_id"] = ""
    _reseal_manifest(manifest)
    with pytest.raises(EngineServiceError, match="identifiers are invalid"):
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=2)


def test_runtime_rejects_caller_batch_above_server_ceiling() -> None:
    with pytest.raises(ValueError, match="8192"):
        validate_market_data_bundle_v3_replay(
            _manifest(), FIXTURE_ROOT, batch_rows=8193
        )


def test_runtime_rejects_oversized_row_group_before_decode(tmp_path: Path) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    schema = pq.read_schema(root / spec["path"])
    row_count = 17_000
    long_ids = [
        f"row-{index:05d}-" + (chr(65 + index % 26) * 4079)
        for index in range(row_count)
    ]
    table = pa.Table.from_arrays(
        [
            pa.array(long_ids),
            pa.array(["execution_1d"] * row_count),
            pa.array(["SNDK"] * row_count),
            pa.array(["2024-03-08"] * row_count),
            pa.array([0] * row_count, type=pa.timestamp("ns", tz="UTC")),
            pa.array([1_000_000_000] * row_count, type=pa.timestamp("ns", tz="UTC")),
            pa.array([1.0] * row_count),
            pa.array([1.0] * row_count),
            pa.array([1.0] * row_count),
            pa.array([1.0] * row_count),
            pa.array([0] * row_count, type=pa.int64()),
        ],
        schema=schema,
    )
    pq.write_table(
        table,
        root / spec["path"],
        row_group_size=row_count,
        compression="NONE",
        use_dictionary=False,
    )
    metadata = pq.ParquetFile(root / spec["path"]).metadata
    assert metadata.row_group(0).total_byte_size > 64 * 1024 * 1024
    _declare_unverified_execution_table(manifest, row_count=row_count)
    with pytest.raises(EngineServiceError, match="pre-decode ceiling"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=8192)


@pytest.mark.parametrize("case", ["forged-length", "over-metadata-ceiling"])
def test_runtime_preflights_parquet_footer_before_builder(
    tmp_path: Path, case: str
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    path = root / spec["path"]
    if case == "forged-length":
        path.write_bytes(b"PAR1" + (100).to_bytes(4, "little") + b"PAR1")
    else:
        metadata_bytes = 16 * 1024 * 1024 + 1
        path.write_bytes(
            (b"\0" * metadata_bytes) + metadata_bytes.to_bytes(4, "little") + b"PAR1"
        )
    with pytest.raises(EngineServiceError, match="Parquet footer metadata"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=8192)


def test_runtime_rejects_2049_tiny_parquet_row_groups(tmp_path: Path) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    pq.write_table(
        pa.table({"tiny": pa.array(range(2049), type=pa.int64())}),
        root / spec["path"],
        row_group_size=1,
        compression=None,
    )
    assert pq.ParquetFile(root / spec["path"]).metadata.num_row_groups == 2049
    with pytest.raises(EngineServiceError, match="2048 row-group server ceiling"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=8192)


def test_seal_batch_rows_one_uses_server_owned_row_grouping_and_replays(
    tmp_path: Path,
) -> None:
    manifest = _manifest()
    ingress = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    source = pq.read_table(ingress / spec["path"])
    seed = source.to_pylist()[0]
    rows = [
        {**seed, "source_row_id": f"batch-one-{index:04d}"} for index in range(1025)
    ]
    _rewrite_table(
        ingress,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=source.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    output = tmp_path / "sealed"
    output.mkdir()
    seal = seal_market_data_bundle_v3(
        manifest,
        ingress,
        output,
        batch_rows=1,
    )
    sealed_root = Path(seal["bundle_root"])
    sealed_manifest = json.loads(
        (sealed_root / "manifest.json").read_text(encoding="utf-8")
    )
    sealed_spec = _table_spec(sealed_manifest, "execution_rows")
    metadata = pq.ParquetFile(sealed_root / sealed_spec["path"]).metadata
    assert metadata.num_row_groups == 1
    replay = validate_market_data_bundle_v3_replay(
        sealed_manifest,
        sealed_root,
        batch_rows=1,
    )
    assert replay["status"] == "pass"
    assert replay["peak_batch_rows"] == 1


def test_runtime_rejects_decoded_arrow_batch_above_server_ceiling(
    tmp_path: Path,
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    schema = pq.read_schema(root / spec["path"])
    row_count = 8_192
    stream_id = "e" * 2_800
    symbol = "S" * 2_800
    source_ids = [
        f"{index:05d}-" + (chr(65 + index % 26) * 2_794) for index in range(row_count)
    ]
    manifest["execution_stream"]["stream_id"] = stream_id
    manifest["execution_stream"]["symbols"] = [symbol]
    manifest["reference_streams"][0]["feature_identity"]["alignment"][
        "destination_execution_stream_id"
    ] = stream_id
    table = pa.Table.from_arrays(
        [
            pa.array(source_ids),
            pa.array([stream_id] * row_count),
            pa.array([symbol] * row_count),
            pa.array(["2024-03-08"] * row_count),
            pa.array([0] * row_count, type=pa.timestamp("ns", tz="UTC")),
            pa.array([1_000_000_000] * row_count, type=pa.timestamp("ns", tz="UTC")),
            pa.array([1.0] * row_count),
            pa.array([1.0] * row_count),
            pa.array([1.0] * row_count),
            pa.array([1.0] * row_count),
            pa.array([0] * row_count, type=pa.int64()),
        ],
        schema=schema,
    )
    pq.write_table(
        table, root / spec["path"], row_group_size=row_count, compression="zstd"
    )
    metadata = pq.ParquetFile(root / spec["path"]).metadata
    assert metadata.row_group(0).total_byte_size < 64 * 1024 * 1024
    assert table.nbytes > 64 * 1024 * 1024
    _declare_unverified_execution_table(manifest, row_count=row_count)
    with pytest.raises(EngineServiceError, match="decoded Arrow batch"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=8192)


def _move_ulps(value: float, toward: float, count: int) -> float:
    import math

    for _ in range(count):
        value = math.nextafter(value, toward)
    return value


@pytest.mark.parametrize(
    ("relation", "base"),
    [
        ("high-open", {"open": 100.0, "high": 100.0, "low": 98.0, "close": 99.0}),
        ("high-close", {"open": 99.0, "high": 100.0, "low": 98.0, "close": 100.0}),
        ("open-low", {"open": 100.0, "high": 102.0, "low": 100.0, "close": 101.0}),
        ("close-low", {"open": 101.0, "high": 102.0, "low": 100.0, "close": 100.0}),
        ("high-low", {"open": 100.0, "high": 100.0, "low": 100.0, "close": 100.0}),
    ],
)
def test_runtime_accepts_exact_eight_ulp_ohlcv_roundoff(
    tmp_path: Path, relation: str, base: dict[str, float]
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    changed = dict(base)
    if relation.startswith("high-"):
        changed["high"] = _move_ulps(changed["high"], 0.0, 8)
    else:
        changed["low"] = _move_ulps(changed["low"], float("inf"), 8)
    rows[0].update(changed)
    _rewrite_table(
        root,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    assert (
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)["status"]
        == "pass"
    )


@pytest.mark.parametrize(
    ("relation", "base"),
    [
        ("high-open", {"open": 100.0, "high": 100.0, "low": 98.0, "close": 99.0}),
        ("high-close", {"open": 99.0, "high": 100.0, "low": 98.0, "close": 100.0}),
        ("open-low", {"open": 100.0, "high": 102.0, "low": 100.0, "close": 101.0}),
        ("close-low", {"open": 101.0, "high": 102.0, "low": 100.0, "close": 100.0}),
        ("high-low", {"open": 100.0, "high": 100.0, "low": 100.0, "close": 100.0}),
    ],
)
def test_runtime_rejects_nine_ulp_ohlcv_violation(
    tmp_path: Path, relation: str, base: dict[str, float]
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    changed = dict(base)
    if relation.startswith("high-"):
        changed["high"] = _move_ulps(changed["high"], 0.0, 9)
    else:
        changed["low"] = _move_ulps(changed["low"], float("inf"), 9)
    rows[0].update(changed)
    _rewrite_table(
        root,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    with pytest.raises(EngineServiceError, match="invalid OHLC envelope"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


@pytest.mark.parametrize(
    "change",
    [
        {"open": 100.0, "high": 99.0, "low": 99.0, "close": 100.0},
        {"open": 0.0},
        {"close": -1.0},
        {"volume": -1},
    ],
    ids=["material-envelope", "zero-price", "negative-price", "negative-volume"],
)
def test_runtime_rejects_material_or_nonpositive_ohlcv(
    tmp_path: Path, change: dict[str, Any]
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    spec = _table_spec(manifest, "execution_rows")
    table = pq.read_table(root / spec["path"])
    rows = table.to_pylist()
    rows[0].update(change)
    _rewrite_table(
        root,
        manifest,
        "execution_rows",
        pa.Table.from_pylist(rows, schema=table.schema),
    )
    _reseal_table(manifest, "execution_rows", rows)
    with pytest.raises(EngineServiceError, match="invalid OHLC envelope"):
        validate_market_data_bundle_v3_replay(manifest, root, batch_rows=2)


def test_runtime_replay_identity_is_independent_of_batch_size() -> None:
    manifest = _manifest()
    reports = [
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=size)
        for size in (1, 2, 8_192)
    ]
    identities = [
        (
            report["sealed_identity"],
            report["content_hash"],
            report["row_count"],
            [
                (table["table_id"], table["logical_rows_hash"])
                for table in report["tables"]
            ],
        )
        for report in reports
    ]
    assert identities[0] == identities[1] == identities[2]
    assert [report["peak_batch_rows"] for report in reports] == [1, 2, 5]


def test_runtime_replay_requests_are_isolated_in_parallel() -> None:
    manifest = _manifest()
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        futures = [
            executor.submit(
                validate_market_data_bundle_v3_replay,
                manifest,
                FIXTURE_ROOT,
                batch_rows=2,
            )
            for _ in range(4)
        ]
        reports = []
        rejected = []
        for future in futures:
            try:
                reports.append(future.result(timeout=30))
            except EngineServiceError as error:
                rejected.append(error)
    # Some reservations can be released before all four requests reach the
    # worker. The Rust service tests exercise its fixed simultaneous limit.
    assert 2 <= len(reports) <= 4
    assert len(reports) + len(rejected) == 4
    assert all(error.code == "resource_budget_exceeded" for error in rejected)
    assert {report["sealed_identity"] for report in reports} == {
        manifest["seal"]["content_hash"]
    }
    assert all(report["status"] == "pass" for report in reports)


def test_runtime_rejects_table_path_escape_before_opening_file() -> None:
    manifest = _manifest()
    manifest["tables"]["execution_rows"]["path"] = "../execution_rows.parquet"
    with pytest.raises(EngineServiceError, match="unsafe MarketDataBundle table path"):
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=2)


@pytest.mark.parametrize(
    ("mutate", "message"),
    [
        (
            lambda manifest: manifest["tables"]["execution_rows"].__setitem__(
                "row_count", 100_000_001
            ),
            "exceeds field/row resource limits",
        ),
        (
            lambda manifest: manifest["execution_stream"].__setitem__(
                "provider_id", "x" * 4097
            ),
            "UTF-8 string resource limit",
        ),
    ],
    ids=["row-count", "text-bytes"],
)
def test_runtime_server_resource_limits_fail_closed(
    mutate: Any,
    message: str,
) -> None:
    manifest = _manifest()
    mutate(manifest)
    with pytest.raises(EngineServiceError, match=message):
        validate_market_data_bundle_v3_replay(manifest, FIXTURE_ROOT, batch_rows=2)


@pytest.mark.parametrize("tamper", [False, True], ids=["success", "error"])
def test_runtime_scratch_is_removed_after_terminal_response(
    tmp_path: Path,
    tamper: bool,
) -> None:
    manifest = _manifest()
    root = _copied_bundle(tmp_path)
    if tamper:
        spec = _table_spec(manifest, "execution_rows")
        (root / spec["path"]).write_bytes(b"not parquet")
    scratch = tmp_path / "isolated-system-temp"
    response = _run_engine_once(manifest, root, scratch)
    assert response["status"] == ("error" if tamper else "ok")
    # The recovery mutex is a persistent coordination artifact shared by
    # concurrent workers; it is not a replay scratch directory.
    assert [
        path
        for path in scratch.iterdir()
        if path.name != ".lo2cin4bt-mdbv3-scratch-recovery.lock"
    ] == []
