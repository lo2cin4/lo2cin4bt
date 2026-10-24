from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))


def test_active_engine_identity_owned_commands(tmp_path, monkeypatch):
    from runtime_transport import rust_core_bridge as bridge

    native = tmp_path / "engine_service_cli.exe"
    native.write_bytes(b"engine-identity-fixture")
    monkeypatch.setattr(bridge, "_rust_bin_path", lambda name: native)
    cargo = bridge.shutil.which("cargo") or "cargo"
    profile = [] if bridge._RUST_PROFILE == "debug" else ["--release"]
    command = [
        cargo,
        "run",
        "--quiet",
        "--manifest-path",
        str(bridge._CRATE_DIR / "Cargo.toml"),
        *profile,
        "--bin",
        "engine_service_cli",
        "--",
    ]
    assert bridge.active_engine_executable(command) == native.resolve()
    assert (
        bridge.active_engine_executable([str(native), "--server"]) == native.resolve()
    )
    import pytest

    with pytest.raises(ValueError, match="not an owned"):
        bridge.active_engine_executable(
            [cargo, "run", "--bin", "other", "--", "--server"]
        )
