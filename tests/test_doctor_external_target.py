"""Doctor must inspect the same explicit Cargo target as the runtime bridge."""

import os

from scripts import doctor


def test_doctor_finds_release_service_in_external_target(tmp_path, monkeypatch):
    target = tmp_path / "cargo-target"
    release = target / "release"
    release.mkdir(parents=True)
    (release / ("engine_service_cli.exe" if os.name == "nt" else "engine_service_cli")).write_bytes(b"fixture")
    monkeypatch.setenv("CARGO_TARGET_DIR", str(target))
    assert doctor._rust_release_bins_ready()
