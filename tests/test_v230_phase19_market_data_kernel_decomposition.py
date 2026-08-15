from __future__ import annotations

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
RUST_SRC = ROOT / "rust" / "lo2cin4bt_core" / "src"
FACADE = RUST_SRC / "market_data_kernel.rs"
MODULE_ROOT = RUST_SRC / "market_data_kernel"

EXPECTED_MODULES = {
    "atomic_ingress.rs",
    "contracts.rs",
    "eligibility.rs",
    "ingress_validation.rs",
    "manifest_validation.rs",
    "recovery.rs",
    "replay.rs",
    "seal.rs",
    "table_validation.rs",
    "tests.rs",
}


def test_market_data_kernel_is_a_thin_public_facade() -> None:
    source = FACADE.read_text(encoding="utf-8")
    assert len(source.splitlines()) <= 1_250
    assert "include!(" not in source
    assert source.count("pub fn replay_market_data_bundle_v3(") == 0
    assert source.count("pub fn seal_market_data_bundle_v3(") == 0
    assert "pub use replay::replay_market_data_bundle_v3;" in source
    assert "pub use seal::seal_market_data_bundle_v3;" in source
    assert "pub use contracts::*;" in source


def test_market_data_kernel_has_cohesive_internal_modules() -> None:
    assert MODULE_ROOT.is_dir()
    assert EXPECTED_MODULES <= {path.name for path in MODULE_ROOT.glob("*.rs")}
    for name in EXPECTED_MODULES:
        source = (MODULE_ROOT / name).read_text(encoding="utf-8")
        assert "include!(" not in source
        assert len(source.splitlines()) <= 1_800
