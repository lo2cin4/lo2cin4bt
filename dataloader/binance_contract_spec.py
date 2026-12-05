"""Resolve the pinned USD-M archive used by request compilation and ingress."""
import hashlib
import os
from pathlib import Path

BUILTIN_SPEC_PATH = Path(__file__).parent / "contracts" / "binance-usdm-archived-contract-spec.v1.json"
BUILTIN_SPEC_SHA256 = "c09db3c04632fed5d6be46b5f56457cc4214df9ae8991a0ddd52d36690dc819b"
MAX_BYTES = 4 * 1024 * 1024


def verified_contract_spec_pin(declared: str | None = None) -> str:
    override_path = os.environ.get("LO2CIN4BT_BINANCE_CONTRACT_SPEC_PATH")
    override_sha = os.environ.get("LO2CIN4BT_BINANCE_CONTRACT_SPEC_SHA256")
    if (override_path is None) != (override_sha is None):
        raise ValueError("Binance archived contract spec override requires both path and SHA-256")
    path = BUILTIN_SPEC_PATH if override_path is None else Path(override_path)
    pin = BUILTIN_SPEC_SHA256 if override_sha is None else override_sha
    if declared is not None and declared != pin:
        raise ValueError("Binance archived contract spec request pin differs")
    if path.is_symlink() or not path.is_file():
        raise ValueError("Binance archived contract spec must be a regular file")
    with path.open("rb") as stream:
        data = stream.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES or hashlib.sha256(data).hexdigest() != pin:
        raise ValueError("Binance archived contract spec SHA-256 mismatch")
    return pin
