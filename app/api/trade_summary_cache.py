"""Bounded, reconstructible trade summaries; committed sources remain authoritative."""

import hashlib
import json
import marshal
import sys

import pandas
import pyarrow

from app.runtime.artifact_coordination import coordinate
from runtime_contracts.windows_path_io import io_path

MAX_BYTES = 2 * 1024 * 1024
MAX_ENTRIES = 64
ACF_CHRONOLOGY_REVISION = "cash-acf-attested-close-order-v1"


def implementation_digest(contract, service_type):
    """Fingerprint loaded code, rather than newer source files on disk."""
    digest = hashlib.sha256()
    digest.update(ACF_CHRONOLOGY_REVISION.encode())
    for cls, names in ((contract, sorted(contract.__dict__)),
                       (service_type, ("_cash_analysis_summary", "_cash_ledger_projection"))):
        for name in names:
            value = cls.__dict__.get(name)
            if isinstance(value, (staticmethod, classmethod)):
                value = value.__func__
            code = getattr(value, "__code__", None)
            if code is not None:
                digest.update(name.encode())
                digest.update(marshal.dumps(code, 0))
    digest.update(repr((sys.version_info[:3], pandas.__version__, pyarrow.__version__,
                        contract.MAX_BYTES, contract.MAX_INPUT_BYTES)).encode())
    return digest.hexdigest()


def cache_path(package, run_id, key):
    root = package.app_root.resolve()
    path = root / "trade_summary_cache" / run_id / (key + ".json")
    path.resolve().relative_to(root)
    return path


def read(package, run_id, key):
    try:
        path = cache_path(package, run_id, key)
        with open(io_path(path), "rb") as handle:
            content = handle.read(MAX_BYTES + 1)
        if len(content) > MAX_BYTES:
            return None
        envelope = json.loads(content)
        payload = envelope["summary"]
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        if envelope["identity"] != key or envelope["sha256"] != hashlib.sha256(raw).hexdigest():
            return None
        return payload if isinstance(payload, dict) else None
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        return None


def write(package, run_id, key, summary):
    raw = json.dumps(summary, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    content = json.dumps({"identity": key, "summary": summary,
                          "sha256": hashlib.sha256(raw).hexdigest()},
                         separators=(",", ":"), allow_nan=False).encode()
    if len(content) > MAX_BYTES:
        return
    try:
        directory = cache_path(package, run_id, key).parent
        with coordinate(package.app_root, run_id, "shared", "trade_summary_cache"):
            directory.mkdir(parents=True, exist_ok=True)
            entries = list(directory.glob("*.json"))
            if len(entries) >= MAX_ENTRIES or sum(p.stat().st_size for p in entries) + len(content) > MAX_BYTES:
                return
            with open(io_path(directory / (key + ".json")), "xb") as handle:
                handle.write(content)
    except (OSError, ValueError, AttributeError, TimeoutError):
        return
