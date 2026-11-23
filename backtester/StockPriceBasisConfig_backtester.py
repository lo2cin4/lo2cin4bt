"""Portable stock source authoring and sealed producer binding; no finance."""

from __future__ import annotations

import copy
import hashlib
import json
from pathlib import Path
from typing import Any, Mapping

AUTHORING_KEYS = {
    "schema_version",
    "provider_quote_basis",
    "decision_basis",
    "execution_transform",
    "basis_asof_policy",
}
RESTORATION_KEYS = {"source_unit_policy", "derived_price_normalization"}
AUTHORING_VERSIONS = {"stock_price_basis_authoring.v1", "stock_price_basis_authoring.v2"}
BOUND_VERSIONS = {"stock_price_basis_policy.v2", "stock_price_basis_policy.v3"}

COMBINATIONS = {
    ("raw_tradable", "identity"),
    ("provider_split_adjusted", "identity_if_no_splits"),
}


def stock_whole_share_atoms(capability: Mapping[str, Any]) -> int | None:
    """Return one share in atoms for an explicitly declared stock policy."""
    policy = capability.get("stock_price_basis_policy")
    if not isinstance(policy, Mapping) or policy.get("schema_version") not in AUTHORING_VERSIONS | BOUND_VERSIONS:
        return None
    scale = capability.get("quantity_scale")
    if type(scale) is not int or not 0 <= scale <= 9:
        raise ValueError("stock whole-share quantity_scale must be an integer from 0 to 9")
    return 10**scale


def validate_new_stock_quantity_grid(capability: Mapping[str, Any]) -> None:
    one_share = stock_whole_share_atoms(capability)
    if one_share is None:
        return
    increment = capability.get("quantity_increment")
    if type(increment) is not int or increment < one_share or increment % one_share:
        raise ValueError("stock quantity_increment must be a whole-share multiple")



def dividends_required(capability: Mapping[str, Any]) -> bool:
    common = capability.get("corporate_actions") or {}
    actions = [common, *(policy.get("corporate_actions", common) for policy in (capability.get("instrument_policies") or {}).values())]
    return any(action.get("dividends", {}).get("mode") == "source_required" or action.get("mode") == "source_required" for action in actions)


def validate_authoring(config: Mapping[str, Any]) -> bool:
    capability = (config.get("simulation") or {}).get("cash_quantity_capability") or {}
    policy = capability.get("stock_price_basis_policy")
    if not policy or policy.get("schema_version") not in AUTHORING_VERSIONS:
        return False
    restoration = policy["schema_version"] == "stock_price_basis_authoring.v2"
    combinations = {("provider_split_adjusted", "restore_historical_share_units")} if restoration else COMBINATIONS
    expected_keys = AUTHORING_KEYS | RESTORATION_KEYS if restoration else AUTHORING_KEYS
    if restoration and (policy.get("source_unit_policy") != "split_adjusted_prices_dividends_volume_to_asof.v1"
        or policy.get("derived_price_normalization") != "simulation_price_grid_half_up.v1"):
        raise ValueError("stock_price_basis_authoring: restoration unit policy invalid")
    if (
        set(policy) != expected_keys
        or policy.get("basis_asof_policy") != "retrieval_time"
        or (policy.get("provider_quote_basis"), policy.get("execution_transform"))
        not in combinations
        or policy.get("decision_basis")
        not in {"raw", "provider_split_dividend_adjusted"}
    ):
        raise ValueError("stock_price_basis_authoring: invalid closed policy")
    return True


def _verify_source_file(receipt: Mapping[str, Any], verified: dict | None = None) -> str:
    from runtime_contracts.windows_path_io import assert_no_symlink_ancestry, io_path

    raw_path = str(receipt.get("path") or "")
    path = assert_no_symlink_ancestry(
        raw_path,
        error_message="stock_source_binding_file_hash_differs",
    )
    digest = str(receipt.get("sha256") or "")
    key = (path, digest)
    if verified is not None and key in verified:
        return verified[key]
    if hashlib.sha256(Path(io_path(path)).read_bytes()).hexdigest() != digest:
        raise ValueError("stock_source_binding_file_hash_differs")
    if verified is not None:
        verified[key] = digest
    return digest


def _verify_policy(authoring: Mapping[str, Any], binding: Any, manifest_path: Path, symbol: str | None = None, context: dict | None = None) -> bool:
    is_authoring = authoring.get("schema_version") in AUTHORING_VERSIONS
    is_bound = authoring.get("schema_version") in BOUND_VERSIONS
    if not is_authoring and not is_bound:
        return False
    if is_bound and binding is None:
        binding = authoring
    if (
        not isinstance(binding, dict)
        or binding.get("schema_version") != ("stock_price_basis_policy.v3" if authoring.get("execution_transform") == "restore_historical_share_units" else "stock_price_basis_policy.v2")
    ):
        raise ValueError("stock_source_binding_missing")
    for key in ("provider_quote_basis", "decision_basis", "execution_transform", *(RESTORATION_KEYS if authoring.get("execution_transform") == "restore_historical_share_units" else ())):
        if binding.get(key) != authoring.get(key):
            raise ValueError("stock_source_binding_intent_differs: " + key)
    if (
        not binding.get("basis_asof")
        or not binding.get("source_cache_units")
        or not binding.get("basis_tail")
    ):
        raise ValueError("stock_source_binding_receipt_missing")
    verified = context["verified_files"] if context is not None else None
    units = {_verify_source_file(unit, verified) for unit in binding["source_cache_units"]}
    tail = _verify_source_file(binding["basis_tail"], verified)
    from runtime_contracts.windows_path_io import io_path
    import pyarrow.parquet as pq

    manifest = context.get("manifest") if context is not None else None
    if manifest is None:
        manifest = json.loads(Path(io_path(manifest_path)).read_text(encoding="utf-8"))
        if context is not None:
            context["manifest"] = manifest
    spec = manifest["tables"].get("stock_basis_action_evidence")
    if manifest["seal"]["state"] != "sealed" or not spec:
        raise ValueError("stock_source_binding_requires_sealed_producer")
    if binding.get("execution_transform") == "restore_historical_share_units" and spec.get("stock_price_basis_policy") != binding:
        raise ValueError("stock_source_binding_native_restoration_policy_differs")
    source_rows = context.get("source_rows") if context is not None else None
    if source_rows is None:
        source_rows = pq.read_table(
            io_path(manifest_path.parent / spec["path"]),
            columns=["symbol", "evidence_scope", "source_input_sha256", "source_basis", "basis_asof"],
        ).to_pylist()
        if context is not None:
            context["source_rows"] = source_rows
    rows = [row for row in source_rows if symbol is None or row["symbol"] == symbol]
    if not rows:
        raise ValueError("stock_source_binding_symbol_coverage_missing")
    parent_hashes = {
        row["source_input_sha256"]
        for row in rows
        if row["evidence_scope"] == "execution_parent"
    }
    tail_hashes = {
        row["source_input_sha256"]
        for row in rows
        if row["evidence_scope"] == "basis_tail"
    }
    if symbol is not None:
        units=_symbol_source_hashes(binding["source_cache_units"],symbol,verified)
    if (
        units != parent_hashes
        or tail_hashes != {tail}
        or any(
            row["source_basis"] != binding["provider_quote_basis"]
            or row["basis_asof"] != binding["basis_asof"]
            for row in rows
        )
    ):
        raise ValueError("stock_source_binding_sealed_receipt_differs")
    if is_bound:
        return False  # Existing v2 identity was verified against actual sealed producer bytes.
    return True


def bind_request_source(request: dict[str, Any], binding: Any, manifest_path: Path) -> bool:
    capability = request["simulation"].get("cash_quantity_capability") or {}
    common = capability.get("stock_price_basis_policy") or {}
    context = {"verified_files": {}}
    changed = _verify_policy(common, binding, manifest_path, context=context)
    symbols = request["data_requirements"]["symbols"]
    overrides = capability.get("instrument_policies") or {}
    if set(overrides) - set(symbols):
        raise ValueError("stock_source_binding_unknown_instrument")
    resolved = {}
    for symbol in symbols:
        override = overrides.get(symbol) or {}
        authoring = override.get("stock_price_basis_policy", common)
        effective_binding = copy.deepcopy(binding or authoring)
        if authoring.get("schema_version") in AUTHORING_VERSIONS:
            for key in ("provider_quote_basis", "decision_basis", "execution_transform", *(RESTORATION_KEYS if authoring.get("execution_transform") == "restore_historical_share_units" else ())):
                effective_binding[key] = authoring[key]
        _verify_policy(authoring, effective_binding, manifest_path, symbol, context)
        resolved[symbol] = {
            "stock_price_basis_policy": effective_binding,
            "corporate_actions": copy.deepcopy(override.get("corporate_actions", capability.get("corporate_actions"))),
        }
    if not changed:
        return False
    capability["stock_price_basis_policy"] = copy.deepcopy(binding)
    if capability.get("schema_version") in {"cash_quantity_execution.v4","cash_quantity_execution.v5"}:
        capability["instrument_policies"] = resolved
    from backtester.EngineRequest_backtester import engine_request_hash, validate_engine_request
    request["request_hash"] = engine_request_hash(request)
    validate_engine_request(request)
    return True


def _symbol_source_hashes(units: list[Mapping[str, Any]], symbol: str, verified: dict | None = None) -> set[str]:
    """Exact receipts with real valid OHLCV for this symbol; pre-IPO NaN is absent."""
    import numpy as np
    import pyarrow.parquet as pq
    from dataloader.connectors.yfinance_connector import _series
    from runtime_contracts.windows_path_io import io_path
    expected=set()
    for unit in units:
        digest=_verify_source_file(unit,verified)
        for batch in pq.ParquetFile(io_path(unit["path"])).iter_batches(batch_size=8192):
            frame=batch.to_pandas()
            values=np.column_stack([_series(frame,name,symbol).to_numpy(dtype=float) for name in ("Open","High","Low","Close","Volume")])
            valid=np.isfinite(values).all(axis=1)&(values[:,4]>=0)
            if valid.any():
                expected.add(digest)
                break
    return expected
