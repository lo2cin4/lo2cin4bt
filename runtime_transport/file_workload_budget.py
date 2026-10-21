"""Transport time budgets derived from row counts; no financial interpretation."""
from pathlib import Path

from runtime_contracts.windows_path_io import io_path


def file_operation_timeout(rows: int, minimum: int, seconds_per_100k: int) -> int:
    return max(minimum, ((rows + 99_999) // 100_000) * seconds_per_100k)


def atomic_seal_timeout(payload: dict, minimum: int) -> int:
    import pyarrow.parquet as pq
    stock=payload.get("stock_basis_action_evidence_artifact")
    restoration_rows=0
    artifacts = [payload.get(key) for key in ("execution_artifact", "cash_evidence_artifact", "cash_open_quote_artifact", "account_inputs_artifact", "stock_basis_action_evidence_artifact")]
    references = payload.get("reference_artifacts", [])
    if not isinstance(references, list):
        return minimum
    artifacts += references
    rows = 0
    for artifact in artifacts:
        if artifact is None:
            continue
        if not isinstance(artifact, dict):
            return minimum
        try:
            root = Path(artifact["artifact_root"])
            relative = Path(artifact["artifact_relative_path"])
            if not root.is_absolute() or relative.is_absolute() or ".." in relative.parts:
                return minimum
            candidate = (root / relative).resolve()
            if not candidate.is_relative_to(root.resolve()):
                return minimum
            count = pq.ParquetFile(io_path(candidate)).metadata.num_rows
            if type(count) is not int or count <= 0:
                return minimum
            rows += count
            if artifact is stock:
                policy=(artifact.get("feature_spec") or {}).get("stock_price_basis_policy") or {}
                if artifact.get("evidence_schema_version")=="stock_basis_action_evidence.v2" and policy.get("schema_version")=="stock_price_basis_policy.v3" and policy.get("execution_transform")=="restore_historical_share_units" and count<=32768 and count==(artifact.get("metadata_accounting") or {}).get("reserved_rows"):
                    restoration_rows=count
        except (KeyError, TypeError, ValueError, OSError):
            # Preserve the existing native rejection and error classification.
            return minimum
    # Bound a malformed footer's scheduling effect; Rust still owns row limits.
    # Atomic seal writes/hash-captures every row, then independently replays
    # the staged Parquet bytes. Budget both passes (15s/100k each).
    # R3 measured 6,923,520 input rows: 1050s expired during the second
    # execution replay (884,736 rows); the two-pass ceiling is 2100s.
    normal=max(minimum,min(3600,file_operation_timeout(rows,minimum,30)))
    # Only validated bounded stock restoration gets this waiting allowance.
    # It does not improve the existing per-row factor scan or the finance budget.
    stock_budget=min(360,((restoration_rows+8191)//8192)*90) if restoration_rows else minimum
    return max(normal,stock_budget)
