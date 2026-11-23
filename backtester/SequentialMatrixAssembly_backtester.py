"""Assemble validated singleton Full candidate indexes into one managed batch."""
from __future__ import annotations

import hashlib
import re
import secrets
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
from runtime_contracts.windows_path_io import io_path, read_bytes


def assemble_sequential_full_indexes(parts: list[tuple[str, dict[str, Any], dict[str, Any], dict[str, Any], str, dict[str, Any]]], *, managed_root: Path, storage_run_id: str, source_content_hash: str) -> dict[str, Any]:
    """Validate each singleton; write new shared tables/index without replacing sources."""
    if not parts or not source_content_hash or len({part[0] for part in parts}) != len(parts):
        raise ValueError("sequential candidates are empty or duplicated")
    root = managed_root.resolve()
    validated = []
    roles = None
    batch_plan_hash = None
    for candidate, metadata, report, identity, expected_request_hash, context in parts:
        if (not expected_request_hash or identity.get("candidate_id") != candidate
                or identity.get("engine_request_hash") != expected_request_hash
                or identity.get("market_data_bundle_content_hash") != source_content_hash):
            raise ValueError("sequential candidate request or source identity differs")
        if (context.get("request_hash") != expected_request_hash or context.get("bundle_content_hash") != source_content_hash
                or not context.get("batch_plan_hash")):
            raise ValueError("sequential candidate batch context differs")
        if batch_plan_hash is None:
            batch_plan_hash = context["batch_plan_hash"]
        elif context["batch_plan_hash"] != batch_plan_hash:
            raise ValueError("sequential candidates belong to different batch plans")
        if metadata.get("candidate_count") != 1 or report.get("status") != "valid":
            raise ValueError("sequential candidate metadata or validation is invalid")
        context = load_candidate_detail_index(metadata, managed_root=root, candidate_id=candidate)
        tables = context["tables"]
        current_roles = set(tables)
        if roles is None:
            roles = current_roles
        elif current_roles != roles:
            raise ValueError("sequential candidates have different result table roles")
        if any(not re.fullmatch(r"[a-z0-9_]+", role) for role in current_roles):
            raise ValueError("sequential result table role is invalid")
        counts = report.get("table_row_counts") or {}
        for role, count in counts.items():
            if role not in tables or tables[role]["row_count"] != count:
                raise ValueError("sequential candidate table count differs from validation")
        validated.append((candidate, tables))
    batch_dir = root / "sequential_batches" / (hashlib.sha256(storage_run_id.encode()).hexdigest()[:24] + "_" + secrets.token_hex(8))
    batch_dir.mkdir(parents=True, exist_ok=False)
    output_paths: dict[str, Path] = {}
    for role in sorted(roles or ()):
        output = batch_dir / f"{role}.parquet"
        with open(io_path(output), "xb") as sink:
            writer = None
            try:
                for candidate, tables in validated:
                    table = pq.read_table(io_path(tables[role]["path"]))
                    if table.num_rows != tables[role]["row_count"] or "Backtest_id" not in table.column_names:
                        raise ValueError("sequential source table count or identity column differs")
                    ids = table.column("Backtest_id")
                    if ids.null_count or set(ids.to_pylist()) - {candidate}:
                        raise ValueError("sequential source table contains another candidate")
                    if writer is None:
                        writer = pq.ParquetWriter(sink, table.schema)
                    elif not table.schema.equals(writer.schema, check_metadata=False):
                        raise ValueError("sequential candidate table schemas differ")
                    writer.write_table(table)
            finally:
                if writer is not None:
                    writer.close()
        output_paths[role] = output
    records = []
    for index, (candidate, tables) in enumerate(validated):
        for role, ref in tables.items():
            records.append({"schema_version":"candidate_detail_index.v1", "storage_run_id":storage_run_id,
                "candidate_count":len(parts), "candidate_id":candidate, "candidate_index":index,
                "table_name":role, "path":str(output_paths[role]), "row_count":ref["row_count"]})
    index_path = batch_dir / "candidate_detail_index.parquet"
    with open(io_path(index_path), "xb") as sink:
        pd.DataFrame(records).to_parquet(sink, index=False)
    metadata = {"schema_version":"shared_matrix_artifact_metadata.v2", "storage_run_id":storage_run_id,
        "candidate_count":len(parts), "index_schema":"candidate_detail_index.v1", "index_path":str(index_path),
        "index_content_hash":"sha256:" + hashlib.sha256(read_bytes(index_path)).hexdigest(),
        "hash_algorithm":"sha256", "reader":"shared_backtest_detail_reader.v1"}
    load_candidate_detail_index(metadata, managed_root=root)
    return metadata
