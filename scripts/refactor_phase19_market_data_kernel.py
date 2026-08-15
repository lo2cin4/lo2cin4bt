"""Mechanically split the Rust market-data kernel into cohesive modules."""

from __future__ import annotations

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "rust" / "lo2cin4bt_core" / "src" / "market_data_kernel.rs"
MODULE_ROOT = SOURCE.with_suffix("")

ATOMIC_INGRESS = {
    "validate_market_data_bundle_v3_atomic_ingress_request",
    "validate_atomic_ingress_descriptor",
    "atomic_ingress_parquet_rows",
    "copy_atomic_ingress_artifact",
    "atomic_window_timestamp",
    "write_atomic_session_windows",
    "seal_market_data_bundle_v3_atomic_ingress",
    "seal_market_data_bundle_v3_atomic_ingress_with_cancellation",
}
INGRESS_VALIDATION = {
    "materialize_execution_timeline_from_ingress",
    "validate_reference_ingress_artifact",
    "validate_reference_ingress_metadata",
    "validate_reference_ingress_rows",
    "validate_reference_ingress_schema",
    "reference_ingress_logical_fields",
    "read_verified_session_window_authority",
    "validate_execution_ingress_schema",
    "timeline_string_column",
    "timeline_timestamp_column",
    "required_json_text",
    "sha256_file",
    "format_utc_timestamp",
}
ELIGIBILITY = {
    "eligibility_mapping_schema",
    "eligibility_mapping_batch",
    "write_eligibility_mapping_batch",
    "derive_eligibility_mapping",
    "validate_recomputed_eligibility",
    "parse_pt_seconds_ns",
    "available_by_order_cutoff",
    "reference_is_fresh",
}
REPLAY = {
    "replay_market_data_bundle_v3",
    "replay_market_data_bundle_v3_with_consumer",
    "replay_table",
    "capture_evidence",
    "validate_raw_stream_bindings",
}
RECOVERY = {
    "new_scratch_owner_token",
    "recover_stale_scratch",
    "lock_seal_global",
    "unlock_seal_global",
    "recover_stale_seal_transactions",
    "recover_stale_seal_transactions_locked",
    "read_seal_transaction_marker",
    "try_lock_seal_sidecar",
    "seal_sidecar_is_active",
    "cleanup_seal_sidecar",
    "cleanup_final_seal_markers",
    "cleanup_owned_staging",
    "validate_owned_staging_tree",
    "is_windows_reparse_point",
}
MANIFEST_VALIDATION = {
    "validate_manifest_contract",
    "validate_mapping_policy",
    "validate_bar_spec",
    "validate_reference_source",
    "validate_external_feature_identity",
    "validate_availability_source",
    "is_identifier",
    "validate_ordered_fields",
    "validate_stream_calendar",
    "flattened_tables",
    "normalize_draft_identities",
    "recompute_seal_hash",
    "reject_non_nfc_or_float",
    "validate_nfc",
    "validate_text_limits",
    "validate_container_limits",
    "is_lower_hex_64",
}
SEAL = {
    "seal_market_data_bundle_v3",
    "ensure_seal_not_canceled",
    "seal_market_data_bundle_v3_with_cancellation",
    "apply_sealed_table_identities",
    "seal_table_from_ingress",
    "flush_and_validate_seal_writer",
    "safe_staging_path",
    "validate_parquet_row_group_budgets",
    "open_preflighted_parquet",
    "read_sealed_manifest",
    "sync_directory_tree",
    "sync_directory",
    "write_new_seal_marker_file",
    "write_immutable_seal_marker",
    "debug_corrupt_staged_table",
    "debug_pause_at_seal_point",
}


def classify(name: str) -> str:
    groups = (
        (ATOMIC_INGRESS, "atomic_ingress"),
        (INGRESS_VALIDATION, "ingress_validation"),
        (ELIGIBILITY, "eligibility"),
        (REPLAY, "replay"),
        (RECOVERY, "recovery"),
        (MANIFEST_VALIDATION, "manifest_validation"),
        (SEAL, "seal"),
    )
    for names, module in groups:
        if name in names:
            return module
    return "table_validation"


def brace_delta(line: str, in_block_comment: bool) -> tuple[int, bool]:
    delta = 0
    index = 0
    quote = False
    escaped = False
    while index < len(line):
        pair = line[index : index + 2]
        if in_block_comment:
            if pair == "*/":
                in_block_comment = False
                index += 2
                continue
            index += 1
            continue
        if quote:
            char = line[index]
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == '"':
                quote = False
            index += 1
            continue
        if pair == "//":
            break
        if pair == "/*":
            in_block_comment = True
            index += 2
            continue
        char = line[index]
        if char == '"':
            quote = True
        elif char == "{":
            delta += 1
        elif char == "}":
            delta -= 1
        index += 1
    return delta, in_block_comment


def item_end(lines: list[str], start: int) -> int:
    depth = 0
    opened = False
    in_block = False
    for index in range(start, len(lines)):
        delta, in_block = brace_delta(lines[index], in_block)
        opened = opened or delta > 0
        depth += delta
        if opened and depth == 0:
            return index + 1
    raise RuntimeError(f"unterminated Rust item at line {start + 1}")


def move_inline_tests(source: str) -> str:
    marker = "#[cfg(test)]\nmod tests {"
    start = source.find(marker)
    if start < 0:
        return source
    lines = source[start:].splitlines(keepends=True)
    end = item_end(lines, 1)
    block = "".join(lines[:end])
    body = block[block.find("{") + 1 : block.rfind("}")]
    MODULE_ROOT.mkdir(parents=True, exist_ok=True)
    (MODULE_ROOT / "tests.rs").write_text(body.lstrip(), encoding="utf-8")
    return source[:start] + "#[cfg(test)]\nmod tests;\n"


def main() -> None:
    if MODULE_ROOT.exists():
        raise RuntimeError("market_data_kernel module directory already exists")
    source = move_inline_tests(SOURCE.read_text(encoding="utf-8"))
    lines = source.splitlines(keepends=True)
    pattern = re.compile(
        r"^(?:(pub(?:\([^)]*\))?)\s+)?(?:async\s+)?fn\s+([A-Za-z0-9_]+)\b"
    )
    functions: list[tuple[str, str | None, int, int]] = []
    for index, line in enumerate(lines):
        match = pattern.match(line)
        if not match:
            continue
        start = index
        while start > 0 and lines[start - 1].lstrip().startswith(("#[", "///")):
            start -= 1
        functions.append(
            (match.group(2), match.group(1), start, item_end(lines, index))
        )

    modules: dict[str, list[str]] = {}
    public: dict[str, list[str]] = {}
    crate_public: dict[str, list[str]] = {}
    removals: list[tuple[int, int]] = []
    for name, visibility, start, end in functions:
        module = classify(name)
        item = "".join(lines[start:end])
        if visibility is None:
            item = re.sub(
                rf"(^|\n)(\s*)fn\s+{re.escape(name)}\b",
                rf"\1\2pub(super) fn {name}",
                item,
                count=1,
            )
        elif visibility == "pub":
            public.setdefault(module, []).append(name)
        elif visibility == "pub(crate)":
            crate_public.setdefault(module, []).append(name)
        modules.setdefault(module, []).append(item.strip() + "\n")
        removals.append((start, end))

    for start, end in sorted(removals, reverse=True):
        del lines[start:end]
    facade = "".join(lines)
    if "#[cfg(test)]\nmod tests;" not in facade:
        facade += "\n#[cfg(test)]\nmod tests;\n"
    anchor = "use std::sync::Arc;\n"
    declarations: list[str] = []
    for module in sorted(modules):
        declarations.extend((f"mod {module};", f"use {module}::*;"))
        if module in public:
            declarations.append(
                f"pub use {module}::{{{', '.join(sorted(public[module]))}}};"
            )
        if module in crate_public:
            declarations.append(
                f"pub(crate) use {module}::{{{', '.join(sorted(crate_public[module]))}}};"
            )
    if anchor not in facade:
        raise RuntimeError("market-data kernel import anchor missing")
    facade = facade.replace(anchor, anchor + "\n" + "\n".join(declarations) + "\n", 1)
    SOURCE.write_text(facade, encoding="utf-8")

    for module, items in modules.items():
        (MODULE_ROOT / f"{module}.rs").write_text(
            "use super::*;\n\n" + "\n".join(items), encoding="utf-8"
        )


if __name__ == "__main__":
    main()
