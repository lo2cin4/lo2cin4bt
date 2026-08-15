"""Mechanically split private engine runtime functions into cohesive modules."""

from __future__ import annotations

import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "rust" / "lo2cin4bt_core" / "src" / "engine_runtime.rs"
MODULE_ROOT = SOURCE.with_suffix("")

KEEP_IN_FACADE = {
    "runtime_request_error",
    "execute_engine_request",
    "execute_engine_request_v3",
    "execute_runtime_engine_request",
    "execute_engine_request_batch",
    "execute_engine_request_batch_v3",
    "classify_runtime_route",
}

BAR_TIME = {
    "build_bar_time_audit",
    "expected_bar_time_decisions",
    "validate_prepared_profile_binding",
    "canonical_json_hash",
    "canonical_ordering_key",
    "bar_time_lifecycle_rows",
    "refresh_audit_mapping_lifecycle",
    "audit_lifecycle_row",
    "decision_policy_labels",
    "validate_bundle_request_binding",
    "prepare_runtime_streams",
    "prepare_runtime_streams_from_frames",
}
WORKFLOW = {
    "canonical_workflow_window",
    "slice_runtime_bundle_to_session_range",
    "apply_workflow_history_window",
    "evaluation_bundle",
    "slice_flat_rows",
    "evaluation_row_range",
    "mask_signal_candidate_to_workflow_window",
    "signal_evaluation_projection",
    "contiguous_session_range",
    "slice_signal_candidate",
    "remap_signal_candidate_to_execution",
}
IDENTITY = {
    "validate_sealed_execution_identity_request",
    "attach_execution_identities",
    "attach_single_execution_identity",
    "attach_candidate_execution_identities",
    "execution_identity_value",
}
BATCH = {
    "include_full_batch_results",
    "execute_runtime_engine_request_batch",
    "source_domain_plan_count",
    "source_domain_candidate_bundles",
    "signal_requests_share_prepared_stream_contract",
    "validate_batch_bundle_and_requests",
    "identical_timeline_config",
}
POSITION = {
    "execute_signal_request_batch",
    "execute_position_decision_same_session_batch",
    "validate_position_decision_same_session_actions",
    "position_decision_same_session_candidate",
    "allocation_weight",
    "execute_single_asset_signal",
    "execute_position_decision_same_session",
    "single_signal_candidate",
    "attach_bar_time_action_evidence",
    "validate_next_open_signal_actions",
}
CALENDAR = {
    "execute_calendar_same_session_request_batch",
    "execute_calendar_overlay_request_batch",
    "execute_reset_timer_request_batch",
    "execute_reset_timer",
    "reset_timer_spec",
    "reset_timer_candidate",
    "calendar_session_offset_signal",
    "execute_calendar_same_session",
    "execute_calendar_overlay",
    "calendar_same_session_candidate",
    "calendar_overlay_candidate",
    "calendar_entry",
    "calendar_overlay_weights",
    "action_weights",
}
RANK_SIGNAL = {
    "execute_daily_rank_request_batch",
    "execute_fixed_allocation",
    "execute_daily_rank",
    "daily_rank_evaluation_data",
    "materialize_daily_rank_candidate_for_evaluation",
    "daily_rank_executes_next_open",
    "validate_daily_rank_trigger",
    "daily_rank_candidate",
    "feature_specs",
    "required_market_field_names",
    "collect_condition_field_names",
    "feature_market_fields",
    "condition_from_value",
}
REQUEST_PROJECTION = {
    "required_action_weights",
    "resolved_params",
    "resolved_value",
    "resolved_i64",
    "resolved_f64",
    "resolved_string",
}


def classify(name: str, line_number: int) -> str:
    named = (
        (BAR_TIME, "bar_time_audit"),
        (WORKFLOW, "workflow_window"),
        (IDENTITY, "execution_identity"),
        (BATCH, "batch_plans"),
        (POSITION, "position_decision"),
        (CALENDAR, "calendar_execution"),
        (RANK_SIGNAL, "rank_signal_execution"),
        (REQUEST_PROJECTION, "request_projection"),
    )
    for names, module in named:
        if name in names:
            return module
    if 4540 <= line_number < 4965:
        return "decision_bar_graph"
    if line_number >= 4965:
        return "accounting_inputs"
    raise RuntimeError(f"unclassified engine runtime function: {name}:{line_number}")


def brace_delta(line: str, in_block_comment: bool) -> tuple[int, bool]:
    delta = 0
    index = 0
    quote: str | None = None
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
        if quote is not None:
            char = line[index]
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                quote = None
            index += 1
            continue
        if pair == "//":
            break
        if pair == "/*":
            in_block_comment = True
            index += 2
            continue
        char = line[index]
        # Rust lifetimes use apostrophes (for example ``<'a>``), so only
        # double-quoted strings are excluded from brace accounting here.
        if char == '"':
            quote = char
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
        if delta > 0:
            opened = True
        depth += delta
        if opened and depth == 0:
            return index + 1
    raise RuntimeError(f"unterminated Rust item at line {start + 1}")


def move_inline_tests(source: str) -> str:
    marker = "#[cfg(test)]\nmod timestamp_tests {"
    start = source.find(marker)
    if start < 0:
        return source
    prefix = source[:start]
    lines = source[start:].splitlines(keepends=True)
    module_line = 1
    end = item_end(lines, module_line)
    block = "".join(lines[:end])
    body_start = block.find("{") + 1
    body_end = block.rfind("}")
    body = block[body_start:body_end]
    body = body.replace('"../../../backtester/', '"../../../../backtester/').replace(
        '"../tests/fixtures/', '"../../tests/fixtures/'
    )
    MODULE_ROOT.mkdir(parents=True, exist_ok=True)
    (MODULE_ROOT / "tests.rs").write_text(body.lstrip(), encoding="utf-8")
    return prefix + "#[cfg(test)]\nmod tests;\n"


def main() -> None:
    source = move_inline_tests(SOURCE.read_text(encoding="utf-8"))
    lines = source.splitlines(keepends=True)
    function_pattern = re.compile(
        r"^(?:(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?)fn\s+([A-Za-z0-9_]+)\b"
    )
    functions: list[tuple[str, int, int]] = []
    for index, line in enumerate(lines):
        match = function_pattern.match(line)
        if not match:
            continue
        name = match.group(1)
        start = index
        while start > 0 and lines[start - 1].lstrip().startswith(("#[", "///")):
            start -= 1
        functions.append((name, start, item_end(lines, index)))

    modules: dict[str, list[str]] = {}
    removals: list[tuple[int, int]] = []
    for name, start, end in functions:
        if name in KEEP_IN_FACADE:
            continue
        module = classify(name, start + 1)
        text = "".join(lines[start:end])
        text = re.sub(
            rf"(^|\n)(\s*)fn\s+{re.escape(name)}\b",
            rf"\1\2pub(super) fn {name}",
            text,
            count=1,
        )
        modules.setdefault(module, []).append(text.strip() + "\n")
        removals.append((start, end))

    for start, end in sorted(removals, reverse=True):
        del lines[start:end]
    facade = "".join(lines)
    anchor = "mod runtime_table_access;\nuse runtime_table_access::*;\n"
    declarations = "\n".join(f"mod {name};\nuse {name}::*;" for name in sorted(modules))
    if anchor not in facade:
        raise RuntimeError("engine runtime module anchor missing")
    facade = facade.replace(anchor, anchor + declarations + "\n", 1)
    SOURCE.write_text(facade, encoding="utf-8")

    MODULE_ROOT.mkdir(parents=True, exist_ok=True)
    for name, items in modules.items():
        (MODULE_ROOT / f"{name}.rs").write_text(
            "use super::*;\n\n" + "\n".join(items), encoding="utf-8"
        )


if __name__ == "__main__":
    main()
