"""Lossless parameter catalog projection from verified, committed metadata.

Full canonical configs and compact matrix summaries are formal representations
of the same candidates. This module reconciles their declared parameters; it
never reverse-engineers values from names, IDs, charts or current workspace
configs. Catalog metadata is not a substitute for composition source admission.
"""

from __future__ import annotations

import json
import re
import unicodedata
from collections.abc import Callable
from typing import Any


def candidate_parameter_rows(
    package: dict[str, Any],
    read_json: Callable[[dict[str, Any]], dict[str, Any]],
    run_label: str,
) -> list[dict[str, Any]]:
    """The caller must verify each artifact's path, schema, size and hash."""
    identities = {row["candidate_id"] for row in package["candidates"]}
    parameters: dict[str, dict[str, Any]] = {}
    configs: dict[str, dict[str, Any]] = {}
    labels: dict[str, str] = {}

    def accept_params(key: str, value: Any) -> None:
        if not isinstance(value, dict):
            raise ValueError("Invalid candidate parameter metadata")
        # Strict JSON comparison also rejects non-finite values and distinguishes
        # boolean parameters from numbers (Python True == 1 is not sufficient).
        encoded = json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False)
        if key in parameters and encoded != json.dumps(
            parameters[key], sort_keys=True, ensure_ascii=False, allow_nan=False
        ):
            raise ValueError(f"Ambiguous candidate parameters: {key}")
        parameters[key] = value

    for record in package["artifacts"]:
        schema = record["schema_version"]
        if schema not in {"canonical_result_bundle.v1", "portfolio_matrix_summary.v1"}:
            continue
        body = read_json(record)
        matrix = schema == "portfolio_matrix_summary.v1"
        if matrix and "run_id" in body and body["run_id"] != package["run_id"]:
            raise ValueError("Candidate parameter summary belongs to another run")
        rows = body.get("rows" if matrix else "candidates", [])
        if not isinstance(rows, list):
            raise ValueError("Invalid candidate parameter rows")
        seen: set[str] = set()
        for row in rows:
            if not isinstance(row, dict):
                raise ValueError("Invalid candidate parameter row")
            key = row.get("strategy_id") or (row.get("backtest_id") if matrix else None)
            if not isinstance(key, str) or key not in identities:
                raise ValueError("Parameter metadata refers to an unknown candidate")
            if matrix and "backtest_id" in row and row["backtest_id"] != key:
                raise ValueError("Parameter metadata candidate identities disagree")
            if key in seen:
                raise ValueError("Duplicate candidate parameter metadata")
            seen.add(key)
            if matrix:
                if "semantic_combo" not in row:
                    continue
                combo = row["semantic_combo"]
                fields = row.get("semantic_fields")
                if fields is not None and (
                    not isinstance(fields, list)
                    or any(not isinstance(field, str) for field in fields)
                    or len(set(fields)) != len(fields)
                    or not isinstance(combo, dict)
                    or (fields and set(fields) != set(combo))
                ):
                    raise ValueError("Candidate parameter names and values disagree")
                accept_params(key, combo)
            else:
                config = row.get("config")
                # A compact envelope deliberately omits the resolved config.
                # Its presence must not erase a full config or summary's values.
                if config is None or config == {}:
                    continue
                if not isinstance(config, dict):
                    raise ValueError("Invalid candidate configuration")
                if key in configs and configs[key] != config:
                    raise ValueError("Ambiguous candidate configuration")
                configs[key] = config
                if "resolved_params" in config:
                    accept_params(key, config["resolved_params"])
                platform = config.get("platform", {})
                if isinstance(platform, dict) and platform.get("display_label"):
                    labels[key] = str(platform["display_label"])

    result = []
    for key in sorted(identities):
        params = parameters.get(key, {})
        config = configs.get(key, {})
        platform = config.get("platform")
        fixed_config = (
            package.get("workflow") == "single_backtest"
            and isinstance(platform, dict)
            and platform.get("workflow_id") == "single_backtest"
            and config.get("parameter_domains") == {}
            and key.endswith(":single_backtest:fixed")
        )
        if fixed_config and params:
            raise ValueError(f"Ambiguous candidate parameters: {key}")
        status = (
            "available"
            if params
            else (
                "fixed"
                if fixed_config or (
                    package.get("workflow") == "single_backtest"
                    and not config
                    and key in parameters
                    and key.endswith(":single_backtest:fixed")
                )
                else "unavailable"
            )
        )
        logic = []
        if fixed_config:
            from .metrics_contract_payload import MetricsContractPayloadService

            logic = [
                step for step in MetricsContractPayloadService._strategy_logic_steps(config)
                if step["kind"] == "Indicator"
            ]
        result.append(
            {
                "candidate_id": key,
                "label": labels.get(key) or run_label or key,
                "parameters": params,
                "parameter_status": status,
                **({"strategy_logic": logic} if logic else {}),
            }
        )
    return result


def matches_text_query(values: tuple[str, ...], query: str) -> bool:
    """Casefolded token search that ignores UI punctuation and spacing."""
    parts = re.findall(r"[\w]+", unicodedata.normalize("NFKC", query).casefold())
    if not parts:
        return True
    haystack = re.findall(
        r"[\w]+",
        unicodedata.normalize("NFKC", " ".join(values)).casefold(),
    )
    return all(any(part in candidate for candidate in haystack) for part in parts)


def matches_candidate_query(row: dict[str, Any], query: str) -> bool:
    """Search parameters first; title and exact identity remain discoverable."""
    params = row["parameters"]
    display = " · ".join(f"{key} = {value}" for key, value in sorted(params.items()))
    return matches_text_query(
        (
            row["candidate_id"],
            row["label"],
            display,
            json.dumps(params, ensure_ascii=False, sort_keys=True, allow_nan=False),
        ),
        query,
    )
