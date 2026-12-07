"""I/O-only view of the sole Rust perpetual producer's validated response."""

import copy
import hashlib
import json
import re
from pathlib import Path
from jsonschema import Draft202012Validator
from runtime_contracts.windows_path_io import (
    io_path,
    is_file as io_is_file,
    read_bytes as io_read_bytes,
    read_text as io_read_text,
)

ROOT = Path(__file__).resolve().parents[1] / "backtester"
VALIDATOR = Draft202012Validator(
    json.loads(
        (
            ROOT / "contracts/runtime/perpetual-backtest-result-v1.schema.json"
        ).read_text()
    )
)
CHECKS = frozenset(
    {
        "canonical_request_source_identity",
        "complete_sealed_source_coverage",
        "independent_account_journal_replay",
        "exact_source_derived_table_values",
        "historical_liquidation_rejection",
        "shared_account_valuation_and_metrics",
    }
)


def _validate_native_report(result, report):
    if not isinstance(result, dict) or not isinstance(report, dict):
        raise ValueError("perpetual_result: native validated response required")
    if (
        report.get("schema_version") != "result_validation_report.v1"
        or report.get("status") != "valid"
        or report.get("result_schema_version") != "perpetual_backtest_result.v1"
        or not re.fullmatch("[0-9a-f]{64}", str(report.get("result_hash", "")))
        or report.get("errors") != []
    ):
        raise ValueError("perpetual_result: mandatory native report invalid")
    checks = report.get("checks") or []
    if (
        len(checks) != len(CHECKS)
        or {x.get("check_id") for x in checks} != CHECKS
        or any(x.get("status") != "passed" for x in checks)
    ):
        raise ValueError("perpetual_result: complete native checks required")
    VALIDATOR.validate(result)
    if "trade_summary" in result.get("summary", {}):
        declared = result["summary"]["trade_summary"]
        if (
            declared.get("available")
            is not result["summary"]["closed_trade_statistics_available"]
        ):
            raise ValueError("perpetual_result: projection availability differs")
        roles = set(
            result.get("table_row_counts", {})
            if result.get("result_materialization") == "summary_only"
            else result["artifacts"]
        )
        if not {"perpetual_orders", "perpetual_trade_cycles"}.issubset(roles):
            raise ValueError(
                "perpetual_result: declared native projection roles missing"
            )


def _verify_artifact_files(result, report, expected):
    def file(raw):
        p = Path(raw).resolve()
        p.relative_to(expected)
        if not io_is_file(p):
            raise ValueError("perpetual_result: artifact unavailable")
        return p

    if result.get("result_materialization") == "summary_only":
        roles = {
            "execution_equity_curve",
            "perpetual_account_history",
            "perpetual_fills",
            "perpetual_valuation_series",
        }
        if "trade_summary" in result.get("summary", {}):
            roles |= {"perpetual_orders", "perpetual_trade_cycles"}
        counts = result.get("table_row_counts")
        if (
            result.get("detail_available") is not False
            or result.get("artifacts") != {}
            or "journal_path" in result
            or "journal_sha256" in result
            or not isinstance(counts, dict)
            or set(counts) != roles
            or counts != report.get("table_row_counts")
            or Path(result["locator_path"]).resolve()
            != expected / "candidate_detail_locator.json"
        ):
            raise ValueError("perpetual_result: Summary retention/coverage differs")
        if any(
            io_is_file(expected / (role + ".parquet")) for role in roles
        ) or io_is_file(expected / "period.sqlite"):
            raise ValueError(
                "perpetual_result: Summary retained forbidden Full artifacts"
            )
        saved = file(str(expected / "perpetual_backtest_result.v1.json"))
        if json.loads(io_read_text(saved, encoding="utf-8")) != result:
            raise ValueError("perpetual_result: saved native Summary differs")
        return
    if (
        Path(result["journal_path"]).resolve() != expected / "period.sqlite"
        or Path(result["locator_path"]).resolve()
        != expected / "candidate_detail_locator.json"
    ):
        raise ValueError("perpetual_result: artifact owner paths differ")
    hashes = {result["journal_path"]: result["journal_sha256"]}
    for role, ref in result["artifacts"].items():
        if (
            Path(ref["path"]).resolve() != expected / (role + ".parquet")
            or report.get("table_row_counts", {}).get(role) != ref["row_count"]
        ):
            raise ValueError("perpetual_result: native table coverage differs")
        hashes[ref["path"]] = ref["sha256"]
    if set(report.get("table_row_counts", {})) != set(result["artifacts"]):
        raise ValueError("perpetual_result: native table roles differ")
    for raw, digest in hashes.items():
        if "sha256:" + hashlib.sha256(io_read_bytes(file(raw))).hexdigest() != digest:
            raise ValueError("perpetual_result: native artifact bytes differ")
    saved = file(str(expected / "perpetual_backtest_result.v1.json"))
    if json.loads(io_read_text(saved, encoding="utf-8")) != result:
        raise ValueError(
            "perpetual_result: saved native result differs from service response"
        )


def validated_response(envelope, request, manifest, managed_root, run_id):
    result = copy.deepcopy(envelope.get("perpetual_backtest_result"))
    report = copy.deepcopy(envelope.get("result_validation"))
    _validate_native_report(result, report)
    owner = {
        "candidate_id": request["strategy"]["strategy_id"],
        "request_id": request["request_id"],
        "request_hash": request["request_hash"],
        "run_id": run_id,
        "source_bundle_id": manifest["bundle_id"],
        "source_content_hash": manifest["seal"]["content_hash"],
    }
    if (
        any(result.get(k) != v for k, v in owner.items())
        or result["execution_spec"] != request["simulation"]["perpetual_execution_spec"]
    ):
        raise ValueError("perpetual_result: owner or immutable model differs")
    expected = Path(managed_root).resolve() / ("perpetual_" + run_id)
    _verify_artifact_files(result, report, expected)
    return result, report, expected


def validated_batch_response(envelope, requests, manifest, managed_root, run_id):
    """Validate all native results plus exact parent locator coverage before publication."""

    def reject(message):
        raise ValueError("perpetual_result: batch " + message)

    if not isinstance(envelope, dict) or not requests:
        reject("response and nonempty requests required")
    count = len(requests)
    candidate_ids = [request["strategy"]["strategy_id"] for request in requests]
    request_ids = [request["request_id"] for request in requests]
    if len(set(candidate_ids)) != count or len(set(request_ids)) != count:
        reject("duplicate candidate/request identity")
    native = envelope.get("results")
    bundle = envelope.get("artifact_bundle") or {}
    if (
        envelope.get("schema_version") != "perpetual_batch_execution.v1"
        or envelope.get("candidate_count") != count
        or envelope.get("accounting_backend") != "rust_perpetual_account"
        or envelope.get("result_table_kernel") != "rust_arrow_parquet_bundle.v1"
        or not isinstance(native, list)
        or len(native) != count
        or bundle.get("schema_version") != "shared_result_artifact_bundle.v1"
        or bundle.get("candidate_count") != count
        or bundle.get("run_id") != run_id
    ):
        reject("complete native response required")
    managed = Path(managed_root).resolve()
    root = managed / ("perpetual_batch_" + run_id)
    root.relative_to(managed)
    locator_path = Path(bundle.get("locator_path", "")).resolve()
    if locator_path != root / "candidate_detail_locator.json":
        reject("parent locator owner differs")
    locator = json.loads(io_read_text(locator_path, encoding="utf-8"))
    if (
        locator.get("schema_version") != "candidate_detail_locator_manifest.v1"
        or locator.get("run_id") != run_id
        or locator.get("candidate_count") != count
        or not isinstance(locator.get("candidates"), list)
        or len(locator["candidates"]) != count
    ):
        reject("parent locator coverage differs")
    results, reports, table_paths = [], [], {}
    for index, (request, child, entry) in enumerate(
        zip(requests, native, locator["candidates"], strict=True)
    ):
        child_run_id = f"{run_id}_candidate_{index:06}"
        result = child.get("perpetual_backtest_result") or {}
        if result.get("run_id") != child_run_id:
            reject("child run identity differs")
        result, report, _ = validated_response(
            child, request, manifest, root, child_run_id
        )
        if (
            entry.get("candidate_index") != index
            or entry.get("candidate_id") != candidate_ids[index]
            or entry.get("tables") != result["artifacts"]
        ):
            reject("parent locator candidate/table identity differs")
        if result.get("result_materialization") == "summary_only":
            summary_path = (
                root
                / ("perpetual_" + child_run_id)
                / "perpetual_backtest_result.v1.json"
            )
            expected_summary = {
                "result_materialization": "summary_only",
                "detail_available": False,
                "summary_path": str(summary_path),
                "summary_sha256": "sha256:"
                + hashlib.sha256(io_read_bytes(summary_path)).hexdigest(),
                "request_hash": result["request_hash"],
                "source_content_hash": result["source_content_hash"],
                "execution_spec": result["execution_spec"],
            }
            if any(entry.get(key) != value for key, value in expected_summary.items()):
                reject("Summary locator immutable identity differs")
        elif any(key in entry for key in ("summary_path", "summary_sha256")):
            reject("Full locator has Summary references")
        for role, ref in result["artifacts"].items():
            table_paths.setdefault(role, []).append(ref["path"])
        results.append(result)
        reports.append(report)
    if locator.get("table_paths") != table_paths:
        reject("parent locator table paths differ")
    return results, reports, root


def publication_contexts(payload, managed_root):
    """Normalize owned native candidate/report pairs for the existing stages."""
    managed = Path(managed_root).resolve()
    if "perpetual_backtest_results" not in payload:
        return [
            (
                payload["perpetual_backtest_result"],
                payload.get("perpetual_result_validation"),
                managed,
            )
        ]
    results = payload["perpetual_backtest_results"]
    reports = payload.get("perpetual_result_validations")
    run_id = payload.get("perpetual_batch_run_id")
    if (
        "perpetual_backtest_result" in payload
        or not isinstance(results, list)
        or not results
        or not isinstance(reports, list)
        or len(reports) != len(results)
        or not isinstance(run_id, str)
        or not run_id
    ):
        raise ValueError("perpetual_result: incomplete batch publication")
    root = managed / ("perpetual_batch_" + run_id)
    root.relative_to(managed)
    ids = [result.get("candidate_id") for result in results]
    if any(not isinstance(owner, str) or not owner for owner in ids) or len(
        set(ids)
    ) != len(ids):
        raise ValueError("perpetual_result: duplicate batch publication identity")
    if any(
        result.get("run_id") != f"{run_id}_candidate_{index:06}"
        for index, result in enumerate(results)
    ):
        raise ValueError("perpetual_result: batch publication child owner differs")
    return [
        (result, report, root) for result, report in zip(results, reports, strict=True)
    ]


def publication_artifacts(result, report, managed_root):
    """Bind native files to their candidate; never construct financial values."""
    _validate_native_report(result, report)
    expected = Path(managed_root).resolve() / ("perpetual_" + result["run_id"])
    expected.relative_to(Path(managed_root).resolve())
    _verify_artifact_files(result, report, expected)
    entries = {
        Path(ref["path"]).resolve(): "perpetual_"
        + role.removeprefix("perpetual_")
        + ".v1"
        for role, ref in result["artifacts"].items()
    }
    if result.get("result_materialization", "full") == "full":
        entries[Path(result["journal_path"]).resolve()] = "perpetual_account_journal.v1"
    entries[expected / "perpetual_backtest_result.v1.json"] = (
        "perpetual_backtest_result.v1"
    )
    if result.get("result_materialization") == "summary_only":
        entries[expected / "normal_execution_result.json"] = (
            "perpetual_execution_envelope.v1"
        )
    return result["candidate_id"], entries


def preserve_locator(locator, *, managed_root):
    """Keep native provenance beside its owned output before index conversion."""
    source = Path(locator).resolve()
    source.relative_to(Path(managed_root).resolve())
    destination = source.with_name("native_candidate_detail_locator.json")
    data = io_read_bytes(source)
    # Exclusive creation also prevents a repeated handoff replacing evidence.
    with open(io_path(destination), "xb") as stream:
        stream.write(data)
    return {
        "original": str(source),
        "recovery": str(destination),
        "sha256": "sha256:" + hashlib.sha256(data).hexdigest(),
    }


def matrix_row(result, report, config):
    candidate = result["candidate_id"]
    performance = result["summary"]["performance"] or {}
    mode = result.get("result_materialization", "full")
    if mode == "summary_only":
        import math

        final_equity = result["summary"].get("final_equity")
        if (
            isinstance(final_equity, bool)
            or not isinstance(final_equity, (int, float))
            or not math.isfinite(final_equity)
            or final_equity <= 0
        ):
            raise ValueError("perpetual_result: native final equity unavailable")
    elif mode == "full":
        import pyarrow.parquet as pq

        # Read native display NAV; neither mode computes financial values in Python.
        equity = pq.read_table(
            io_path(Path(result["artifacts"]["execution_equity_curve"]["path"])),
            columns=["Equity_value"],
        )["Equity_value"]
        final_equity = equity[-1].as_py()
    else:
        raise ValueError("perpetual_result: unknown retention mode")
    return dict(
        backtest_id=candidate,
        strategy_id=candidate,
        label=config.get("platform", {}).get("display_label") or candidate,
        result_type="usdt_perpetual",
        result_materialization=mode,
        detail_available=mode == "full",
        final_equity=final_equity,
        total_return=performance.get("Total_return"),
        cagr=performance.get("Annualized_return (CAGR)"),
        sharpe=performance.get("Sharpe"),
        sortino=performance.get("Sortino"),
        calmar=performance.get("Calmar"),
        max_drawdown=performance.get("Max_drawdown"),
        trade_count=None,
        fill_count=result["summary"]["actual_fills"],
        closed_trade_statistics_available=result["summary"][
            "closed_trade_statistics_available"
        ],
        execution_backend="rust_perpetual_account",
        semantic_combo={},
        semantic_fields=[],
        result_validation=report,
        perpetual_summary=copy.deepcopy(result["summary"]),
    )
