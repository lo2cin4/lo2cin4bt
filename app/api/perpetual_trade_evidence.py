"""Bounded transport of committed raw fill receipts. No finance calculations."""

import hashlib
import json
import math
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import quote

import pyarrow.parquet as pq

from runtime_contracts.windows_path_io import io_path

MAX_FILLS = 80_000
MAX_JOURNAL_ROWS = 100_000
MAX_EVIDENCE_BYTES = 32 * 1024 * 1024
MAX_SCAN_BYTES = 256 * 1024 * 1024


def load_percentage_evidence(
    service, run_id, candidate_id, result, indexed, cycles, cycle_hash
):
    """Failure affects only this optional section; never a page/legacy fallback."""
    try:
        package = service.registry.result_packages
        _, fill_path = package.require_candidate_artifact(
            run_id, candidate_id, ("perpetual_fills.v1",)
        )
        fill_verified = package.verify_artifact_path(run_id, fill_path)
        fill_ref = result["artifacts"]["perpetual_fills"]
        index_ref = indexed["tables"]["perpetual_fills"]
        if (
            fill_path != Path(fill_ref["path"]).resolve()
            or fill_path != Path(index_ref["path"]).resolve()
            or fill_verified["content_hash"] != fill_ref["sha256"]
            or index_ref["row_count"] != fill_ref["row_count"]
        ):
            raise ValueError("fill source binding differs")
        fill_record, _ = package.require_candidate_artifact(
            run_id, candidate_id, ("perpetual_fills.v1",)
        )
        if (
            fill_record["row_count"] != fill_ref["row_count"]
            or fill_record["schema_version"] != "perpetual_fills.v1"
        ):
            raise ValueError("fill package count/schema differs")
        _, journal = package.require_candidate_artifact(
            run_id, candidate_id, ("perpetual_account_journal.v1",)
        )
        journal_verified = package.verify_artifact_path(run_id, journal)
        if (
            journal != Path(result["journal_path"]).resolve()
            or journal_verified["content_hash"] != result["journal_sha256"]
        ):
            raise ValueError("journal source binding differs")
        if (
            fill_ref["row_count"] > MAX_FILLS
            or Path(io_path(fill_path)).stat().st_size > MAX_EVIDENCE_BYTES
        ):
            return {"unavailable_reason": "percentage_input_budget_exceeded"}
        parquet = pq.ParquetFile(io_path(fill_path))
        if parquet.metadata.num_rows != fill_ref["row_count"]:
            raise ValueError("fill table count differs")
        # immutable read-only URI, including Windows extended-length path helper.
        uri = "file:" + quote(io_path(journal), safe="/:\\") + "?mode=ro&immutable=1"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            schema, context_bytes, count, digest, payload_bytes = connection.execute(
                "select schema,context,count,digest,payload_bytes from execution_journal_meta where singleton=1"
            ).fetchone()
            receipt = result["receipt"]["account_receipt"]
            if (
                schema != "execution_journal.v1"
                or {"count": count, "digest": digest, "payload_bytes": payload_bytes}
                != receipt["journal_head"]
                or hashlib.sha256(context_bytes).hexdigest()
                != receipt["execution_context_sha256"]
            ):
                raise ValueError("journal sealed head/context differs")
            context = json.loads(context_bytes)
            account = result["execution_spec"]["account"]
            scales = account["scales"]
            if (
                context["sealed_source_sha256"] != receipt["source_binding_sha256"]
                or context["config"]["identity"] != account["identity"]
                or any(
                    str(context["config"]["scales"][k]) != str(v)
                    for k, v in scales.items()
                )
            ):
                raise ValueError("journal account/source/scales differ")
            if count > MAX_JOURNAL_ROWS or payload_bytes > MAX_SCAN_BYTES:
                return {"unavailable_reason": "percentage_input_budget_exceeded"}
            raw_fills = {}
            retained_bytes = len(json.dumps(cycles, allow_nan=False).encode())
            if retained_bytes > MAX_EVIDENCE_BYTES:
                return {"unavailable_reason": "percentage_input_budget_exceeded"}
            rows = 0
            consumed = len(context_bytes)
            for cursor, record_bytes in connection.execute(
                "select cursor,record from execution_journal_rows order by cursor"
            ):
                rows += 1
                consumed += len(record_bytes)
                if rows > MAX_JOURNAL_ROWS or consumed > MAX_SCAN_BYTES:
                    return {"unavailable_reason": "percentage_input_budget_exceeded"}
                if cursor != rows:
                    raise ValueError("journal cursor count differs")
                outcome = json.loads(record_bytes)["outcome"]
                activation = (
                    outcome.get("Activation", {}) if isinstance(outcome, dict) else {}
                )
                for fill in activation.get("fills", []):
                    raw = fill["account_receipt"]
                    event = raw["event_id"]
                    if event in raw_fills or len(raw_fills) >= MAX_FILLS:
                        raise ValueError("duplicate/oversized raw fills")
                    # Retain only the exact receipt fields used below. Large
                    # mark/account snapshots remain in this streamed row.
                    retained = {k: fill[k] for k in ("order_id", "price", "quantity")}
                    retained["account_receipt"] = {
                        k: raw[k]
                        for k in ("event_id", "opened_quantity", "closed_quantity")
                    }
                    retained_bytes += len(
                        json.dumps(retained, allow_nan=False).encode()
                    )
                    if retained_bytes > MAX_EVIDENCE_BYTES:
                        return {
                            "unavailable_reason": "percentage_input_budget_exceeded"
                        }
                    raw_fills[event] = retained
            if rows != count:
                raise ValueError("journal row count differs")
        fills = []
        for batch in parquet.iter_batches(batch_size=200):
            for fill in batch.to_pylist():
                service._validate_row(fill, candidate_id)
                raw = raw_fills.pop(fill["fill_id"])
                if (
                    str(raw["price"]) != fill["price_atoms"]
                    or str(raw["quantity"]) != fill["quantity_atoms"]
                    or raw["order_id"] != fill["order_id"]
                ):
                    raise ValueError("raw/display fill differs")
                fills.append(
                    {
                        **{
                            k: fill[k]
                            for k in (
                                "fill_id",
                                "quantity_atoms",
                                "price_atoms",
                                "side",
                                "open_cycle_id",
                                "close_cycle_id",
                            )
                        },
                        "receipt": {
                            k: raw["account_receipt"][k]
                            for k in ("event_id", "opened_quantity", "closed_quantity")
                        },
                    }
                )
        if raw_fills or len(fills) != fill_ref["row_count"]:
            raise ValueError("full fill population differs")
        if (
            package.verify_artifact_path(run_id, journal)["content_hash"]
            != journal_verified["content_hash"]
            or package.verify_artifact_path(run_id, fill_path)["content_hash"]
            != fill_verified["content_hash"]
        ):
            raise ValueError("source changed while reading")
        evidence = dict(
            source_hashes={
                "cycles": cycle_hash,
                "fills": fill_verified["content_hash"],
                "journal": journal_verified["content_hash"],
            },
            scales=scales,
            cycles=cycles,
            fills=fills,
            fill_row_count=len(fills),
        )
        if len(json.dumps(evidence, allow_nan=False).encode()) > MAX_EVIDENCE_BYTES:
            return {"unavailable_reason": "percentage_input_budget_exceeded"}
        return evidence
    except Exception:
        # This optional addition cannot discard valid existing amount statistics.
        return {"unavailable_reason": "opening_evidence_unavailable"}


def validate_percentage_analysis(section, evidence, completed_count, cycle_count):
    """Validate native output shape/population only; no return/ACF calculations."""
    if not isinstance(section, dict) or type(section.get("available")) is not bool:
        raise ValueError("percentage analysis missing/malformed")
    if not section["available"]:
        if not isinstance(section.get("reason"), str) or not section["reason"]:
            raise ValueError("percentage unavailable reason missing")
        if any(
            k in section
            for k in (
                "histogram",
                "audit_samples",
                "acf",
                "mean_winning_fraction",
                "mean_losing_fraction",
            )
        ):
            raise ValueError("unavailable percentage contains computed values")
        return
    if (
        evidence.get("unavailable_reason")
        or section.get("reason") is not None
        or section.get("definition")
        != "cycle_net_including_fees_funding_over_opening_notional.v1"
        or section.get("source_hashes") != evidence["source_hashes"]
        or type(section.get("completed_count")) is not int
        or section["completed_count"] != completed_count
        or type(section.get("cycle_row_count")) is not int
        or section["cycle_row_count"] != cycle_count
        or type(section.get("fill_row_count")) is not int
        or section["fill_row_count"] != evidence["fill_row_count"]
    ):
        raise ValueError("percentage identity/hash/population differs")

    def finite(x):
        return type(x) in (int, float) and math.isfinite(x)

    for key, sign in [("mean_winning_fraction", 1), ("mean_losing_fraction", -1)]:
        value = section.get(key)
        if value is not None and (not finite(value) or value * sign <= 0):
            raise ValueError("percentage mean range differs")
    bins = section.get("histogram")
    if (
        not isinstance(bins, list)
        or len(bins) > 20
        or (completed_count > 0 and not bins)
    ):
        raise ValueError("percentage histogram budget differs")
    prior = None
    for b in bins:
        lo, hi, count = (
            b.get(k) for k in ("lower_fraction", "upper_fraction", "count")
        )
        if (
            not finite(lo)
            or not finite(hi)
            or lo > hi
            or type(count) is not int
            or count < 0
            or prior is not None
            and abs(prior - lo) > 1e-12
        ):
            raise ValueError("percentage histogram shape differs")
        prior = hi
    if sum(b["count"] for b in bins) != completed_count:
        raise ValueError("percentage histogram population differs")
    samples = section.get("audit_samples")
    if not isinstance(samples, list) or len(samples) != min(20, completed_count):
        raise ValueError("percentage audit sample budget differs")
    ids = set()
    prior = None
    for sample in samples:
        cycle = sample.get("cycle_id")
        time = sample.get("exit_time_ns")
        notional = sample.get("opening_notional_atoms")
        net = sample.get("net_realized_atoms")
        if (
            not isinstance(cycle, str)
            or not cycle
            or cycle in ids
            or not isinstance(time, str)
            or not time.lstrip("-").isdigit()
            or not isinstance(notional, str)
            or not notional.isdigit()
            or int(notional) <= 0
            or not isinstance(net, str)
            or not net.lstrip("-").isdigit()
            or not finite(sample.get("net_return_fraction"))
        ):
            raise ValueError("percentage audit sample malformed")
        order = (int(time), cycle)
        if prior is not None and order <= prior:
            raise ValueError("percentage sample order differs")
        prior = order
        ids.add(cycle)
    acf = section.get("acf")
    if not isinstance(acf, dict) or type(acf.get("available")) is not bool:
        raise ValueError("percentage ACF malformed")
    if not acf["available"]:
        if (
            acf.get("reason")
            not in ("fewer_than_five_completed_cycles", "zero_variance")
            or "points" in acf
        ):
            raise ValueError("percentage ACF unavailable malformed")
        if completed_count < 5 and acf["reason"] != "fewer_than_five_completed_cycles":
            raise ValueError("percentage ACF sample eligibility differs")
    else:
        points = acf.get("points")
        if (
            completed_count < 5
            or acf.get("reason") is not None
            or not finite(acf.get("reference_band"))
            or abs(acf["reference_band"] - 1.96 / math.sqrt(completed_count)) > 1e-12
            or not isinstance(points, list)
            or len(points) != min(10, completed_count - 1)
        ):
            raise ValueError("percentage ACF sample/budget differs")
        for lag, p in enumerate(points, 1):
            if (
                type(p.get("lag")) is not int
                or p["lag"] != lag
                or not finite(p.get("correlation"))
                or abs(p["correlation"]) > 1
            ):
                raise ValueError("percentage ACF point differs")
