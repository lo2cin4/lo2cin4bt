"""Neutral admission planning for bounded EngineRequest matrix operations."""

from __future__ import annotations

import math
from dataclasses import asdict, dataclass
from typing import Any, Mapping


WORKLOAD_PLAN_SCHEMA_VERSION = "matrix_workload_plan.v1"
WORKLOAD_POLICY_VERSION = "matrix_workload_admission_policy.v2"
WORKLOAD_POLICY_PROVENANCE = {
    "observed_run_id": "20260817_663a17bcc3cf",
    "basis": "observed full-artifact matrix run used as an admission anchor",
    "interpretation": "deterministic admission policy, not measured throughput",
}

# These are deterministic admission budgets. They are deliberately not named
# or exposed as measured throughput, latency, or benchmark performance.
MIN_EFFECTIVE_DEADLINE_SECONDS = 30
MAX_EFFECTIVE_DEADLINE_SECONDS = 3_600
BASE_ADMISSION_BUDGET_SECONDS = 30
ADMISSION_CANDIDATE_ROW_WORK_UNITS_PER_BUDGET_SECOND = 4_000
FULL_ARTIFACT_ADMISSION_BUDGET_SECONDS_PER_RETAINED_CANDIDATE = 2.0
SUMMARY_ARTIFACT_ADMISSION_BUDGET_SECONDS_PER_RETAINED_CANDIDATE = 0.1
FULL_CHUNK_CANDIDATE_ROW_WORK = 65_536
SUMMARY_CHUNK_CANDIDATE_ROW_WORK = 131_072
DEADLINE_ROUNDING_SECONDS = 30
CHUNK_RECOMMENDATION_STATUS = "enforced_phase_2b"


class WorkloadPlanError(ValueError):
    """Typed failure raised before an operation is submitted to Rust."""

    def __init__(self, code: str, message: str, *, context: Mapping[str, Any]):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.context = dict(context)


@dataclass(frozen=True)
class MatrixWorkloadPlan:
    schema_version: str
    candidate_count: int
    row_count: int
    symbol_count: int
    route: str
    result_materialization: str
    artifact_retention: int | str
    estimated_candidate_row_work: int
    recommended_chunk_size: int
    chunk_recommendation_status: str
    admission_budget_seconds: int
    effective_deadline_seconds: int
    capacity_decision: str
    timeout_source: str
    policy: dict[str, Any]

    @property
    def estimated_deadline_seconds(self) -> int:
        """Compatibility alias; this is an admission budget, not a measurement."""

        return self.admission_budget_seconds

    def to_dict(self) -> dict[str, Any]:
        payload = asdict(self)
        # Keep the first slice's field readable to existing consumers while
        # making the new policy meaning explicit in the canonical field.
        payload["estimated_deadline_seconds"] = self.admission_budget_seconds
        return payload


def build_matrix_workload_plan(
    *,
    candidate_count: int,
    row_count: int,
    symbol_count: int,
    route: str,
    result_materialization: str,
    artifact_retention: int | str | None,
    explicit_timeout_seconds: int | None = None,
) -> MatrixWorkloadPlan:
    """Build a deterministic admission/deadline plan for one batch request."""

    counts = {
        "candidate_count": _nonnegative_int(candidate_count, "candidate_count"),
        "row_count": _nonnegative_int(row_count, "row_count"),
        "symbol_count": _nonnegative_int(symbol_count, "symbol_count"),
    }
    if counts["candidate_count"] < 1:
        raise WorkloadPlanError(
            "invalid_workload",
            "candidate_count must be at least 1",
            context=counts,
        )
    if counts["symbol_count"] < 1:
        raise WorkloadPlanError(
            "invalid_workload",
            "symbol_count must be at least 1",
            context=counts,
        )
    route_value = str(route or "").strip()
    if not route_value:
        raise WorkloadPlanError(
            "invalid_workload", "route must not be empty", context=counts
        )
    if result_materialization not in {"full", "summary_only"}:
        raise WorkloadPlanError(
            "invalid_workload",
            "result_materialization must be full or summary_only",
            context={**counts, "route": route_value},
        )

    retention = _normalize_retention(artifact_retention, counts["candidate_count"])
    candidate_row_work = (
        counts["candidate_count"] * counts["row_count"] * counts["symbol_count"]
    )
    retained_count = counts["candidate_count"] if retention == "all" else int(retention)
    artifact_budget_per_candidate = (
        FULL_ARTIFACT_ADMISSION_BUDGET_SECONDS_PER_RETAINED_CANDIDATE
        if result_materialization == "full"
        else SUMMARY_ARTIFACT_ADMISSION_BUDGET_SECONDS_PER_RETAINED_CANDIDATE
    )
    admission_budget = BASE_ADMISSION_BUDGET_SECONDS + (
        candidate_row_work / ADMISSION_CANDIDATE_ROW_WORK_UNITS_PER_BUDGET_SECOND
    )
    admission_budget += retained_count * artifact_budget_per_candidate
    admission_budget_seconds = _round_up_seconds(
        max(MIN_EFFECTIVE_DEADLINE_SECONDS, admission_budget)
    )
    chunk_work_limit = (
        FULL_CHUNK_CANDIDATE_ROW_WORK
        if result_materialization == "full"
        else SUMMARY_CHUNK_CANDIDATE_ROW_WORK
    )
    per_candidate_work = max(1, counts["row_count"] * counts["symbol_count"])
    recommended_chunk_size = max(
        1,
        min(
            counts["candidate_count"],
            chunk_work_limit // per_candidate_work,
        ),
    )

    policy = _policy_snapshot()
    context = {
        **counts,
        "route": route_value,
        "result_materialization": result_materialization,
        "artifact_retention": retention,
        "estimated_candidate_row_work": candidate_row_work,
        "admission_budget_seconds": admission_budget_seconds,
        "policy": policy,
    }
    if admission_budget_seconds > MAX_EFFECTIVE_DEADLINE_SECONDS:
        raise WorkloadPlanError(
            "capacity_rejected",
            "workload exceeds the configured capacity deadline; chunk or queue it",
            context={**context, "capacity_decision": "reject_before_start"},
        )

    if explicit_timeout_seconds is None:
        effective_deadline = admission_budget_seconds
        timeout_source = "workload_admission_policy"
    else:
        explicit_timeout = _positive_int(
            explicit_timeout_seconds, "explicit_timeout_seconds"
        )
        if explicit_timeout > MAX_EFFECTIVE_DEADLINE_SECONDS:
            raise WorkloadPlanError(
                "deadline_override_exceeded",
                "explicit timeout exceeds the policy upper bound",
                context={
                    **context,
                    "explicit_timeout_seconds": explicit_timeout,
                    "capacity_decision": "reject_before_start",
                },
            )
        if explicit_timeout < admission_budget_seconds:
            raise WorkloadPlanError(
                "capacity_rejected",
                "explicit timeout is below the admission budget and acts as an upper bound",
                context={
                    **context,
                    "explicit_timeout_seconds": explicit_timeout,
                    "capacity_decision": "reject_before_start",
                },
            )
        effective_deadline = explicit_timeout
        timeout_source = "explicit_override"

    return MatrixWorkloadPlan(
        schema_version=WORKLOAD_PLAN_SCHEMA_VERSION,
        candidate_count=counts["candidate_count"],
        row_count=counts["row_count"],
        symbol_count=counts["symbol_count"],
        route=route_value,
        result_materialization=result_materialization,
        artifact_retention=retention,
        estimated_candidate_row_work=candidate_row_work,
        recommended_chunk_size=recommended_chunk_size,
        chunk_recommendation_status=CHUNK_RECOMMENDATION_STATUS,
        admission_budget_seconds=admission_budget_seconds,
        effective_deadline_seconds=effective_deadline,
        capacity_decision="run",
        timeout_source=timeout_source,
        policy=policy,
    )


def resolve_workload_timeout_seconds(
    workload_plan: Mapping[str, Any] | None,
    explicit_timeout_seconds: int | None,
) -> int:
    """Resolve a client deadline while preserving explicit caller compatibility."""

    plan_timeout = None
    if workload_plan is not None:
        try:
            plan_timeout = _positive_int(
                workload_plan.get("effective_deadline_seconds"),
                "workload_plan.effective_deadline_seconds",
            )
        except (TypeError, ValueError):
            raise WorkloadPlanError(
                "invalid_workload_plan",
                "workload plan has no valid effective deadline",
                context=dict(workload_plan),
            ) from None
    if explicit_timeout_seconds is None:
        if plan_timeout is None:
            raise WorkloadPlanError(
                "missing_deadline",
                "batch execution requires an explicit timeout or workload plan",
                context={},
            )
        return plan_timeout
    explicit = _positive_int(explicit_timeout_seconds, "timeout")
    if plan_timeout is None:
        return explicit
    return min(explicit, int(plan_timeout))


def _policy_snapshot() -> dict[str, Any]:
    return {
        "policy_version": WORKLOAD_POLICY_VERSION,
        "provenance": dict(WORKLOAD_POLICY_PROVENANCE),
        "min_effective_deadline_seconds": MIN_EFFECTIVE_DEADLINE_SECONDS,
        "max_effective_deadline_seconds": MAX_EFFECTIVE_DEADLINE_SECONDS,
        "base_admission_budget_seconds": BASE_ADMISSION_BUDGET_SECONDS,
        "admission_candidate_row_work_units_per_budget_second": (
            ADMISSION_CANDIDATE_ROW_WORK_UNITS_PER_BUDGET_SECOND
        ),
        "full_artifact_admission_budget_seconds_per_retained_candidate": (
            FULL_ARTIFACT_ADMISSION_BUDGET_SECONDS_PER_RETAINED_CANDIDATE
        ),
        "summary_artifact_admission_budget_seconds_per_retained_candidate": (
            SUMMARY_ARTIFACT_ADMISSION_BUDGET_SECONDS_PER_RETAINED_CANDIDATE
        ),
        "full_chunk_candidate_row_work": FULL_CHUNK_CANDIDATE_ROW_WORK,
        "summary_chunk_candidate_row_work": SUMMARY_CHUNK_CANDIDATE_ROW_WORK,
        "recommended_chunk_size_status": CHUNK_RECOMMENDATION_STATUS,
    }


def _normalize_retention(value: int | str | None, candidate_count: int) -> int | str:
    if value is None:
        return "all"
    if isinstance(value, str):
        if value.strip().lower() == "all":
            return "all"
        raise WorkloadPlanError(
            "invalid_workload",
            "artifact_retention must be an integer or 'all'",
            context={"artifact_retention": value},
        )
    if isinstance(value, bool):
        raise WorkloadPlanError(
            "invalid_workload",
            "artifact_retention must be an integer or 'all'",
            context={"artifact_retention": value},
        )
    retention = _nonnegative_int(value, "artifact_retention")
    if retention > candidate_count:
        return candidate_count
    return retention


def _nonnegative_int(value: Any, field: str) -> int:
    try:
        integer = int(value)
    except (TypeError, ValueError):
        raise WorkloadPlanError(
            "invalid_workload",
            f"{field} must be a nonnegative integer",
            context={field: value},
        ) from None
    if integer < 0 or isinstance(value, bool):
        raise WorkloadPlanError(
            "invalid_workload",
            f"{field} must be a nonnegative integer",
            context={field: value},
        )
    return integer


def _positive_int(value: Any, field: str) -> int:
    integer = _nonnegative_int(value, field)
    if integer < 1:
        raise ValueError(f"{field} must be a positive integer")
    return integer


def _round_up_seconds(value: float) -> int:
    return int(math.ceil(value / DEADLINE_ROUNDING_SECONDS) * DEADLINE_ROUNDING_SECONDS)
