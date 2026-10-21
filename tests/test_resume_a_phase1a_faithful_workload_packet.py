from __future__ import annotations

from runtime_transport.matrix_workload_planner import build_matrix_workload_plan
from tests.support.phase1a_faithful_workload_packet import (
    PHASE1A_FAITHFUL_WORKLOAD_PACKET,
    build_phase1a_candidate_descriptors,
    build_phase1a_workload_plan_inputs,
)


def test_phase1a_packet_preserves_recorded_full_workload_shape() -> None:
    workload = PHASE1A_FAITHFUL_WORKLOAD_PACKET['workload']
    assert workload['candidate_count'] == 112
    assert workload['row_count'] == 4103
    assert workload['symbol_count'] == 2
    assert workload['result_materialization'] == 'full'
    assert workload['artifact_retention'] == 112
    assert len(build_phase1a_candidate_descriptors()) == 112


def test_phase1a_packet_has_informational_timeout_and_single_batch_gate() -> None:
    plan = build_matrix_workload_plan(**build_phase1a_workload_plan_inputs())
    timeout = PHASE1A_FAITHFUL_WORKLOAD_PACKET['timeout_oracle']
    route = PHASE1A_FAITHFUL_WORKLOAD_PACKET['supported_route']

    assert plan.capacity_decision == timeout['capacity_decision'] == 'run'
    assert plan.admission_budget_seconds == timeout['admission_budget_seconds'] == 510
    assert plan.effective_deadline_seconds is None
    assert plan.timeout_source == timeout['timeout_source']
    assert plan.policy['estimate_only'] is True
    assert route['allocation_method'] == 'equal_weight'
    assert route['batch_shape_requirement'] == 'one complete grouped Rust batch'
    assert route['caller_chunking_allowed'] is False
    assert route['caller_single_fallback_allowed'] is False
    assert PHASE1A_FAITHFUL_WORKLOAD_PACKET['status'] == 'planned_not_executed'
