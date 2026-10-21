'''Descriptor for the faithful phase1a timeout workload.

This module defines the workload shape and the supported two-symbol route.
It does not start Rust, create a sealed bundle, or claim an actual run.
'''

from __future__ import annotations


PHASE1A_FAITHFUL_WORKLOAD_PACKET = {
    'schema_version': 'resume_a_phase1a_faithful_workload_packet.v1',
    'status': 'planned_not_executed',
    'workload_fidelity': {
        'workload_shape_faithful': True,
        'strategy_semantics_faithful': False,
        'original_config_used': False,
        'source_data_claim': False,
        'note': (
            'Matches the recorded phase1a candidate/row/symbol/retention shape; '
            'it is not a claim about the original private strategy or data.'
        ),
    },
    'workload': {
        'candidate_count': 112,
        'row_count': 4103,
        'row_definition': 'session rows per symbol grid',
        'symbol_count': 2,
        'symbols': ['phase1a_asset_a', 'phase1a_asset_b'],
        'route': 'parameter_matrix',
        'result_materialization': 'full',
        'artifact_retention': 112,
        'explicit_timeout_seconds': 300,
    },
    'supported_route': {
        'allocation_method': 'equal_weight',
        'batch_shape_requirement': 'one complete grouped Rust batch',
        'caller_chunking_allowed': False,
        'caller_single_fallback_allowed': False,
        'unsupported_response_action': 'typed unsupported result; no fallback',
        'candidate_order': 'preserve request order and candidate identity',
    },
    'pipeline': [
        {
            'stage': 'formal_sealed_producer',
            'entrypoint': (
                'tests.support.market_data_v3_fixtures.'
                'seal_execution_only_v3_bundle'
            ),
            'contract': 'market_data_bundle.v3 execution-only sealed bundle',
        },
        {
            'stage': 'independent_replay',
            'entrypoint': (
                'dataloader.market_data_bundle.'
                'validate_market_data_bundle_v3_replay'
            ),
            'contract': 'Rust v3 replay of the sealed manifest and parquet rows',
        },
        {
            'stage': 'single_rust_batch',
            'entrypoint': (
                'runtime_transport.engine_service_client.'
                'EngineServiceClient.execute_engine_request_batch'
            ),
            'contract': (
                '112 requests in one complete batch; timeout=None with '
                'idle heartbeat enforcement'
            ),
        },
        {
            'stage': 'accounting_and_artifacts',
            'entrypoint': (
                'backtester.UnifiedBacktestRunner_backtester.'
                'UnifiedBacktestRunnerBacktester'
            ),
            'contract': (
                'Rust result validation, accounting materialization, full '
                'candidate artifact retention and identity checks'
            ),
        },
    ],
    'timeout_oracle': {
        'capacity_decision': 'run',
        'admission_budget_seconds': 510,
        'effective_deadline_seconds': None,
        'timeout_source': 'informational_estimate',
        'estimate_only': True,
        'client_wall_clock_timeout': None,
        'idle_heartbeat_timeout': 'required',
        'healthy_work_is_not_killed_at_300_seconds': True,
        'no_artificial_sleep': True,
    },
    'required_evidence': [
        'sealed bundle manifest identity and content hash',
        'independent replay status and sealed identity',
        'one batch request envelope with all 112 candidate request hashes',
        'loaded binary identity and source/build receipt',
        'heartbeat progress and honest elapsed duration',
        '112 candidate result identities and full artifact locators',
        'accounting validation and final artifact manifest',
    ],
}


def build_phase1a_candidate_descriptors() -> list[dict]:
    return [
        {
            'candidate_index': index,
            'candidate_id': (
                'resume_a_phase1a_faithful:parameter_matrix:'
                f'candidate_{index:03d}'
            ),
            'resolved_params': {'candidate_slot': index},
        }
        for index in range(112)
    ]


def build_phase1a_workload_plan_inputs() -> dict:
    workload = PHASE1A_FAITHFUL_WORKLOAD_PACKET['workload']
    return {
        'candidate_count': workload['candidate_count'],
        'row_count': workload['row_count'],
        'symbol_count': workload['symbol_count'],
        'route': workload['route'],
        'result_materialization': workload['result_materialization'],
        'artifact_retention': workload['artifact_retention'],
        'explicit_timeout_seconds': workload['explicit_timeout_seconds'],
    }
