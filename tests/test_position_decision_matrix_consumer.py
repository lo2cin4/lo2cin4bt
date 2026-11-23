import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_contracts.candidate_detail_locator import CandidateDetailLocatorError
from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT


class PositionDecisionConsumerTest(unittest.TestCase):
    def test_next_open_shape_reaches_existing_artifact_validation(self):
        runner = UnifiedBacktestRunnerBacktester()
        variants = [{'candidate_id': 'candidate-a'}, {'candidate_id': 'candidate-b'}]
        requests = [{'request_id': 'a', 'request_hash': 'a' * 64}, {'request_id': 'b', 'request_hash': 'b' * 64}]
        request = {'workflow': {'workflow_id': 'parameter_matrix'},
                   'strategy': {'decision_plan': {'allocation': {'method': 'position_state'}, 'signals': {'position_decision': {'kind': 'long_short_flat'}}}},
                   'data_requirements': {'symbols': ['BTCUSDT']},
                   'simulation': {'fill_model': {'cost': {'transaction_cost': 0.001, 'slippage': 0.0005}}}}
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bundle = SimpleNamespace(read_manifest=lambda: {}, manifest_path=root / 'manifest.json')
            response = {'execution_mode': 'grouped', 'shape': 'position_decision_next_open',
                        'result': {'results': [{'candidate_id': 'candidate-a'}, {'candidate_id': 'candidate-b'}],
                                   'artifact_bundle': {'schema_version': 'rust_portfolio_result_bundle.v1',
                                                       'artifact_type': 'rust_single_asset_signal_matrix_bundle',
                                                       'locator_path': str(root / 'missing-locator.json')}}}
            args = dict(variants=variants, market_data_bundle=bundle, engine_request=request,
                        cache_dir=root, export_config={'output_dir': str(root)},
                        run_id_base='20261116_123456789abc', workload_plan={'policy': {}})
            with patch.object(runner, '_resolved_engine_requests_for_variants', return_value=requests), \
                 patch.object(_ENGINE_SERVICE_CLIENT, 'execute_engine_request_batch', return_value=response):
                with patch.object(runner, '_validate_summary_only_artifact_bundle', side_effect=RuntimeError('artifact validator reached')) as validate:
                    with self.assertRaisesRegex(RuntimeError, 'artifact validator reached'):
                        runner._try_run_grouped_engine_request_batch(**args)
                    self.assertEqual(len(validate.call_args.kwargs['descriptors']), 2)
                with patch.object(runner, '_validate_summary_only_artifact_bundle'), \
                     patch('backtester.UnifiedBacktestRunner_backtester.load_validated_shared_locator', side_effect=RuntimeError('locator validation reached')):
                    with self.assertRaisesRegex(RuntimeError, 'locator validation reached'):
                        runner._try_run_grouped_engine_request_batch(**args)
                with patch('backtester.UnifiedBacktestRunner_backtester.validate_artifact_run_identity'):
                    with self.assertRaises(CandidateDetailLocatorError):
                        runner._try_run_grouped_engine_request_batch(**args)


if __name__ == '__main__':
    unittest.main()
