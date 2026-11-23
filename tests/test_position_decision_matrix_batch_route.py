import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT


class PositionDecisionMatrixRouteTest(unittest.TestCase):
    def test_one_asset_batch_reaches_rust_without_masking_rejection(self):
        runner = UnifiedBacktestRunnerBacktester()
        requests = [{'candidate': n} for n in range(100)]
        request = {
            'strategy': {'decision_plan': {'allocation': {'method': 'position_state'}, 'signals': {'position_decision': {'kind': 'long_short_flat'}}}},
            'data_requirements': {'symbols': ['BTCUSDT']},
            'simulation': {'fill_model': {'cost': {'transaction_cost': 0.001, 'slippage': 0.0005}}},
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bundle = SimpleNamespace(read_manifest=lambda: {}, manifest_path=root / 'manifest.json')
            args = dict(variants=[{} for _ in requests], market_data_bundle=bundle, engine_request=request,
                        cache_dir=root, export_config={'output_dir': str(root / 'output')},
                        run_id_base='20261116_123456789abc', workload_plan={'policy': {}})
            with patch.object(runner, '_resolved_engine_requests_for_variants', return_value=requests), \
                 patch.object(_ENGINE_SERVICE_CLIENT, 'execute_engine_request_batch', side_effect=RuntimeError('rust rejection remains visible')) as execute:
                with self.assertRaisesRegex(RuntimeError, 'rust rejection remains visible'):
                    runner._try_run_grouped_engine_request_batch(**args)
                self.assertEqual(execute.call_args.args[0], requests)
                request['data_requirements']['symbols'].append('ETHUSDT')
                self.assertIsNone(runner._try_run_grouped_engine_request_batch(**args))
                self.assertEqual(execute.call_count, 1)


if __name__ == '__main__':
    unittest.main()
