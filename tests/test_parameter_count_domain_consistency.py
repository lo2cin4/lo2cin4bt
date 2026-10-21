import pytest

from app.runtime.run_orchestration import _RunOrchestrationMixin
from backtester.StrategyRunConfig_backtester import parameter_domain_values


@pytest.mark.parametrize(
    "domain",
    [
        {"type": "range", "start": 2.0, "end": 5.0, "step": 0.1},
        {"type": "range", "start": 5.0, "end": 2.0, "step": -0.1},
        {"type": "range", "start": 1, "end": 20, "step": 1},
        {"type": "range", "start": 1, "end": 3, "step": 0},
        {"values": [2.5, 3.5]},
    ],
)
def test_progress_parameter_values_match_compiler(domain):
    assert _RunOrchestrationMixin._parameter_domain_values(domain) == parameter_domain_values(domain)


def test_decimal_threshold_and_integer_holding_count_is_620():
    config = {"parameter_domains": {
        "threshold": {"type": "range", "start": 2, "end": 5, "step": 0.1},
        "duration": {"type": "range", "start": 1, "end": 20, "step": 1},
    }}
    assert _RunOrchestrationMixin._parameter_candidate_count(config) == 620
