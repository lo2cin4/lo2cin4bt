"""Display saved execution intent; never compute account or result values."""
from typing import Any


def position_decision_labels(signals: Any) -> dict[str, str]:
    decision = signals.get('position_decision') if isinstance(signals, dict) else None
    if not isinstance(decision, dict):
        return {}
    field = str(decision['field'])
    meanings = {'no_action': 'keep current position', 'flat': 'flat',
                'long': 'long', 'short': 'short'}
    entry = f"{field} > 0: {meanings[decision['positive']]}; {field} < 0: {meanings[decision['negative']]}"
    exit_rule = f"{field} = 0: {meanings[decision['zero']]}; missing: {meanings[decision['missing']]}"
    policy = decision.get('same_target_policy', 'reapply_target')
    exit_rule += ('; hold current filled position until target changes'
                  if policy == 'hold_until_change' else '; reapply target at each decision')
    return {'entry_rule': entry, 'exit_rule': exit_rule}


def perpetual_execution_labels(config: dict[str, Any]) -> dict[str, str]:
    model = config.get('simulation', {}).get('perpetual_execution_config')
    if not isinstance(model, dict):
        return {}
    cost = model['cost']
    fee = cost['fee']
    return {
        'execution_label': ('first open strictly after decision availability; IOC market'
                            if model['open_eligibility'] == 'first_strictly_later_open'
                            else str(model['open_eligibility'])),
        'cost_label': (f"fee {fee['notional_bps']} bps; fixed fee {fee['fixed_fee']} money atoms; "
                       f"slippage {cost['slippage']['bps']} bps; funding from recorded events"),
    }
