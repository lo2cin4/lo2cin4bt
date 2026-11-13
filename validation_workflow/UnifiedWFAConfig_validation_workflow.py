"""Admission and identity for the unified WFA route only."""

OBJECTIVES = {
    'sharpe': ('sharpe', 'Sharpe'),
    'calmar': ('calmar', 'Calmar'),
    'total_return': ('total_return', 'Total Return'),
}
UNSUPPORTED_GATES = ('max_drawdown_floor', 'min_profit_factor', 'min_win_rate', 'min_trade_count')


def objective_identity(value):
    key = str(value).strip().lower()
    if key not in OBJECTIVES:
        raise ValueError(f'unsupported unified WFA objective: {value}')
    return OBJECTIVES[key]


def validate_unified_wfa_config(config):
    acceptance = config.get('acceptance')
    acceptance = acceptance if isinstance(acceptance, dict) else {}
    blocked = [name for name in UNSUPPORTED_GATES if acceptance.get(name) is not None]
    if blocked:
        raise ValueError('unified WFA does not support acceptance gates: ' + ', '.join(blocked))
    optimizer = config.get('optimizer')
    optimizer = optimizer if isinstance(optimizer, dict) else {}
    objectives = optimizer.get('objectives', config.get('objectives', ['sharpe']))
    if isinstance(objectives, str):
        objectives = [objectives]
    if not isinstance(objectives, list) or not objectives:
        raise ValueError('unified WFA objectives must be a non-empty list or string')
    result = [str(item).strip().lower() for item in objectives]
    for item in result:
        objective_identity(item)
    return result
