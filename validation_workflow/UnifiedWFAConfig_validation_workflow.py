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
    windowing = config.get('windowing')
    windowing = windowing if isinstance(windowing, dict) else {}
    mode = str(windowing.get('mode', 'rolling')).strip().lower()
    if mode not in {'rolling', 'anchored'}:
        raise ValueError(f'unsupported unified WFA windowing mode: {mode}')
    sizing = str(windowing.get('size_mode') or windowing.get('window_size_mode') or windowing.get('sizing') or '').strip().lower()
    size_aliases = {'fixed', 'manual', 'manual_size', 'input', 'number', 'numbers'}
    ratio_aliases = {'ratio', 'manual_ratio', 'ratios'}
    if sizing and sizing not in size_aliases | ratio_aliases | {'auto', 'adaptive'}:
        raise ValueError(f'unsupported unified WFA size mode: {sizing}')
    if sizing in size_aliases:
        try:
            valid = all(int(windowing.get(k)) > 0 for k in ('train_size', 'test_size'))
        except (TypeError, ValueError, OverflowError):
            valid = False
        if not valid:
            raise ValueError('manual_size requires positive train_size and test_size')
    if sizing in ratio_aliases:
        try:
            train, test = (float(windowing.get(k)) for k in ('train_ratio', 'test_ratio'))
            valid = 0 < train < 1 and 0 < test < 1 and train + test <= 1
        except (TypeError, ValueError, OverflowError):
            valid = False
        if not valid:
            raise ValueError('manual_ratio requires valid train_ratio and test_ratio')
    acceptance = config.get('acceptance')
    acceptance = acceptance if isinstance(acceptance, dict) else {}
    blocked = [name for name in UNSUPPORTED_GATES if acceptance.get(name) is not None]
    if blocked:
        raise ValueError('unified WFA does not support acceptance gates: ' + ', '.join(blocked))
    optimizer = config.get('optimizer')
    optimizer = optimizer if isinstance(optimizer, dict) else {}
    if str(optimizer.get('type', 'grid')).strip().lower() != 'grid':
        raise ValueError(f"unsupported unified WFA optimizer type: {optimizer.get('type')}")
    objectives = optimizer.get('objectives', config.get('objectives', ['sharpe']))
    if isinstance(objectives, str):
        objectives = [objectives]
    if not isinstance(objectives, list) or not objectives:
        raise ValueError('unified WFA objectives must be a non-empty list or string')
    result = [str(item).strip().lower() for item in objectives]
    for item in result:
        objective_identity(item)
    primary = optimizer.get('primary_objective')
    if primary is not None and str(primary).strip().lower() not in result:
        raise ValueError('unified WFA primary_objective must be in objectives')
    return result
