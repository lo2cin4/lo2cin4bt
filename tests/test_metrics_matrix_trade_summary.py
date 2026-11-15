import pytest
from app.api.payload_builders.parameter_matrix import _ParameterMatrixMixin
from app.runtime.result_package import ResultPackageError
from validation_workflow.HeatmapMatrixBuilder_validation_workflow import HeatmapMatrixBuilder


def summary(candidate='a', count=4, win=0.75, pf=2.0):
    return {'run_id':'run','candidate_id':candidate,'native_result_hash':'n','request_hash':'q','source_bundle_id':'bundle','source_content_hash':'source','trade':{'available':True,'statistics':{'completed_count':count,'profit_factor':pf,'profit_factor_reason':None},'cycle_metrics':{'sample_count':count,'population':'all_completed_native_cycles_excluding_open_cycles','completed_cycle_win_fraction':{'value':win,'unit':'fraction','denominator':count,'winning_count':3,'reason':None}}}}


def test_verified_trade_join_feeds_classifier_and_rejects_wrong_identity():
    row={'backtest_id':'a','trade_count':None,'win_rate':None,'profit_factor':None}
    native={'strategy_id':'a','request_hash':'q','source_bundle_id':'bundle','source_content_hash':'source','run_validation':{'result_validation':{'result_hash':'n'}}}
    obj=_ParameterMatrixMixin()
    joined=obj._join_verified_cash_trade_metrics('run',[row],{'a':native},lambda *_:summary())
    assert row['trade_count'] is None
    assert (joined[0]['trade_count'],joined[0]['win_rate'],joined[0]['profit_factor'])==(4,0.75,2.0)
    assert HeatmapMatrixBuilder()._classify_acceptance(joined[0],{'min_trade_count':99999})['pre_review_status']=='pre_review_fail'
    assert HeatmapMatrixBuilder()._classify_acceptance(joined[0],{'min_trade_count':3,'min_win_rate':0.5,'min_profit_factor':1})['pre_review_status']=='pre_review_pass'
    with pytest.raises(ResultPackageError):
        obj._join_verified_cash_trade_metrics('run',[row],{'a':native},lambda *_:summary('other'))

    unavailable=summary()
    unavailable['trade']={'available':False,'reason':'missing'}
    assert obj._join_verified_cash_trade_metrics('run',[row],{'a':native},lambda *_:unavailable)[0]['trade_count'] is None
    zero=summary(count=0,win=None,pf=None)
    zero['trade']['statistics']['profit_factor_reason']='no_loss'
    zero['trade']['cycle_metrics']['completed_cycle_win_fraction'].update(winning_count=0,reason='no_completed')
    item=obj._join_verified_cash_trade_metrics('run',[row],{'a':native},lambda *_:zero)[0]
    assert (item['trade_count'],item['win_rate'],item['profit_factor'])==(0,None,None)
    all_winning=summary(count=4,win=1.0,pf=None)
    all_winning['trade']['statistics']['profit_factor_reason']='no_loss'
    all_winning['trade']['cycle_metrics']['completed_cycle_win_fraction']['winning_count']=4
    assert obj._join_verified_cash_trade_metrics('run',[row],{'a':native},lambda *_:all_winning)[0]['profit_factor'] is None
    bad=summary()
    bad['trade']['cycle_metrics']['sample_count']=5
    with pytest.raises(ResultPackageError):
        obj._join_verified_cash_trade_metrics('run',[row],{'a':native},lambda *_:bad)
    with pytest.raises(ResultPackageError):
        obj._join_verified_cash_trade_metrics('run',[{**row,'trade_count':9}],{'a':native},lambda *_:summary())
    def must_not_read(*_): raise AssertionError('summary-only candidate has no retained details')
    item=obj._join_verified_cash_trade_metrics('run',[{**row,'result_materialization':'summary_only'}],{'a':native},must_not_read)[0]
    assert item['trade_count'] is None
