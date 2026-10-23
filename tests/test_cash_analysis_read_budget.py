import json
from unittest.mock import patch

import pytest

from app.api.cash_analysis_contract import CashAnalysisContract


def test_financial_evidence_binds_fill_and_split_order(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    fill = dict(fill_id='f', event_id='f', instrument='A', order_id='o', event_time_ns='10',
                sequence_decimal='1', side='Buy', price_atoms='10', quantity_atoms='2', fee_atoms='0')
    def row(order, event, kind, payload):
        native = dict(schema='cash_financial_event.v1', scope_key='scope', domain_key='scope:event:'+event,
                      event_id=event, event_kind=kind, fill_id=event if kind == 'fill' else None,
                      instrument='A', effective_time_decimal=str(order*10), sequence_decimal=str(order), **payload)
        return dict(stable_event_id=event, event_order=order, fill_id=native['fill_id'], event_kind=kind,
                    effective_time_decimal=native['effective_time_decimal'], sequence_decimal=str(order), canonical_payload=json.dumps(native))
    rows = [row(1, 'f', 'fill', dict(order_id='o', side='Buy', price_decimal='10', quantity_decimal='2', fee_decimal='0')),
            row(2, 's', 'corporate_action', dict(corporate_action=dict(kind='split', source_action_id='s', source_row_id='raw',
                eligible_quantity_atoms='2', split_numerator=1, split_denominator=2)))]
    path = tmp_path / 'financial.parquet'
    pq.write_table(pa.Table.from_pylist(rows), path)
    contract = CashAnalysisContract(None)
    splits = contract.financial_evidence(path, [fill])
    assert fill['financial_order'] == 1
    assert splits[0]['financial_order'] == 2
    assert splits[0]['eligible_quantity_atoms'] == '2'
    with pytest.raises(ValueError, match='financial fill'):
        contract.financial_evidence(path, [{**fill, 'quantity_atoms': '3'}])
    with pytest.raises(ValueError, match='financial fill'):
        contract.financial_evidence(path, [])


def test_formal_performance_accepts_larger_saved_report(tmp_path):
    path = tmp_path / "cash_performance.v1.json"
    payload = {"saved": "x" * (512 * 1024)}
    path.write_text(json.dumps(payload), encoding="utf-8")
    contract = CashAnalysisContract(None)
    assert contract.json(path, max_bytes=contract.MAX_INPUT_BYTES) == payload
    with pytest.raises(ValueError, match="metadata budget exceeded"):
        contract.json(path)


def test_formal_performance_limit_is_checked_before_read(tmp_path):
    path = tmp_path / "cash_performance.v1.json"
    contract = CashAnalysisContract(None)
    with patch("app.api.cash_analysis_contract.Path.stat") as stat, patch("app.api.cash_analysis_contract.read_text") as read:
        stat.return_value.st_size = contract.MAX_INPUT_BYTES + 1
        with pytest.raises(ValueError, match="input budget exceeded"):
            contract.json(path, max_bytes=contract.MAX_INPUT_BYTES)
        read.assert_not_called()
