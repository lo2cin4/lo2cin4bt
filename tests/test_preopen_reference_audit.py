import json
from copy import deepcopy

import pytest

from app.api.candidate_detail_contract import CandidateDetailContractError, CandidateDetailContractService as Service


def test_preopen_audit_shared_rows_reconcile_source_and_fill():
    candidate = "strategy:single_backtest:fixed"
    audit = {"schema_version": "preopen_reference_action_audit.v1",
        "contract_id": "lo2cin4bt.preopen_reference_action_audit.v1", "candidate_id": candidate,
        "request_hash": "request", "source_content_hash": "source", "actions": [{
            "destination_session": "2024-04-01", "execution_open": "2024-04-01T13:30:00Z",
            "execution_event_timestamp": "2024-04-01T20:00:00Z", "action": "enter", "fill_ids": ["fill-1"],
            "reference_mappings": [{"feature_id": "source", "destination_session": "2024-04-01",
                "source_row_id": "prior", "source_event_timestamp": "2024-03-28T20:00:00Z",
                "source_available_timestamp": "2024-04-01T12:00:00Z", "order_cutoff_timestamp": "2024-04-01T13:29:00Z",
                "destination_open_timestamp": "2024-04-01T13:30:00Z"}]}]}
    rows = [{"Section": key, "Payload": json.dumps(value)} for key, value in audit.items()]
    decoded = Service._shared_audit(rows, candidate)
    validation = {"checks": [{"check_id": "preopen_reference_action_audit", "status": "passed"}]}
    tables = {"rebalance_trades": [{"Order_id": "fill-1"}]}
    Service._validate_preopen_reference_audit(decoded, candidate, {"request_hash": "request"}, validation, tables)
    for mode in ("late", "wrong_fill", "wrong_candidate"):
        bad = deepcopy(decoded)
        if mode == "late":
            bad["actions"][0]["reference_mappings"][0]["source_available_timestamp"] = "2024-04-01T13:30:00Z"
        elif mode == "wrong_fill":
            bad["actions"][0]["fill_ids"] = ["wrong"]
        else:
            bad["candidate_id"] = "other"
        with pytest.raises(CandidateDetailContractError):
            Service._validate_preopen_reference_audit(bad, candidate, {"request_hash": "request"}, validation, tables)
