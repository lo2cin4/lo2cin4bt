import json
from unittest.mock import patch

import pytest

from app.api.cash_analysis_contract import CashAnalysisContract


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
