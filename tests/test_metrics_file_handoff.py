import hashlib
import json
from pathlib import Path

import pandas as pd
import pytest

from metricstracker import MetricsArtifactWriter_metricstracker as writer
from tests.test_metrics_time_contract_preflight import _bar_time


@pytest.mark.parametrize("tamper", [None, "path", "hash", "rows", "candidate_count"])
def test_native_file_handoff_validates_outputs_without_row_json(tmp_path, monkeypatch, tamper):
    portfolio = tmp_path / "portfolio"
    portfolio.mkdir()
    source = portfolio / "equity.parquet"
    frame = pd.DataFrame({"Time": ["2026-06-30T10:00:00Z", "2026-06-30T10:01:00Z"], "Session_label": ["2026-06-30"] * 2, "Backtest_id": ["btc:single_backtest:fixed"] * 2, "Equity_value": [100., 101.]})
    frame.to_parquet(source, index=False)
    monkeypatch.setattr(writer, "run_metrics_parquet_preflight_via_cli", lambda *args, **kwargs: {"status": "compatible", "source_rows": 2})
    def legacy(*args, **kwargs):
        raise AssertionError("large row JSON route must not be used")
    monkeypatch.setattr(writer, "run_metrics_parquet_via_cli", legacy, raising=False)
    def digest(path):
        return "sha256:" + hashlib.sha256(Path(path).read_bytes()).hexdigest()
    def native(payload, *, timeout):
        assert timeout == 60
        assert payload["metrics"]["parquet_path"] == str(source.resolve())
        output = tmp_path / "metricstracker"
        output.mkdir()
        parquet = output / payload["parquet_filename"]
        metadata = output / payload["metadata_filename"]
        frame.to_parquet(parquet, index=False)
        metadata.write_text(json.dumps([{"Backtest_id": "btc:single_backtest:fixed"}]))
        result = dict(schema_version="metrics_files.v1", source_path=str(source), source_hash=digest(source), parquet_path=str(parquet), metadata_path=str(metadata), parquet_hash=digest(parquet), metadata_hash=digest(metadata), source_rows=2, candidate_count=1)
        if tamper == "path":
            result["parquet_path"] = str(source)
        if tamper == "hash":
            result["parquet_hash"] = "sha256:" + "0" * 64
        if tamper == "rows":
            result["source_rows"] = 3
        if tamper == "candidate_count":
            result["candidate_count"] = 2
        return result
    monkeypatch.setattr(writer, "run_metrics_parquet_files_via_cli", native, raising=False)
    if tamper:
        with pytest.raises(ValueError, match="metrics file"):
            writer.export_metrics_artifacts(str(source), time_unit=365, risk_free_rate=0.04, time_contract_source=_bar_time())
    else:
        result = writer.export_metrics_artifacts(str(source), time_unit=365, risk_free_rate=0.04, time_contract_source=_bar_time())
        pd.testing.assert_frame_equal(pd.read_parquet(result["parquet_path"]), frame)
