import json
from unittest.mock import patch

import pytest

from app.runtime.registry import AppRegistry
from app.api.metrics_contract_payload import MetricsContractPayloadService


def test_unvalidated_legacy_index_rejected_before_config_or_curve_loading(tmp_path):
    registry = AppRegistry(tmp_path)
    paths = registry.build_run_paths("legacy_run")
    paths["chart_payload_dir"].mkdir(parents=True, exist_ok=True)
    paths["snapshot_dir"].mkdir(parents=True, exist_ok=True)
    (paths["snapshot_dir"] / "strategy_run.json").write_text(json.dumps({"schema_version":"strategy_run","platform":{}}))
    (paths["chart_payload_dir"] / "asset_curve_compare.json").write_text(json.dumps({"schema_version":"plot_bundle_index.v1","contract_id":"lo2cin4bt.plot_bundle_index.v1","run_id":"legacy_run","payload":{"artifact_source_refs":[],"source_hashes":[]},"series":[]}))
    service = MetricsContractPayloadService(registry)
    with patch("app.api.metrics_contract_payload.normalize_strategy_run_config", return_value={}) as normalize, patch.object(service.shared_series,"iter_verified_plot_series",return_value=iter([])) as curves:
        with pytest.raises(ValueError, match="matching validated canonical"):
            service.ensure("legacy_run")
        normalize.assert_not_called()
        curves.assert_not_called()
