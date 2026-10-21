"""Reject source confusion at public adaptation and strict raw file boundaries."""

import copy
import pytest
from runtime_contracts.provider_authority import MarketDataContractError
from dataloader.market_data_loader import (
    MultiAssetMarketDataLoader,
    IngressHandoffMetadataBudget,
)
from tests.test_v230_architecture_hardening import _file_execution_spec


@pytest.mark.parametrize("suffix", [".csv", ".parquet", ".xlsx"])
@pytest.mark.parametrize(
    "kind,provider",
    [
        ("external", "mismatch"),
        ("local_file", "mismatch"),
        ("provider_bars", "match"),
        ("unknown", "match"),
    ],
)
def test_public_file_adapter_preserves_rejection_and_original_identity(
    tmp_path, suffix, kind, provider
):
    spec = _file_execution_spec(tmp_path, suffix)
    spec["execution_stream"]["source"] = {
        "kind": kind,
        "provider_id": suffix[1:] if provider == "match" else "futu",
    }
    original = copy.deepcopy(spec)
    loader = MultiAssetMarketDataLoader(repo_root=tmp_path)
    with pytest.raises(MarketDataContractError) as caught:
        loader._collect_v3_atomic_ingress_handoff(
            spec=spec,
            output_root=tmp_path / "out",
            config_file_path=None,
            cancellation_check=lambda: False,
            progress_callback=None,
        )
    assert spec == original
    assert caught.value.code == "file_execution_source_identity_mismatch"
    assert not (tmp_path / "outputs").exists()


@pytest.mark.parametrize("suffix", [".csv", ".parquet", ".xlsx"])
def test_raw_connector_does_not_accept_public_external_kind(tmp_path, suffix):
    spec = _file_execution_spec(tmp_path, suffix)
    spec["execution_stream"]["source"]["kind"] = "external"
    loader = MultiAssetMarketDataLoader(repo_root=tmp_path)
    with pytest.raises(MarketDataContractError) as caught:
        loader._collect_v3_file_execution_descriptor(
            spec=spec,
            config_file_path=None,
            cancellation_check=lambda: False,
            observer=IngressHandoffMetadataBudget(
                max_rows=8192, max_encoded_bytes=67108864
            ),
            owned_roots=[],
        )
    assert caught.value.code == "file_execution_source_identity_mismatch"
    assert not (tmp_path / "outputs").exists()
