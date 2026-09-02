from __future__ import annotations

from pathlib import Path


def _request(*, provider: str, symbol: str, feature_id: str) -> dict:
    return {
        "connector_id": f"{provider}_rust_v1",
        "canonical_source_id": feature_id,
        "symbols": [symbol],
        "window": {
            "start": "2026-01-01T00:00:00Z",
            "end_exclusive": "2026-01-02T00:00:00Z",
        },
        "bar_spec": {"step": 1, "unit": "day"},
        "cancellation_token_id": f"{feature_id}-token",
        "stream_role": "reference",
        "feature_id": feature_id,
    }


def test_native_reference_payload_preserves_independent_stream_identity() -> None:
    from dataloader.market_data_loader import MultiAssetMarketDataLoader

    for provider, symbol, feature_id in (
        ("binance", "BTCUSDT", "benchmark_btcusdt_same_symbol"),
        ("binance", "ETHUSDT", "benchmark_ethusdt_different_symbol"),
        ("coinbase", "BTC-USD", "benchmark_btc_usd_same_symbol"),
        ("coinbase", "ETH-USD", "benchmark_eth_usd_different_symbol"),
    ):
        payload = MultiAssetMarketDataLoader._native_provider_ingress_payload(
            _request(provider=provider, symbol=symbol, feature_id=feature_id),
            provider=provider,
            output_root=Path("C:/Windows/Temp/lo2cin4bt-schema-mismatch-test"),
        )
        assert payload["stream_role"] == "reference"
        assert payload["feature_id"] == feature_id
        assert payload["reference"]["symbol"] == symbol
