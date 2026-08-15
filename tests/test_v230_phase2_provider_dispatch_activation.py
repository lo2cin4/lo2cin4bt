"""PHASE 2.9B RED: target connector identities must be executable before activation."""

from __future__ import annotations

from pathlib import Path

from runtime_transport import rust_core_bridge as rust_bridge
from runtime_transport import EngineServiceError


REPO_ROOT = Path(__file__).resolve().parents[1]
TARGET_PATH = (
    REPO_ROOT
    / "backtester"
    / "contracts"
    / "runtime"
    / "examples"
    / "provider-connector-authority-v1.example.json"
)


def test_target_rust_provider_operations_are_registered_in_engine_service() -> None:
    engine_service = (
        REPO_ROOT / "rust" / "lo2cin4bt_core" / "src" / "engine_service.rs"
    ).read_text(encoding="utf-8")
    enum_source = engine_service.split("pub enum EngineOperation", 1)[1].split("}", 1)[
        0
    ]
    expected = {"BinanceMarketDataIngress", "CoinbaseMarketDataIngress"}
    assert expected <= set(
        line.strip().rstrip(",")
        for line in enum_source.splitlines()
        if line.strip() and not line.strip().startswith("#")
    )


def test_native_provider_bridge_functions_are_exposed() -> None:
    assert callable(rust_bridge.run_binance_market_data_ingress_via_cli)
    assert callable(rust_bridge.run_coinbase_market_data_ingress_via_cli)


def test_native_provider_service_rejects_incomplete_request_before_network_io() -> None:
    payload = {
        "schema_version": "binance_market_data_ingress_request.v1",
        "provider_id": "binance",
        "connector_id": "binance_rust_v1",
        "cancellation": {"token_id": "token", "checkpoint": "between_batches"},
    }
    try:
        rust_bridge.run_binance_market_data_ingress_via_cli(payload, timeout=20)
    except EngineServiceError as exc:
        assert exc.code == "operation_failed"
        assert "symbol is required" in exc.message
    else:
        raise AssertionError(
            "incomplete native provider request unexpectedly succeeded"
        )


def test_target_xlsx_request_selects_canonical_ohlcv_contract() -> None:
    from dataloader.market_data_loader import MultiAssetMarketDataLoader

    request = MultiAssetMarketDataLoader._python_provider_ingress_request(
        {
            "provider": "xlsx",
            "symbols": ["QQQ"],
            "start_date": "2024-01-01T00:00:00Z",
            "end_date": "2024-01-04T00:00:00Z",
            "execution_stream": {
                "stream_id": "execution_1d",
                "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
            },
            "session_model": {"calendar_id": "XNYS", "timezone": "America/New_York"},
            "provider_options": {"path": "prices.xlsx", "sheet": "prices"},
        },
        provider="xlsx",
        connector_id="xlsx_python_v1",
    )

    assert request["execution_contract"] == "canonical_ohlcv_v1"


def test_binance_provider_descriptor_uses_certified_rust_route_without_python_module(
    tmp_path, monkeypatch
) -> None:
    """Regression: active Binance dispatch must not import a retired Python connector."""

    from dataloader.market_data_loader import MultiAssetMarketDataLoader

    loader = MultiAssetMarketDataLoader.__new__(MultiAssetMarketDataLoader)
    loader.repo_root = tmp_path
    observed: dict[str, object] = {}

    def fake_binance(payload, *, timeout):
        observed.update(payload)
        output = Path(payload["output_path"])
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(b"rust-native-parquet")
        return {
            "provider_id": "binance",
            "connector_id": "binance_rust_v1",
            "ingress_path": str(output),
            "logical_rows_hash": "a" * 64,
            "source_hash": "b" * 64,
            "session_windows": [
                {
                    "session_label": "2026-06-01",
                    "open_timestamp": "2026-06-01T00:00:00Z",
                    "close_timestamp": "2026-06-02T00:00:00Z",
                }
            ],
        }

    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_binance_market_data_ingress_via_cli",
        fake_binance,
    )
    request = loader._python_provider_ingress_request(
        {
            "provider": "binance",
            "symbols": ["BTCUSDT"],
            "start_date": "2026-06-01T00:00:00Z",
            "end_date": "2026-06-02T00:00:00Z",
            "start_policy": "common_available",
            "execution_stream": {
                "stream_id": "execution_1m",
                "bar_spec": {"aggregation": "time", "step": 1, "unit": "minute"},
            },
            "session_model": {"calendar_id": "CRYPTO_24_7", "timezone": "UTC"},
        },
        provider="binance",
        connector_id="binance_rust_v1",
    )

    descriptor = loader._collect_v3_provider_descriptor(
        request=request,
        provider="binance",
        feature_spec=None,
        observer=__import__(
            "dataloader.atomic_ingress_handoff",
            fromlist=["IngressHandoffMetadataBudget"],
        ).IngressHandoffMetadataBudget(
            max_rows=8192, max_encoded_bytes=64 * 1024 * 1024
        ),
        owned_roots=[],
        cancellation_check=lambda: False,
    )

    assert observed["schema_version"] == "binance_market_data_ingress_request.v1"
    assert observed["interval"] == "1m"
    assert observed["symbols"] == ["BTCUSDT"]
    assert descriptor["connector_id"] == "binance_rust_v1"


def test_coinbase_native_payload_uses_product_ids_and_granularity() -> None:
    from dataloader.market_data_loader import MultiAssetMarketDataLoader

    payload = MultiAssetMarketDataLoader._native_provider_ingress_payload(
        {
            "connector_id": "coinbase_rust_v1",
            "canonical_source_id": "execution_1m",
            "symbols": ["BTC-USD"],
            "window": {
                "start": "2026-06-01T00:00:00Z",
                "end_exclusive": "2026-06-02T00:00:00Z",
            },
            "bar_spec": {"step": 1, "unit": "minute"},
            "cancellation_token_id": "coinbase-test",
        },
        provider="coinbase",
        output_root=Path("C:/Windows/Temp/v230-coinbase-test"),
    )

    assert payload["schema_version"] == "coinbase_market_data_ingress_request.v1"
    assert payload["product_ids"] == ["BTC-USD"]
    assert payload["granularity_seconds"] == 60
