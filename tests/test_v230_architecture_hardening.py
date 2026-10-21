from __future__ import annotations

import ast
import hashlib
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from app.api import create_app
from app.server import parse_args
from dataloader.market_data_loader import (
    IngressHandoffMetadataBudget,
    MultiAssetMarketDataLoader,
)


def test_local_app_rejects_cross_origin_http_and_untrusted_hosts(
    tmp_path: Path,
) -> None:
    client = TestClient(create_app(tmp_path))

    cross_origin = client.get(
        "/api/app/health",
        headers={"Origin": "https://attacker.invalid"},
    )
    untrusted_host = client.get(
        "/api/app/health",
        headers={"Host": "attacker.invalid"},
    )

    assert cross_origin.status_code == 200
    assert "access-control-allow-origin" not in cross_origin.headers
    assert untrusted_host.status_code == 421
    assert untrusted_host.json()["error"]["code"] == "untrusted_host"


def test_local_app_rejects_cross_origin_websocket_before_accept(
    tmp_path: Path,
) -> None:
    app = create_app(tmp_path)
    app.state.app_service.scheduler.get_events_since = lambda *_args: []
    client = TestClient(app)

    with pytest.raises(WebSocketDisconnect) as error:
        with client.websocket_connect(
            "/api/app/batches/probe/stream",
            headers={"Origin": "https://attacker.invalid"},
        ):
            pass

    assert error.value.code == 1008


def test_local_app_has_browser_security_headers(tmp_path: Path) -> None:
    response = TestClient(create_app(tmp_path)).get("/api/app/health")

    policy = response.headers["content-security-policy"]
    assert "default-src 'self'" in policy
    assert "object-src 'none'" in policy
    assert "frame-ancestors 'none'" in policy
    assert response.headers["x-content-type-options"] == "nosniff"
    assert response.headers["x-frame-options"] == "DENY"
    assert response.headers["referrer-policy"] == "no-referrer"


def test_server_cli_is_loopback_only() -> None:
    assert parse_args(["--host", "localhost", "--no-browser"])[0] == "localhost"

    with pytest.raises(SystemExit):
        parse_args(["--host", "0.0.0.0", "--no-browser"])


def test_app_api_errors_have_a_stable_machine_readable_envelope(tmp_path: Path) -> None:
    response = TestClient(create_app(tmp_path)).post(
        "/api/app/batches",
        json={"module": "autorunner", "config_paths": []},
    )

    assert response.status_code == 400
    assert response.json()["error"] == {
        "code": "invalid_request",
        "message": "config_paths cannot be empty",
    }


def test_runtime_contract_and_transport_modules_are_neutral_one_way_boundaries() -> (
    None
):
    repo_root = Path(__file__).resolve().parents[1]
    retired = (
        repo_root / "backtester" / "EngineServiceClient_backtester.py",
        repo_root / "backtester" / "RustCoreBridge_backtester.py",
        repo_root / "backtester" / "timeframe_contracts.py",
        repo_root / "dataloader" / "provider_authority.py",
    )
    assert all(not path.exists() for path in retired)

    package_roots = {
        path.name
        for path in repo_root.iterdir()
        if path.is_dir() and (path / "__init__.py").is_file()
    }
    edges: dict[str, set[str]] = {}
    for path in repo_root.rglob("*.py"):
        if any(
            part in {"tests", ".venv", "target", "node_modules"} for part in path.parts
        ):
            continue
        source = path.relative_to(repo_root).parts[0]
        if source not in package_roots:
            continue
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
        targets = edges.setdefault(source, set())
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module:
                target = node.module.split(".", 1)[0]
                if target in package_roots and target != source:
                    targets.add(target)
            elif isinstance(node, ast.Import):
                for alias in node.names:
                    target = alias.name.split(".", 1)[0]
                    if target in package_roots and target != source:
                        targets.add(target)

    mutual = {
        tuple(sorted((source, target)))
        for source, targets in edges.items()
        for target in targets
        if source in edges.get(target, set())
    }
    assert mutual == set()
    assert edges.get("runtime_contracts", set()) == set()
    assert edges.get("runtime_transport", set()).isdisjoint(
        {"app", "autorunner", "backtester", "dataloader", "metricstracker"}
    )


def _file_execution_spec(tmp_path: Path, suffix: str) -> dict[str, Any]:
    spec: dict[str, Any] = {
        "bundle_schema_version": "market_data_bundle.v3",
        "provider": "file",
        "symbols": ["AAA"],
        "start_date": "2024-03-08T00:00:00Z",
        "end_date": "2024-03-12T00:00:00Z",
        "adjustment_policy": "raw",
        "execution_stream": {
            "stream_id": "execution_1d",
            "role": "execution",
            "source": {
                "kind": "local_file",
                "provider_id": suffix.removeprefix("."),
            },
            "session_scope": "regular",
            "row_key_kind": "session_label",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "alignment": "session_open",
                "partial_final_bar_policy": "omit",
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "availability_policy": "bar_close",
            },
        },
        "session_model": {
            "calendar_id": "XNYS",
            "timezone": "America/New_York",
            "session_scope": "regular",
        },
        "session_window_authority": {
            "calendar_id": "XNYS",
            "rules_version": "fixture-2024-v1",
            "logical_rows_hash": "a" * 64,
            "table_path": str(tmp_path / "sessions.parquet"),
        },
    }
    source = tmp_path / f"execution{suffix}"
    source.write_bytes(b"fixture")
    for field in ("open", "high", "low", "close", "volume"):
        spec[field] = {
            "path": str(source),
            "time_column": "Time",
            **({"sheet": "prices"} if suffix == ".xlsx" else {}),
        }
    return spec


@pytest.mark.parametrize(
    ("suffix", "provider_id", "connector_id"),
    [
        (".csv", "csv", "csv_rust_v1"),
        (".parquet", "parquet", "parquet_rust_v1"),
        (".xlsx", "xlsx", "xlsx_python_v1"),
    ],
)
def test_v3_atomic_handoff_collects_file_execution_as_raw_descriptor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    suffix: str,
    provider_id: str,
    connector_id: str,
) -> None:
    spec = _file_execution_spec(tmp_path, suffix)
    observed: list[dict[str, Any]] = []

    def result_for(
        request: dict[str, Any],
        output_root: Path | None = None,
    ) -> dict[str, Any]:
        observed.append(request)
        ingress_path = Path(
            request.get("ingress_path")
            or (Path(output_root or tmp_path) / "raw.parquet")
        )
        ingress_path.parent.mkdir(parents=True, exist_ok=True)
        ingress_path.write_bytes(b"sealed execution")
        digest = hashlib.sha256(ingress_path.read_bytes()).hexdigest()
        result: dict[str, Any] = {
            "provider_id": provider_id,
            "connector_id": connector_id,
            "ingress_path": str(ingress_path),
            "ingress_artifact_hash": digest,
            "source_identity": {
                "schema_version": "connector_source_identity.v1",
                "stream_role": "execution",
                "source_kind": "local_file",
                "canonical_source_id": "execution_1d",
                "provider_id": provider_id,
                "connector_id": connector_id,
            },
            "session_windows": [
                {
                    "session_label": "2024-03-08",
                    "open_timestamp": "2024-03-08T14:30:00Z",
                    "close_timestamp": "2024-03-08T21:00:00Z",
                },
                {
                    "session_label": "2024-03-11",
                    "open_timestamp": "2024-03-11T13:30:00Z",
                    "close_timestamp": "2024-03-11T20:00:00Z",
                }
            ],
            "calendar_rules_version": "fixture-2024-v1",
        }
        issued = request.get("ownership_capability")
        if isinstance(issued, dict):
            result["artifact"] = {
                "artifact_root": str(ingress_path.parent),
                "relative_path": ingress_path.name,
                "published_path": str(ingress_path),
                "content_hash": digest,
                "capability": {
                    **issued,
                    "schema_version": "loader_artifact_capability.v1",
                    "artifact_relative_path": ingress_path.name,
                    "expected_hash": digest,
                },
            }
        return result

    def fake_file_ingress(request: dict[str, Any], **_kwargs: Any) -> dict[str, Any]:
        return result_for(request)

    def fake_xlsx_ingress(
        request: dict[str, Any],
        *,
        output_root: Path,
        **_kwargs: Any,
    ) -> dict[str, Any]:
        return result_for(request, output_root)

    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_csv_market_data_ingress_via_cli",
        fake_file_ingress,
    )
    monkeypatch.setattr(
        "runtime_transport.rust_core_bridge.run_parquet_market_data_ingress_via_cli",
        fake_file_ingress,
    )
    monkeypatch.setattr(
        "dataloader.connectors.xlsx_connector.run_ingress",
        fake_xlsx_ingress,
    )
    loader = MultiAssetMarketDataLoader(repo_root=tmp_path)
    owned_roots: list[Path] = []

    descriptor = loader._collect_v3_file_execution_descriptor(  # noqa: SLF001
        spec=spec,
        config_file_path=None,
        cancellation_check=lambda: False,
        observer=IngressHandoffMetadataBudget(
            max_rows=8_192,
            max_encoded_bytes=64 * 1024 * 1024,
        ),
        owned_roots=owned_roots,
    )

    assert descriptor["provider_id"] == provider_id
    assert descriptor["connector_id"] == connector_id
    assert descriptor["source_identity"]["source_kind"] == "local_file"
    assert observed[0]["stream_role"] == "execution"
    assert (
        observed[0].get("canonical_source_id")
        or observed[0]["source_identity"]["source_id"]
    ) == "execution_1d"
