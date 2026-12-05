import base64
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.api.cash_financial_detail_contract import CashFinancialDetailError
from app.api.candidate_detail_contract import CandidateDetailContractError


def service():
    from app.api.perpetual_detail_contract import PerpetualDetailContractService

    return PerpetualDetailContractService(None)


@pytest.fixture
def lineage_reader(tmp_path):
    from app.runtime.result_package import ResultPackageStore
    from app.api.perpetual_detail_contract import PerpetualDetailContractService

    store = ResultPackageStore(tmp_path)
    payload = json.loads(
        (
            Path(__file__).resolve().parents[1]
            / "app/contracts/examples/data-lineage-manifest-v1.example.json"
        ).read_text(encoding="utf-8")
    )
    payload.update(run_id="lineage-run", lineage_status="partial", coverage_level="run")
    payload["audit"].update(row_count=43200, missing_ratio=0, audit_available=False)
    payload["input_sources"][0]["uri_or_path"] = "must-not-read/arbitrary-source.csv"
    path = tmp_path / "lineage.json"

    def publish(value=payload):
        path.write_text(json.dumps(value), encoding="utf-8")
        store.publish(
            run_id="lineage-run",
            workflow="single_backtest",
            candidates=[{"candidate_id": "candidate"}],
            artifacts=[
                dict(
                    path=path,
                    artifact_type="data_lineage_manifest_json",
                    schema_version="1.0",
                    row_count=1,
                )
            ]
            if value is not None
            else [],
        )

    publish()
    reader = PerpetualDetailContractService(
        SimpleNamespace(result_packages=store, app_paths={"root": tmp_path})
    )
    return SimpleNamespace(
        reader=reader, store=store, path=path, payload=payload, publish=publish
    )


@pytest.mark.parametrize("coverage", ["run", "indicator"])
def test_saved_lineage_projects_only_run_scope_without_health_claim(
    lineage_reader, coverage
):
    r = lineage_reader
    r.payload["coverage_level"] = coverage
    r.publish()
    audit = r.reader.load_source_audit("lineage-run")
    assert audit["available"] is True and audit["scope"] == "run"
    assert audit["candidate_audit_available"] is False
    assert audit["lineage_status"] == "partial" and audit["coverage_level"] == coverage
    assert audit["audit"]["row_count"] == 43200 and audit["audit"]["missing_ratio"] == 0
    assert audit["audit"]["audit_available"] is False
    assert audit["coverage_audit_status"] == "not_provided"
    assert audit["seal_receipt"] == {
        "available": False,
        "reason": "not_declared_in_lineage",
    }
    assert (
        "validity_flags" not in audit and "uri_or_path" not in audit["input_sources"][0]
    )
    assert "lookahead" not in json.dumps(audit).lower()


def test_lineage_not_generated_is_explicit(lineage_reader):
    r = lineage_reader
    r.store.publish(
        run_id="no-lineage",
        workflow="single_backtest",
        candidates=[{"candidate_id": "candidate"}],
        artifacts=[],
    )
    assert r.reader.load_source_audit("no-lineage") == {
        "available": False,
        "reason": "not_generated",
        "scope": "run",
    }
    # A published locator with no file also cannot be rendered as healthy.
    r.path.rename(r.path.with_suffix(".saved"))
    assert r.reader.load_source_audit("lineage-run")["reason"] == "not_generated"


@pytest.mark.parametrize(
    "field,value",
    [
        ("run_id", "another-run"),
        ("contract_id", "other-contract"),
        ("schema_version", "9.0"),
    ],
)
def test_lineage_identity_is_rejected(lineage_reader, field, value):
    r = lineage_reader
    r.payload[field] = value
    r.publish()
    with pytest.raises(CandidateDetailContractError) as exc:
        r.reader.load_source_audit("lineage-run")
    assert exc.value.code == "perpetual_source_audit_invalid"


def test_lineage_changed_bytes_rejected(lineage_reader):
    r = lineage_reader
    r.path.write_text(
        r.path.read_text(encoding="utf-8").replace("43200", "43201"), encoding="utf-8"
    )
    with pytest.raises(CandidateDetailContractError) as exc:
        r.reader.load_source_audit("lineage-run")
    assert exc.value.code == "perpetual_source_audit_invalid"


def test_summary_only_keeps_optional_run_lineage(lineage_reader, monkeypatch):
    r = lineage_reader
    import app.api.perpetual_detail_contract as module

    monkeypatch.setattr(
        module, "VALIDATOR", SimpleNamespace(validate=lambda result: None)
    )
    monkeypatch.setattr(
        module,
        "load_candidate_detail_index",
        lambda *args, **kwargs: {"summary_refs": {"candidate": {}}},
    )
    result = r.path.with_name("result.json")
    result.write_text(
        json.dumps(
            dict(
                schema_version="perpetual_backtest_result.v1",
                candidate_id="candidate",
                result_materialization="summary_only",
                execution_spec={"account": {"identity": {"instrument": "TESTUSDT"}}},
                summary={"actual_fills": 0},
            )
        )
    )
    index = r.path.with_name("index.json")
    index.write_text("{}")
    r.store.publish(
        run_id="lineage-run",
        workflow="single_backtest",
        candidates=[{"candidate_id": "candidate"}],
        artifacts=[
            dict(
                path=r.path,
                artifact_type="data_lineage_manifest_json",
                schema_version="1.0",
                row_count=1,
            ),
            dict(
                path=result,
                artifact_type="perpetual_backtest_result.v1",
                schema_version="perpetual_backtest_result.v1",
                row_count=1,
                candidate_id="candidate",
            ),
            dict(
                path=index,
                artifact_type="candidate_index",
                schema_version="1.0",
                row_count=1,
            ),
        ],
    )
    r.reader.registry.resolve_run_paths = lambda run: {"snapshot_dir": r.path.parent}
    summary = r.reader.load_summary(
        "lineage-run", "candidate", metadata={"index_path": str(index)}
    )
    assert summary["result_materialization"] == "summary_only"
    assert (
        summary["source_audit"]["scope"] == "run"
        and summary["source_audit"]["audit"]["audit_available"] is False
    )


@pytest.mark.parametrize("invalid", ["hash", "identity"])
def test_source_audit_failures_use_existing_detail_http_409(
    lineage_reader, monkeypatch, tmp_path, invalid
):
    from fastapi.testclient import TestClient
    from app.api.app import create_app

    r = lineage_reader
    if invalid == "hash":
        r.path.write_text(
            r.path.read_text(encoding="utf-8").replace("43200", "43201"),
            encoding="utf-8",
        )
    else:
        r.payload["run_id"] = "other-run"
        r.publish()
    api = SimpleNamespace(
        registry=r.reader.registry,
        backtest_detail_initial=lambda run, candidate, *, summary_only: r.reader.load_source_audit(run),
    )
    api.product_root = tmp_path
    monkeypatch.setattr("app.api.app.AppAPIService", lambda root, *, product_root: api)
    client = TestClient(create_app(tmp_path), base_url="http://127.0.0.1")
    response = client.get("/api/app/backtests/lineage-run/candidate")
    assert (
        response.status_code == 409
        and response.json()["error"]["code"] == "perpetual_source_audit_invalid"
    )


@pytest.mark.parametrize("size", [0, -1, 201, True, 2.5])
def test_invalid_page_size_rejects_before_any_package_read(size):
    with pytest.raises(CashFinancialDetailError, match="page_size"):
        service().load_page(
            "run", "candidate", "perpetual_fills", metadata={}, page_size=size
        )


def test_cursor_is_bound_to_run_candidate_family_and_files():
    identity = dict(
        run_id="run",
        candidate_id="candidate",
        section="perpetual_fills",
        artifact_hash="sha256:one",
        index_hash="sha256:two",
        result_hash="sha256:three",
    )
    cursor = base64.urlsafe_b64encode(
        json.dumps(dict(identity, offset=50)).encode()
    ).decode()
    reader = service()
    assert reader._offset(cursor, identity) == 50
    for key in identity:
        with pytest.raises(CashFinancialDetailError, match="cursor_identity"):
            reader._offset(cursor, dict(identity, **{key: "different"}))


@pytest.mark.parametrize("offset", [-1, True, "50", 1.5])
def test_cursor_offset_requires_nonnegative_integer(offset):
    cursor = base64.urlsafe_b64encode(json.dumps({"offset": offset}).encode()).decode()
    with pytest.raises(CashFinancialDetailError, match="cursor_invalid"):
        service()._offset(cursor, {})


def test_original_api_section_forwards_perpetual_index_and_cursor():
    from app.api.service import AppAPIService

    api = object.__new__(AppAPIService)
    descriptor = {"schema_version": "shared_matrix_artifact_metadata.v2"}
    api.payloads = SimpleNamespace(
        load_committed_candidate_index_metadata=lambda run: descriptor
    )
    calls = []

    def load(*args, **kwargs):
        calls.append((args, kwargs))
        return {"schema_version": "perpetual_detail_page.v1"}

    api.perpetual_detail_contract = SimpleNamespace(load_page=load)
    response = api.backtest_detail_section(
        "run", "candidate", "perpetual_fills", cursor="cursor", page_size=25
    )
    assert response["schema_version"] == "perpetual_detail_page.v1"
    assert calls == [
        (
            ("run", "candidate", "perpetual_fills"),
            {"metadata": descriptor, "cursor": "cursor", "page_size": 25},
        )
    ]
    with pytest.raises(CashFinancialDetailError, match="page_unsupported"):
        api.backtest_detail_section("run", "candidate", "perpetual_fills", page=2)


@pytest.mark.parametrize("method", ["backtest_detail", "backtest_detail_initial"])
def test_original_detail_endpoints_use_committed_perpetual_summary(tmp_path, method):
    from app.api.service import AppAPIService

    candidate = "generic_config:single_backtest:fixed"
    (tmp_path / "backtest_result_index.json").write_text(
        json.dumps(
            {"backtests": [{"backtest_id": candidate, "result_type": "usdt_perpetual"}]}
        )
    )
    api = object.__new__(AppAPIService)
    api.registry = SimpleNamespace(
        resolve_run_paths=lambda run: {"snapshot_dir": tmp_path, "chart_payload_dir": tmp_path},
        load_registry_entry=lambda run: {},
    )
    api.metrics_contract_payload = SimpleNamespace(_cached_summary=lambda run, path: None)
    api._canonical_backtest_id = lambda run, value: value
    metadata = {"schema_version": "shared_matrix_artifact_metadata.v2"}
    api.payloads = SimpleNamespace(
        load_committed_candidate_index_metadata=lambda run: metadata,
        _load_json=lambda path, default: default,
    )
    calls = []

    def summary(*args, **kwargs):
        calls.append((args, kwargs))
        return {"result_type": "usdt_perpetual", "backtest_id": candidate}

    api.perpetual_detail_contract = SimpleNamespace(load_summary=summary)
    response = getattr(api, method)("run", candidate)
    assert response["result_type"] == "usdt_perpetual"
    assert calls == [(("run", candidate), {"metadata": metadata})]
