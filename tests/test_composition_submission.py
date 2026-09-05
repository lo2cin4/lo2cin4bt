"""Submission identity tests: exercise HTTP and the real FIFO, without finance."""

import copy
from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.api.scheduler import AppBatchScheduler
from app.api.service import AppAPIService
from app.runtime.composition_sources import CompositionSources


@pytest.fixture
def submission(tmp_path, monkeypatch):
    monkeypatch.setattr(
        AppAPIService, "_prewarm_rust_batch_services", lambda self: None
    )
    monkeypatch.setattr(AppBatchScheduler, "_dispatch_loop", lambda self: None)
    monkeypatch.setattr(CompositionSources, "describe", lambda *args, **kwargs: {})
    app = create_app(tmp_path)
    job = {
        "schema_version": "strategy_composition_job.v1",
        "name": "Retry proof",
        "config": {
            "schema_version": "strategy_composition.v1",
            "mode": "initial_only",
            "rebalance_schedule": None,
            "rebalance_fee_bps": 0,
            "risk_free_rate_annual": 0.04,
            "rolling_window": 3,
            "rolling_pairs": [],
            "valuation_mode": "unconverted_return_index",
        },
        "sources": [
            {
                "identity": {
                    "run_id": "source-a",
                    "candidate_id": "fixed",
                    "result_hash": "a" * 64,
                    "parameter_hash": "b" * 64,
                    "data_version": "v1",
                },
                "weight_bps": 10000,
            }
        ],
    }
    return TestClient(app), app.state.app_service, job


def post(client, job, key="intent-123"):
    return client.post(
        "/api/app/compositions", json=job, headers={"Idempotency-Key": key}
    )


def test_lost_response_retry_returns_same_batch_and_one_config(submission):
    client, service, job = submission
    first = post(client, job)
    second = post(client, dict(reversed(list(job.items()))))
    assert first.status_code == second.status_code == 200
    assert first.json()["batch_id"] == second.json()["batch_id"]
    assert len(service.scheduler.list_active_batches()) == 1
    assert len(list((service.repo_root / "workspace/compositions").glob("*.json"))) == 1


def test_same_key_different_content_conflicts_but_new_intent_is_allowed(submission):
    client, service, job = submission
    assert post(client, job).status_code == 200
    changed = copy.deepcopy(job)
    changed["name"] = "Different request"
    result = post(client, changed)
    assert result.status_code == 409
    assert result.json()["error"]["code"] == "composition_submission_conflict"
    assert post(client, changed, "intent-456").status_code == 200
    assert len(service.scheduler.list_active_batches()) == 2


@pytest.mark.parametrize("key", ["", "../escape", "x" * 129])
def test_invalid_key_rejected_before_artifacts(submission, key):
    client, service, job = submission
    assert post(client, job, key).status_code == 422
    assert not (service.repo_root / "workspace/compositions").exists()
    assert not service.scheduler.list_active_batches()


def test_concurrent_requests_cannot_enqueue_twice(submission):
    client, service, job = submission
    with ThreadPoolExecutor(max_workers=4) as pool:
        responses = list(pool.map(lambda _: post(client, job), range(4)))
    assert all(response.status_code in {200, 409} for response in responses)
    assert any(response.status_code == 200 for response in responses)
    assert len(service.scheduler.list_active_batches()) == 1
    assert (
        post(client, job).json()["batch_id"]
        == service.scheduler.list_active_batches()[0]["batch_id"]
    )


def test_error_after_enqueue_stays_uncertain_and_never_resubmits(
    submission, monkeypatch
):
    client, service, job = submission
    original = service.scheduler.submit_batch

    def lose_receipt(*args):
        original(*args)
        raise OSError("simulated response/storage failure after enqueue")

    monkeypatch.setattr(service.scheduler, "submit_batch", lose_receipt)
    assert post(client, job).status_code in {409, 422, 503}
    monkeypatch.setattr(service.scheduler, "submit_batch", original)
    retry = post(client, job)
    assert retry.status_code == 409
    assert retry.json()["error"]["code"] == "composition_submission_unconfirmed"
    assert len(service.scheduler.list_active_batches()) == 1


def test_receipt_survives_server_restart_without_requeue(submission):
    client, service, job = submission
    assert post(client, job).status_code == 200
    restarted = create_app(service.repo_root)
    response = post(TestClient(restarted), job)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "composition_submission_unavailable"
    assert not restarted.state.app_service.scheduler.list_active_batches()


def test_pruned_batch_and_missing_key_do_not_create_new_work(submission):
    client, service, job = submission
    assert client.post("/api/app/compositions", json=job).status_code == 422
    assert post(client, job).status_code == 200
    service.scheduler._batches.clear()
    service.scheduler._pending.clear()
    retry = post(client, job)
    assert retry.status_code == 409
    assert retry.json()["error"]["code"] == "composition_submission_unavailable"
    assert not service.scheduler.list_active_batches()
