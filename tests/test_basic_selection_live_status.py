from types import SimpleNamespace
from app.api.service import AppAPIService


def test_live_status_does_not_read_history():
    service = AppAPIService.__new__(AppAPIService)
    service.server_session_id = 'session'
    service.server_started_at = 'now'
    service.scheduler = SimpleNamespace(capacity=4, list_active_batches=lambda: [{'batch_id': 'b'}])
    service.registry = SimpleNamespace(list_runs=lambda: (_ for _ in ()).throw(AssertionError('history read')))
    result = service.live_status()
    assert result['server_session_id'] == 'session'
    assert result['active_batches'] == [{'batch_id': 'b'}]
    assert result['resource_snapshot']['active_batch_count'] == 1
    assert 'successful_runs' not in result
