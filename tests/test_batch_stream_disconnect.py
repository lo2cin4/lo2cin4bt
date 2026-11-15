"""Leaving a live job page must release its subscription, without stopping the job."""
import asyncio
from types import SimpleNamespace

import pytest

import app.api.app as app_module
from app.runtime.registry import AppRegistry


@pytest.mark.parametrize('events', [[], [{'event': 'progress', 'message': 'still running'}]])
def test_batch_subscription_exits_when_browser_disconnects(monkeypatch, tmp_path, events):
    scheduler = SimpleNamespace(get_events_since=lambda batch, cursor: {'events': events, 'next_cursor': len(events), 'resync': False, 'snapshot': None})
    monkeypatch.setattr(app_module, 'AppAPIService', lambda root, **kwargs: SimpleNamespace(scheduler=scheduler, registry=AppRegistry(root), product_root=root))
    app = app_module.create_app(tmp_path)
    endpoint = next(route.endpoint for route in app.routes if getattr(route, 'path', None) == '/api/app/batches/{batch_id}/stream')

    async def scenario():
        disconnected = asyncio.Event()
        if not events:
            disconnected.set()
        sent = []
        class Browser:
            headers = {'host': '127.0.0.1:2424', 'origin': 'http://127.0.0.1:2424'}
            client = SimpleNamespace(host='127.0.0.1')
            async def accept(self):
                pass
            async def receive(self):
                await disconnected.wait()
                return {'type': 'websocket.disconnect', 'code': 1000}
            async def send_json(self, event):
                sent.append(event)
                disconnected.set()
        await asyncio.wait_for(endpoint(Browser(), 'running-job'), timeout=0.8)
        assert sent == events
    asyncio.run(scenario())


def test_event_stream_reconnect_after_trim(monkeypatch, tmp_path):
    import threading
    from app.api.scheduler import AppBatchScheduler
    scheduler = object.__new__(AppBatchScheduler)
    scheduler._lock = threading.Lock()
    scheduler.server_session_id = 'session'
    scheduler._batches = {'b': {'batch_id':'b', 'module':'autorunner', 'status':'running',
        'created_at':'start', 'updated_at':'start', 'completed_at':None, 'jobs':[], 'events':[]}}
    calls = []
    original_get = scheduler.get_events_since
    def observed_get(*args):
        calls.append(args)
        return original_get(*args)
    scheduler.get_events_since = observed_get
    monkeypatch.setattr(app_module, 'AppAPIService', lambda root, **kwargs: SimpleNamespace(scheduler=scheduler, registry=AppRegistry(root), product_root=root))
    app = app_module.create_app(tmp_path)
    endpoint = next(r.endpoint for r in app.routes if getattr(r, 'path', None) == '/api/app/batches/{batch_id}/stream')
    async def scenario():
        class Browser:
            headers = {'host':'127.0.0.1:2424', 'origin':'http://127.0.0.1:2424'}
            client = SimpleNamespace(host='127.0.0.1')
            def __init__(self, reconnect=False):
                self.sent=[]
                self.done=asyncio.Event()
                self.reconnect=reconnect
            async def accept(self): pass
            async def receive(self):
                await self.done.wait()
                return {'type':'websocket.disconnect'}
            async def send_json(self, value):
                self.sent.append(value)
                if self.reconnect and len(self.sent)==1:
                    with scheduler._lock:
                        scheduler._append_event('b','next',{})
                else:
                    self.done.set()
        first = Browser()
        await asyncio.wait_for(endpoint(first, 'b'), 1)
        assert first.sent[0]['type'] == 'batch_snapshot'
        with scheduler._lock:
            for _ in range(600):
                scheduler._append_event('b','progress',{})
            scheduler._batches['b']['status']='canceled'
        second = Browser(reconnect=True)
        await asyncio.wait_for(endpoint(second, 'b'), 2)
        assert second.sent[0]['batch']['status'] == 'canceled'
        assert second.sent[0]['cursor'] == 600
        assert second.sent[1]['type'] == 'next' and second.sent[1]['seq'] == 601
        count = len(second.sent)
        call_count = len(calls)
        await asyncio.sleep(.5)
        assert len(second.sent) == count
        assert len(calls) == call_count
    asyncio.run(scenario())
