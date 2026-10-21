"""Leaving a live job page must release its subscription, without stopping the job."""
import asyncio
from types import SimpleNamespace

import pytest

import app.api.app as app_module
from app.runtime.registry import AppRegistry


@pytest.mark.parametrize('events', [[], [{'event': 'progress', 'message': 'still running'}]])
def test_batch_subscription_exits_when_browser_disconnects(monkeypatch, tmp_path, events):
    scheduler = SimpleNamespace(get_events_since=lambda batch, cursor: events if cursor == 0 else [])
    monkeypatch.setattr(app_module, 'AppAPIService', lambda root: SimpleNamespace(scheduler=scheduler, registry=AppRegistry(root)))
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
