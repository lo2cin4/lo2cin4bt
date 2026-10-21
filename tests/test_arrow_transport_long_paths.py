"""Windows path length cannot hide the connector's original Arrow manifest."""
import hashlib
import json

import pyarrow as pa

from dataloader.connectors.arrow_ingress import TransportSession, PythonLiveByteLedger
from runtime_contracts.windows_path_io import read_bytes, read_text


def test_python_transport_writes_exact_owned_manifest_under_long_root(tmp_path):
    root = tmp_path / ('a' * 70) / ('b' * 70) / ('c' * 70)
    assert len(str(root)) > 260
    request = dict(request_id='long-path', stream_role='execution', provider_id='yfinance',
                   connector_id='yfinance_python_v1', symbols=['TEST'],
                   window={'start':'2025-01-01T00:00:00Z','end_exclusive':'2025-01-02T00:00:00Z'},
                   bar_spec={'aggregation':'time','step':1,'unit':'day'}, price_basis='raw',
                   source_calendar_id='CRYPTO_24_7', native_timezone='UTC')
    session = TransportSession(request, scratch_root=root, live_byte_ledger=PythonLiveByteLedger(),
        builder_factory=lambda rows, schema: pa.RecordBatch.from_pylist(rows, schema=schema),
        writer_factory=pa.ipc.new_stream)
    row = dict(source_unit_id='unit', source_unit_ordinal=0, symbol='TEST',
               native_event_key='2025-01-01T00:00:00Z', native_row_ordinal=0,
               open=1.0, high=2.0, low=0.5, close=1.5, volume=2.0)
    session.append_batch([row], source_units=[{'id':'unit'}])
    produced = session.finish(attempts=[], max_native_rows=1, max_native_bytes=256)
    saved = json.loads(read_text(root / produced['transport_manifest'], encoding='utf-8'))
    assert saved['transport_content_hash'] == hashlib.sha256(read_bytes(session.transport_path)).hexdigest()
    assert saved['request_identity']['symbols'] == ['TEST']
    assert saved['batches'][0]['row_count'] == 1
    assert '\\?\\' not in produced['transport_manifest']
