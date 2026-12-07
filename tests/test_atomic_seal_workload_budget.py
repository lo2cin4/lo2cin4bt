from runtime_transport import rust_core_bridge as bridge


def test_atomic_seal_budget_accounts_for_all_contained_input_rows(tmp_path, monkeypatch):
    import pyarrow.parquet as pq
    from types import SimpleNamespace
    root = tmp_path / "ingress"
    root.mkdir()
    for name in ["execution.parquet", "reference.parquet"]:
        (root / name).write_bytes(b"footer fixture")
    monkeypatch.setattr(pq, "ParquetFile", lambda path: SimpleNamespace(metadata=SimpleNamespace(num_rows=3_461_760)))
    observed = []
    monkeypatch.setattr(bridge, "_run_engine_service_operation", lambda operation, payload, **kwargs: observed.append(kwargs["timeout"]) or {})
    payload = dict(execution_artifact=dict(artifact_root=str(root), artifact_relative_path="execution.parquet"), reference_artifacts=[dict(artifact_root=str(root), artifact_relative_path="reference.parquet")])
    bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(payload, draft_manifest={}, output_root=tmp_path / "output")
    assert observed == [2100]


def test_atomic_seal_does_not_inspect_escaped_artifacts(tmp_path, monkeypatch):
    import pyarrow.parquet as pq
    def fail(path):
        raise AssertionError("escaped path must stay at the native rejection boundary")
    monkeypatch.setattr(pq, "ParquetFile", fail)
    observed = []
    monkeypatch.setattr(bridge, "_run_engine_service_operation", lambda operation, payload, **kwargs: observed.append(kwargs["timeout"]) or {})
    bridge.run_market_data_bundle_v3_atomic_ingress_seal_via_cli(dict(execution_artifact=dict(artifact_root=str(tmp_path), artifact_relative_path="../foreign.parquet")), draft_manifest={}, output_root=tmp_path / "output")
    assert observed == [120]
