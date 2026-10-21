"""Schema-bounded unpublished metadata relocation, including dedupe collisions."""

import json
from types import SimpleNamespace
import pytest
from app.runtime.runtime import AppRuntimeService
from backtester.RuntimeContracts_backtester import build_canonical_result_bundle


@pytest.mark.parametrize(
    "schema",
    [
        "canonical_result_bundle.v1",
        "multi_asset_portfolio_bundle_validation.v1",
        "unknown.v1",
    ],
)
def test_relocation_preserves_nonpaths_and_uses_final_collision_name(
    tmp_path, monkeypatch, schema
):
    root = tmp_path
    service = AppRuntimeService(root)
    folder = root / "portfolio"
    folder.mkdir()
    first = folder / "first_equity_curve.parquet"
    second = folder / "second_equity_curve.parquet"
    first.write_bytes(b"first")
    second.write_bytes(b"second")
    occupied = folder / "collision.parquet"
    occupied.write_bytes(b"existing")
    metadata = folder / "sample_metadata.json"
    validation = folder / "sample_run_validation_report.json"
    unknown = folder / "unknown.json"
    candidate = {
        "run_validation": {
            "result_validation": {
                "schema_version": "result_validation_report.v1",
                "status": "valid",
                "result_hash": "a" * 64,
            }
        }
    }
    payload = build_canonical_result_bundle(
        run_id="test",
        candidates=[candidate],
        table_paths={
            "equity_curve": str(first),
            "execution_equity_curve": second.as_posix(),
        },
        artifact_paths=[str(first), second.as_posix()],
    )
    payload["schema_version"] = schema
    protected = {
        "notes": [str(first)],
        "display_label": second.as_posix(),
        "original_source_text": str(first),
        "identity": str(first),
        "hash": str(first),
        "config": {"artifact_paths": [str(first)]},
    }
    payload.update(protected)
    payload["bundle_paths"]["unknown_role"] = str(first)
    metadata.write_text(json.dumps(payload))
    validation.write_text(
        json.dumps(
            {
                "schema_version": "multi_asset_portfolio_bundle_validation.v1",
                "artifact_paths": [str(metadata)],
                "notes": str(metadata),
            }
        )
    )
    unknown.write_text(
        json.dumps({"schema_version": "unknown.v1", "artifact_paths": [str(first)]})
    )

    def name(**kwargs):
        return (
            "collision.parquet"
            if kwargs["source_name"].endswith(".parquet")
            else "renamed_" + kwargs["source_name"]
        )

    monkeypatch.setattr("app.runtime.artifact_store.canonical_artifact_filename", name)
    monkeypatch.setattr(service, "_identity_for_config_data", lambda *args: {})
    paths = service._normalize_managed_artifact_names(
        run_id="test",
        module="autorunner",
        config_file=root / "config.json",
        config_data=SimpleNamespace(),
        artifacts=[first, second, metadata, validation, unknown],
    )
    saved_path = next(p for p in paths if p.name == "renamed_sample_metadata.json")
    saved = json.loads(saved_path.read_text())
    assert {key: saved[key] for key in protected} == protected
    assert saved["bundle_paths"]["unknown_role"] == str(first)
    assert occupied.read_bytes() == b"existing"
    assert json.loads(unknown.read_text())["artifact_paths"] == [str(first)]
    if schema == "unknown.v1":
        assert saved == payload
    else:
        assert Path(saved["bundle_paths"]["equity_curve"]).read_bytes() == b"first"
        assert (
            Path(saved["bundle_paths"]["execution_equity_curve"]).read_bytes()
            == b"second"
        )
        assert [Path(p).read_bytes() for p in saved["artifact_paths"]] == [
            b"first",
            b"second",
        ]
        assert Path(saved["bundle_paths"]["equity_curve"]).name == "collision_2.parquet"
        assert (
            Path(saved["bundle_paths"]["execution_equity_curve"]).name
            == "collision_3.parquet"
        )
        if schema == "canonical_result_bundle.v1":
            rebuilt = build_canonical_result_bundle(
                run_id=saved["run_id"],
                candidates=saved["candidates"],
                table_paths=saved["bundle_paths"],
                artifact_paths=saved["artifact_paths"],
                artifact_type=saved["artifact_type"],
                result_table_kernel=saved["result_table_kernel"],
            )
            assert saved["bundle_hash"] == rebuilt["bundle_hash"]
            assert saved["result_hashes"] == payload["result_hashes"]
    references = json.loads(
        (folder / "renamed_sample_run_validation_report.json").read_text()
    )
    assert references["artifact_paths"] == [str(saved_path)]
    assert references["notes"] == str(metadata)


from pathlib import Path
