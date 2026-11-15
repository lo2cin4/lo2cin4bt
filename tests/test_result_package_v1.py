from __future__ import annotations

import json
import os
from pathlib import Path
import subprocess

import pytest

import app.runtime.result_package as result_package_module
from app.runtime.result_package import (
    ResultPackageError,
    ResultPackageStore,
)
from runtime_contracts.windows_path_io import io_path


WORKFLOWS = ("single", "matrix", "multiasset", "allocation", "calendar", "wfa")


def test_candidate_scoped_projection_replacement_preserves_other_candidate_and_old_bytes(tmp_path):
    store = ResultPackageStore(tmp_path)
    old = _artifact(tmp_path, "old.json", candidate_id="c-1")
    other = _artifact(tmp_path, "other.json", candidate_id="c-2")
    before = store.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id":"c-1"},{"candidate_id":"c-2"}], artifacts=[old, other])
    old_bytes = old["path"].read_bytes()
    new = _artifact(tmp_path, "new.json", candidate_id="c-1")
    after = store.append_artifacts(run_id="run-1", artifacts=[new], replace_candidate_artifacts=[("c-1", "candidate_detail_json")])
    assert old["path"].read_bytes() == old_bytes
    assert next(row for row in after["artifacts"] if row.get("candidate_id") == "c-2") == next(row for row in before["artifacts"] if row.get("candidate_id") == "c-2")
    assert len(after["artifacts"]) == 2
    with pytest.raises(ResultPackageError, match="replacement_missing"):
        store.append_artifacts(run_id="run-1", artifacts=[new], replace_candidate_artifacts=[("c-2", "candidate_detail_json")])


def test_long_candidate_json_artifact_is_committed_and_read_through_package(tmp_path: Path) -> None:
    store = ResultPackageStore(tmp_path)
    long_dir = tmp_path
    while len(str(long_dir / "cash_valuation_result.v1.json")) <= 280:
        long_dir = long_dir / f"long-path-segment-{len(long_dir.parts):02d}-0123456789"
    os.makedirs(io_path(long_dir), exist_ok=True)
    artifact_path = long_dir / "cash_valuation_result.v1.json"
    payload = {"schema_version": "cash_valuation_result.v1", "rows": [{"nav_atoms": "1007"}]}
    with open(io_path(artifact_path), "w", encoding="utf-8") as handle:
        json.dump(payload, handle)
    assert len(str(artifact_path)) > 260

    committed = store.publish(
        run_id="long-path-run",
        workflow="single",
        candidates=[{"candidate_id": "cash:single_backtest:base"}],
        artifacts=[
            {
                "path": artifact_path,
                "artifact_type": "cash_valuation_result.v1",
                "schema_version": "cash_valuation_result.v1",
                "row_count": 1,
                "candidate_id": "cash:single_backtest:base",
            }
        ],
    )
    record, resolved = store.require_candidate_artifact(
        "long-path-run", "cash:single_backtest:base", {"cash_valuation_result.v1"}
    )
    assert record["candidate_id"] == "cash:single_backtest:base"
    assert resolved == artifact_path.resolve()
    assert store.verify_artifact_path("long-path-run", resolved)["content_hash"]
    assert store.read_artifact(
        "long-path-run", "cash:single_backtest:base", "cash_valuation_result.v1"
    ) == payload
    assert committed["artifacts"][0]["candidate_id"] == "cash:single_backtest:base"
    with open(io_path(resolved), "wb") as handle:
        handle.write(b'{"schema_version":"cash_valuation_result.v1","rows":[]}')
    with pytest.raises(ResultPackageError, match="artifact_size|artifact_hash"):
        store.verify_artifact_path("long-path-run", resolved)


def test_cash_series_manifest_record_and_json_schemas_are_distinct(tmp_path: Path) -> None:
    store = ResultPackageStore(tmp_path)
    path = tmp_path / "managed" / "cash_valuation_series.v1.manifest.json"
    path.parent.mkdir(parents=True)
    payload = {
        "schema_version": "cash_valuation_series.v1",
        "candidate_id": "cash:single_backtest:base",
        "row_count": 3,
    }
    path.write_text(json.dumps(payload), encoding="utf-8")
    store.publish(
        run_id="cash-schema-run",
        workflow="single_backtest",
        candidates=[{"candidate_id": "cash:single_backtest:base"}],
        artifacts=[
            {
                "path": path,
                "artifact_type": "cash_valuation_series_manifest.v1",
                "schema_version": "cash_valuation_series_manifest.v1",
                "row_count": 1,
                "candidate_id": "cash:single_backtest:base",
            }
        ],
    )

    record = store.verify_artifact_path("cash-schema-run", path)
    assert record["schema_version"] == "cash_valuation_series_manifest.v1"
    assert store.read_artifact(
        "cash-schema-run",
        "cash:single_backtest:base",
        "cash_valuation_series_manifest.v1",
    ) == payload


@pytest.mark.parametrize(
    ("record_type", "record_schema", "payload_schema"),
    [
        (
            "cash_valuation_series_manifest.v1",
            "cash_valuation_series.v1",
            "cash_valuation_series.v1",
        ),
        (
            "cash_valuation_series_manifest.v1",
            "cash_valuation_series_manifest.v1",
            "cash_valuation_series_manifest.v1",
        ),
        (
            "cash_valuation_series.v1",
            "cash_valuation_series_manifest.v1",
            "cash_valuation_series.v1",
        ),
    ],
)
def test_reader_rejects_invalid_cash_manifest_schema_pair(
    tmp_path: Path,
    record_type: str,
    record_schema: str,
    payload_schema: str,
) -> None:
    store = ResultPackageStore(tmp_path)
    path = tmp_path / "managed" / "cash_valuation_series.v1.manifest.json"
    path.parent.mkdir(parents=True)
    path.write_text(
        json.dumps({"schema_version": payload_schema, "candidate_id": "cash:single_backtest:base"}),
        encoding="utf-8",
    )
    store.publish(
        run_id="cash-invalid-schema-run",
        workflow="single_backtest",
        candidates=[{"candidate_id": "cash:single_backtest:base"}],
        artifacts=[
            {
                "path": path,
                "artifact_type": record_type,
                "schema_version": record_schema,
                "row_count": 1,
                "candidate_id": "cash:single_backtest:base",
            }
        ],
    )

    with pytest.raises(ResultPackageError, match="artifact_schema"):
        store.verify_artifact_path("cash-invalid-schema-run", path)
    with pytest.raises(ResultPackageError, match="artifact_schema"):
        store.read_artifact(
            "cash-invalid-schema-run",
            "cash:single_backtest:base",
            record_type,
        )


def test_cash_manifest_schema_alias_does_not_skip_committed_byte_hash(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    path = tmp_path / "managed" / "cash_valuation_series.v1.manifest.json"
    path.parent.mkdir(parents=True)
    path.write_text(json.dumps({"schema_version": "cash_valuation_series.v1"}), encoding="utf-8")
    store.publish(
        run_id="cash-schema-tamper-run",
        workflow="single_backtest",
        candidates=[{"candidate_id": "cash:single_backtest:base"}],
        artifacts=[
            {
                "path": path,
                "artifact_type": "cash_valuation_series_manifest.v1",
                "schema_version": "cash_valuation_series_manifest.v1",
                "row_count": 1,
                "candidate_id": "cash:single_backtest:base",
            }
        ],
    )
    path.write_text(
        json.dumps({"schema_version": "xash_valuation_series.v1"}),
        encoding="utf-8",
    )

    with pytest.raises(ResultPackageError, match="artifact_hash"):
        store.verify_artifact_path("cash-schema-tamper-run", path)


def _make_directory_link(link: Path, target: Path) -> None:
    try:
        link.symlink_to(target, target_is_directory=True)
        return
    except (OSError, NotImplementedError):
        if os.name != "nt":
            pytest.skip("directory link creation is unavailable")
    completed = subprocess.run(
        ["cmd", "/c", "mklink", "/J", str(link), str(target)],
        check=False,
        # Only the return code is used. cmd emits the host's OEM encoding,
        # which need not match Python's UTF-8 mode.
        capture_output=True,
    )
    if completed.returncode != 0:
        pytest.skip("directory symlink/junction creation is unavailable")


def _artifact(root: Path, name: str, *, candidate_id: str) -> dict[str, object]:
    path = root / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(
            {
                "schema_version": "candidate_detail_artifact.v1",
                "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
                "run_id": "run-1",
                "backtest_id": candidate_id,
                "rows": [{"value": 1}, {"value": 2}],
            }
        ),
        encoding="utf-8",
    )
    return {
        "path": path,
        "artifact_type": "candidate_detail_json",
        "schema_version": "candidate_detail_artifact.v1",
        "row_count": 2,
        "candidate_id": candidate_id,
    }


@pytest.mark.parametrize("workflow", WORKFLOWS)
def test_result_package_round_trip_for_every_backtest_workflow(
    tmp_path: Path, workflow: str
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", f"{workflow}/candidate.json", candidate_id="c-1")

    package = store.publish(
        run_id="run-1",
        workflow=workflow,
        candidates=[{"candidate_id": "c-1", "artifact_refs": ["candidate.json"]}],
        artifacts=[artifact],
    )

    assert package["status"] == "committed"
    assert package["run_id"] == "run-1"
    assert store.list_metadata("run-1")["candidates"] == [{"candidate_id": "c-1"}]
    loaded = store.read_artifact("run-1", "c-1", "candidate_detail_json")
    assert loaded["backtest_id"] == "c-1"


def test_uncommitted_package_is_not_visible_and_partial_input_does_not_publish(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    with pytest.raises(ResultPackageError, match="artifact_missing"):
        store.publish(
            run_id="run-1",
            workflow="single",
            candidates=[{"candidate_id": "c-1"}],
            artifacts=[
                {
                    "path": tmp_path / "does-not-exist.parquet",
                    "artifact_type": "equity_curve_parquet",
                    "schema_version": "equity_curve.v1",
                    "row_count": 0,
                    "candidate_id": "c-1",
                }
            ],
        )
    assert not store.commit_path("run-1").exists()
    with pytest.raises(ResultPackageError, match="package_not_committed"):
        store.list_metadata("run-1")


def test_atomic_commit_failure_leaves_no_visible_package_or_temp_marker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")

    def fail_replace(_source: object, _destination: object) -> None:
        raise OSError("simulated crash before commit")

    monkeypatch.setattr(result_package_module.os, "replace", fail_replace)
    with pytest.raises(ResultPackageError, match="package_commit"):
        store.publish(
            run_id="run-1",
            workflow="single",
            candidates=[{"candidate_id": "c-1"}],
            artifacts=[artifact],
        )
    assert not store.commit_path("run-1").exists()
    assert not list(store.package_root.glob("*.tmp"))


def test_atomic_republish_failure_preserves_previous_committed_package(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    original = store.publish(
        run_id="run-1",
        workflow="single",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[artifact],
    )
    extra = _artifact(tmp_path / "managed", "extra.json", candidate_id="c-1")
    extra["artifact_type"] = "candidate_metrics_json"

    def fail_replace(_source: object, _destination: object) -> None:
        raise OSError("simulated crash before replacement")

    monkeypatch.setattr(result_package_module.os, "replace", fail_replace)
    with pytest.raises(ResultPackageError, match="package_commit"):
        store.append_artifacts(run_id="run-1", artifacts=[extra])

    assert store.load_committed("run-1") == original
    assert not list(store.package_root.glob("*.tmp"))


def test_atomic_append_preserves_existing_artifacts_and_replaces_named_type(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(
        run_id="run-1",
        workflow="single",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[artifact],
    )
    first = _artifact(tmp_path / "managed", "ai-1.json", candidate_id="c-1")
    first.pop("candidate_id")
    first["artifact_type"] = "ai_readable_output_json"
    store.append_artifacts(run_id="run-1", artifacts=[first])
    second = _artifact(tmp_path / "managed", "ai-2.json", candidate_id="c-1")
    second.pop("candidate_id")
    second["artifact_type"] = "ai_readable_output_json"
    package = store.append_artifacts(
        run_id="run-1",
        artifacts=[second],
        replace_artifact_types={"ai_readable_output_json"},
    )

    paths = {row["relative_path"] for row in package["artifacts"]}
    assert "managed/candidate.json" in paths
    assert "managed/ai-1.json" not in paths
    assert "managed/ai-2.json" in paths


def test_append_measures_only_new_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = ResultPackageStore(tmp_path)
    original = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(
        run_id="run-1",
        workflow="single",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[original],
    )
    derived = _artifact(tmp_path / "managed", "ai.json", candidate_id="c-1")
    derived.pop("candidate_id")
    derived["artifact_type"] = "ai_readable_output_json"
    measured = []
    original_measure = store._measure_file

    def track_measure(path: Path):
        measured.append(Path(path))
        return original_measure(path)

    monkeypatch.setattr(store, "_measure_file", track_measure)
    package = store.append_artifacts(run_id="run-1", artifacts=[derived])

    assert measured == [Path(derived["path"]), Path(derived["path"])]
    retained = next(
        row
        for row in package["artifacts"]
        if row["relative_path"] == "managed/candidate.json"
    )
    committed_before = store.load_committed("run-1")["artifacts"][0]
    assert retained["content_hash"] == committed_before["content_hash"]


def test_append_defers_unchanged_artifact_tamper_check_until_read(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    original = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(
        run_id="run-1",
        workflow="single",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[original],
    )
    original_path = Path(original["path"])
    original_path.write_text(
        original_path.read_text(encoding="utf-8") + "\n", encoding="utf-8"
    )
    derived = _artifact(tmp_path / "managed", "ai.json", candidate_id="c-1")
    derived.pop("candidate_id")
    derived["artifact_type"] = "ai_readable_output_json"

    store.append_artifacts(run_id="run-1", artifacts=[derived])

    with pytest.raises(ResultPackageError, match="artifact_hash"):
        store.read_artifact("run-1", "c-1", "candidate_detail_json")


def test_append_replacement_type_requires_matching_new_artifact(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    original = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    committed = store.publish(
        run_id="run-1",
        workflow="single",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[original],
    )
    unrelated = _artifact(tmp_path / "managed", "summary.json", candidate_id="c-1")
    unrelated.pop("candidate_id")
    unrelated["artifact_type"] = "summary_json"

    with pytest.raises(ResultPackageError, match="replacement_missing"):
        store.append_artifacts(
            run_id="run-1",
            artifacts=[unrelated],
            replace_artifact_types={"candidate_detail_json"},
        )

    assert store.load_committed("run-1") == committed


def test_append_work_is_bounded_when_manifest_contains_many_retained_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = ResultPackageStore(tmp_path)
    retained_count = 1_555
    store._atomic_commit(
        "run-1",
        {
            "schema_version": "result_package_manifest.v1",
            "contract_id": "lo2cin4bt.result_package.v1",
            "status": "committed",
            "run_id": "run-1",
            "workflow": "matrix",
            "candidates": [{"candidate_id": "c-1", "artifact_refs": []}],
            "artifacts": [
                {
                    "relative_path": f"managed/retained-{index}.json",
                    "artifact_type": "retained_json",
                    "schema_version": "retained.v1",
                    "row_count": 1,
                    "size_bytes": 1,
                    "content_hash": "sha256:" + f"{index:064x}"[-64:],
                }
                for index in range(retained_count)
            ],
        },
    )
    derived = _artifact(tmp_path / "managed", "ai.json", candidate_id="c-1")
    derived.pop("candidate_id")
    derived["artifact_type"] = "ai_readable_output_json"
    measured = []
    original_measure = store._measure_file

    def track_measure(path: Path):
        measured.append(Path(path))
        return original_measure(path)

    monkeypatch.setattr(store, "_measure_file", track_measure)
    package = store.append_artifacts(run_id="run-1", artifacts=[derived])

    assert len(package["artifacts"]) == retained_count + 1
    assert measured == [Path(derived["path"]), Path(derived["path"])]


def test_listing_reads_only_committed_metadata_not_detail_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(
        run_id="run-1",
        workflow="matrix",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[artifact],
    )

    def fail_detail_open(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("listing must not resolve detail artifacts")

    monkeypatch.setattr(store, "_resolve_record_path", fail_detail_open)
    assert store.list_metadata("run-1")["candidates"] == [{"candidate_id": "c-1"}]


def test_package_rejects_duplicate_identity_empty_id_and_string_schema(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    for candidates, message in (
        ([{"candidate_id": ""}], "candidate_identity"),
        ([{"candidate_id": "c-1"}, {"candidate_id": "c-1"}], "duplicate_candidate"),
    ):
        with pytest.raises(ResultPackageError, match=message):
            store.publish(
                run_id="run-1",
                workflow="single",
                candidates=candidates,
                artifacts=[artifact],
            )
    artifact["schema_version"] = 123
    with pytest.raises(ResultPackageError, match="artifact_schema"):
        store.publish(
            run_id="run-1",
            workflow="single",
            candidates=[{"candidate_id": "c-1"}],
            artifacts=[artifact],
        )


def test_reader_rejects_tamper_stale_identity_schema_row_count_and_path_escape(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(
        run_id="run-1",
        workflow="matrix",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[artifact],
    )
    path = tmp_path / "managed" / "candidate.json"
    path.write_text(path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    with pytest.raises(ResultPackageError, match="artifact_hash"):
        store.read_artifact("run-1", "c-1", "candidate_detail_json")
    with pytest.raises(ResultPackageError, match="package_not_committed"):
        store.read_artifact("other-run", "c-1", "candidate_detail_json")

    package = store.commit_path("run-1")
    payload = json.loads(package.read_text(encoding="utf-8"))
    payload["artifacts"][0]["relative_path"] = "../outside.json"
    package.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ResultPackageError, match="artifact_path"):
        store.list_metadata("run-1")


def test_reader_rejects_schema_and_row_count_tamper_without_loading_all_details(
    tmp_path: Path,
) -> None:
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(
        run_id="run-1",
        workflow="allocation",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[artifact],
    )
    package = store.commit_path("run-1")
    payload = json.loads(package.read_text(encoding="utf-8"))
    payload["artifacts"][0]["row_count"] = 99
    package.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ResultPackageError, match="row_count"):
        store.read_artifact("run-1", "c-1", "candidate_detail_json")

    package = store.commit_path("run-1")
    payload = json.loads(package.read_text(encoding="utf-8"))
    payload["artifacts"][0]["schema_version"] = "wrong.v1"
    package.write_text(json.dumps(payload), encoding="utf-8")
    with pytest.raises(ResultPackageError, match="artifact_schema"):
        store.read_artifact("run-1", "c-1", "candidate_detail_json")


def test_symlink_escape_is_rejected_when_supported(tmp_path: Path) -> None:
    store = ResultPackageStore(tmp_path)
    outside = tmp_path / "outside.json"
    outside.write_text("{}", encoding="utf-8")
    managed = tmp_path / "managed"
    managed.mkdir()
    link = managed / "candidate.json"
    try:
        link.symlink_to(outside)
    except (OSError, NotImplementedError):
        pytest.skip("symlink creation is unavailable")
    artifact = {
        "path": link,
        "artifact_type": "candidate_detail_json",
        "schema_version": "candidate_detail_artifact.v1",
        "row_count": 1,
        "candidate_id": "c-1",
    }
    with pytest.raises(ResultPackageError, match="artifact_path"):
        store.publish(
            run_id="run-1",
            workflow="calendar",
            candidates=[{"candidate_id": "c-1"}],
            artifacts=[artifact],
        )


def test_result_packages_root_escape_is_rejected_before_publish_when_supported(
    tmp_path: Path,
) -> None:
    app_root = tmp_path / "app"
    outside = tmp_path / "outside"
    app_root.mkdir()
    outside.mkdir()
    package_root = app_root / "result_packages"
    _make_directory_link(package_root, outside)

    with pytest.raises(ResultPackageError, match="package_root_escape"):
        ResultPackageStore(app_root)


def test_result_packages_root_escape_inserted_after_init_is_rejected_on_publish(
    tmp_path: Path,
) -> None:
    app_root = tmp_path / "app"
    outside = tmp_path / "outside"
    app_root.mkdir()
    outside.mkdir()
    store = ResultPackageStore(app_root)
    _make_directory_link(store.package_root, outside)
    artifact = _artifact(app_root / "managed", "candidate.json", candidate_id="c-1")

    with pytest.raises(ResultPackageError, match="package_root_escape"):
        store.publish(
            run_id="run-1",
            workflow="single",
            candidates=[{"candidate_id": "c-1"}],
            artifacts=[artifact],
        )


def test_result_packages_root_escape_inserted_after_init_is_rejected_on_read(
    tmp_path: Path,
) -> None:
    app_root = tmp_path / "app"
    outside = tmp_path / "outside"
    app_root.mkdir()
    outside.mkdir()
    store = ResultPackageStore(app_root)
    _make_directory_link(store.package_root, outside)

    with pytest.raises(ResultPackageError, match="package_root_escape"):
        store.load_committed("run-1")


@pytest.mark.skipif(os.name != "nt", reason="Windows extended path regression")
def test_publish_accepts_namespaced_windows_path_inside_app_root(tmp_path: Path) -> None:
    app_root = tmp_path / "app"
    app_root.mkdir()
    store = ResultPackageStore(app_root)
    artifact = _artifact(app_root / "managed", "candidate.json", candidate_id="c-1")
    artifact["path"] = Path("\\\\?\\" + str(Path(artifact["path"]).resolve()))

    package = store.publish(
        run_id="run-1",
        workflow="single",
        candidates=[{"candidate_id": "c-1"}],
        artifacts=[artifact],
    )

    assert package["artifacts"][0]["relative_path"] == "managed/candidate.json"


@pytest.mark.skipif(os.name != "nt", reason="Windows extended path regression")
def test_namespaced_windows_path_still_rejects_artifact_outside_app_root(
    tmp_path: Path,
) -> None:
    app_root = tmp_path / "app"
    app_root.mkdir()
    outside = _artifact(tmp_path / "outside", "candidate.json", candidate_id="c-1")
    outside["path"] = Path("\\\\?\\" + str(Path(outside["path"]).resolve()))
    store = ResultPackageStore(app_root)

    with pytest.raises(ResultPackageError, match="artifact_path_escape"):
        store.publish(
            run_id="run-1",
            workflow="single",
            candidates=[{"candidate_id": "c-1"}],
            artifacts=[outside],
        )


def test_reader_does_not_skip_tampered_committed_artifact_for_same_type(
    tmp_path: Path,
) -> None:
    from app.api.payloads import AppPayloadService

    class TamperedThenValidRegistry:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def load_artifact_manifest(self, _run_id: str) -> dict[str, object]:
            return {
                "artifacts": [
                    {
                        "artifact_type": "candidate_detail_json",
                        "path": str(tmp_path / "tampered.json"),
                        "status": "ready",
                    },
                    {
                        "artifact_type": "candidate_detail_json",
                        "path": str(tmp_path / "valid.json"),
                        "status": "ready",
                    },
                ]
            }

        def resolve_run_paths(self, _run_id: str) -> dict[str, Path]:
            return {"snapshot_dir": tmp_path}

        def verified_artifact_path(
            self, _run_id: str, artifact: dict[str, object]
        ) -> Path:
            path = Path(str(artifact["path"]))
            self.calls.append(path.name)
            if path.name == "tampered.json":
                raise ResultPackageError("artifact_hash", path.name)
            return path

    registry = TamperedThenValidRegistry()
    payloads = AppPayloadService(tmp_path, registry)  # type: ignore[arg-type]

    with pytest.raises(ResultPackageError, match="artifact_hash"):
        payloads._artifact_path("run-1", "candidate_detail_json")

    assert registry.calls == ["tampered.json"]


def test_read_scope_revalidates_changed_commit_and_current_artifacts(tmp_path, monkeypatch):
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id": "c-1"}], artifacts=[artifact])
    commit = store.commit_path("run-1")
    original_commit = commit.read_bytes()
    original_artifact = artifact["path"].read_bytes()
    calls = []
    original_validate = store._validate_manifest
    def validate(*args):
        calls.append(1)
        return original_validate(*args)
    monkeypatch.setattr(store, "_validate_manifest", validate)
    with store.read_scope():
        first = store.load_committed("run-1")
        first["candidates"][0]["candidate_id"] = "contaminated"
        assert store.load_committed("run-1")["candidates"][0]["candidate_id"] == "c-1"
        assert len(calls) == 1
        artifact["path"].write_bytes(original_artifact + b" ")
        with pytest.raises(ResultPackageError, match="artifact_size"):
            store.verify_artifact_path("run-1", artifact["path"])
        artifact["path"].write_bytes(original_artifact)
        commit.write_text('{"status":"bad"}', encoding="utf8")
        with pytest.raises(ResultPackageError):
            store.load_committed("run-1")
        with pytest.raises(ResultPackageError):
            store.load_committed("run-1")
        commit.write_bytes(original_commit)
        with store.read_scope():
            assert store.load_committed("run-1")["run_id"] == "run-1"
        assert store.load_committed("run-1")["run_id"] == "run-1"
    before = len(calls)
    with store.read_scope():
        store.load_committed("run-1")
    assert len(calls) == before + 1


def test_verified_json_bytes_reuses_only_successful_proof_within_read_scope(tmp_path, monkeypatch):
    store = ResultPackageStore(tmp_path)
    with pytest.raises(ResultPackageError, match="package_not_committed"):
        store.read_verified_json_bytes("absent-run", tmp_path / "missing.json")
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id": "c-1"}], artifacts=[artifact])
    path = artifact["path"]
    original = path.read_bytes()
    checks = []
    validate = store._validate_json_payload_schema
    def checked(*args):
        checks.append(1)
        return validate(*args)
    monkeypatch.setattr(store, "_validate_json_payload_schema", checked)
    with store.read_scope():
        record, first = store.read_verified_json_bytes("run-1", path)
        assert first == original
        assert store.read_verified_json_bytes("run-1", path) == (record, original)
        assert len(checks) == 1
        path.write_bytes(b"X" + original[1:])
        with pytest.raises(ResultPackageError, match="artifact_hash"):
            store.read_verified_json_bytes("run-1", path)
        path.write_bytes(original)
        commit = store.commit_path("run-1")
        original_commit = commit.read_bytes()
        changed = json.loads(original_commit)
        changed["artifacts"][0]["row_count"] += 1
        commit.write_text(json.dumps(changed), encoding="utf8")
        for _ in range(2):
            with pytest.raises(ResultPackageError, match="row_count"):
                store.read_verified_json_bytes("run-1", path)
        changed["artifacts"][0]["row_count"] -= 1
        changed["artifacts"][0]["schema_version"] = "invalid.v1"
        commit.write_text(json.dumps(changed), encoding="utf8")
        with pytest.raises(ResultPackageError, match="artifact_schema"):
            store.read_verified_json_bytes("run-1", path)
        commit.write_bytes(original_commit)
    with store.read_scope():
        store.read_verified_json_bytes("run-1", path)
        assert len(checks) == 3


def test_verified_json_uses_one_snapshot_and_rejects_later_commit_change(tmp_path, monkeypatch):
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id": "c-1"}], artifacts=[artifact])
    path = artifact["path"]
    verified_entry = store._verified_entry
    calls = []

    def checked_entry(run_id):
        calls.append(run_id)
        return verified_entry(run_id)

    monkeypatch.setattr(store, "_verified_entry", checked_entry)
    with store.read_scope():
        record, content = store.read_verified_json_bytes("run-1", path)
        assert calls == ["run-1"]
        record["relative_path"] = "changed"
        assert store.read_verified_json_bytes("run-1", path)[1] == content
        assert store.require_artifact_path("run-1", path)["relative_path"] != "changed"

    snapshot = store._artifact_path_snapshot

    def change_after_snapshot(run_id, artifact_path):
        result = snapshot(run_id, artifact_path)
        commit = store.commit_path(run_id)
        commit.write_bytes(commit.read_bytes() + b" ")
        return result

    monkeypatch.setattr(store, "_artifact_path_snapshot", change_after_snapshot)
    with pytest.raises(ResultPackageError, match="artifact_changed"):
        store.read_verified_json_bytes("run-1", path)


def test_matrix_snapshot_rechecks_commit_artifact_and_isolates_records(tmp_path, monkeypatch):
    store = ResultPackageStore(tmp_path)
    artifact = _artifact(tmp_path / "managed", "candidate.json", candidate_id="c-1")
    store.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id": "c-1"}], artifacts=[artifact])
    path = artifact["path"]
    fresh = store._verified_entry_current
    calls = []
    def checked(run_id):
        calls.append(run_id)
        return fresh(run_id)
    monkeypatch.setattr(store, "_verified_entry_current", checked)
    with store.read_scope(), store.matrix_snapshot_scope():
        first = store.require_artifact_path("run-1", path)
        first["relative_path"] = "polluted"
        assert store.require_artifact_path("run-1", path)["relative_path"] != "polluted"
        store.verify_artifact_path("run-1", path)
        assert len(calls) == 1
        with pytest.raises(ResultPackageError, match="candidate"):
            store.require_candidate("run-1", "wrong")
    assert len(calls) == 2
    original = path.read_bytes()
    with pytest.raises(ResultPackageError, match="artifact_changed"):
        with store.read_scope(), store.matrix_snapshot_scope():
            store.verify_artifact_path("run-1", path)
            path.write_bytes(b"X" + original[1:])
    path.write_bytes(original)
    resolve = store._resolve_record_path
    calls_before_final = []
    def redirected(record):
        calls_before_final.append(1)
        if len(calls_before_final) > 1:
            raise ResultPackageError("artifact_path", "redirected")
        return resolve(record)
    with pytest.raises(ResultPackageError, match="artifact_path"):
        with store.read_scope(), store.matrix_snapshot_scope():
            monkeypatch.setattr(store, "_resolve_record_path", redirected)
            store.verify_artifact_path("run-1", path)
    monkeypatch.setattr(store, "_resolve_record_path", resolve)
    commit = store.commit_path("run-1")
    with pytest.raises(ResultPackageError, match="artifact_changed"):
        with store.read_scope(), store.matrix_snapshot_scope():
            store.require_candidate("run-1", "c-1")
            commit.write_bytes(commit.read_bytes() + b" ")


def test_selector_manifest_filters_only_after_validating_whole_commit(tmp_path):
    from app.runtime.registry import AppRegistry
    registry = AppRegistry(tmp_path)
    root = registry.app_paths["root"]
    first = _artifact(root / "managed", "one.json", candidate_id="c-1")
    excluded = _artifact(root / "managed", "excluded.json", candidate_id="c-1")
    last = _artifact(root / "managed", "two.json", candidate_id="c-1")
    first["artifact_type"] = "metricstracker_parquet"
    last["artifact_type"] = "portfolio_equity_curve_parquet"
    excluded["artifact_type"] = "other"
    registry.result_packages.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id":"c-1"}], artifacts=[first, excluded, last])
    full = registry.load_artifact_manifest("run-1")
    selected = registry.load_artifact_manifest("run-1", artifact_types=frozenset({"metricstracker_parquet", "portfolio_equity_curve_parquet"}))
    assert len(full["artifacts"]) == 3
    assert selected["artifacts"] == [full["artifacts"][0], full["artifacts"][2]]
    assert [Path(row["path"]).name for row in selected["artifacts"]] == ["one.json", "two.json"]
    commit = registry.result_packages.commit_path("run-1")
    changed = json.loads(commit.read_text(encoding="utf8"))
    changed["artifacts"][1]["relative_path"] = "../escape.json"
    commit.write_text(json.dumps(changed), encoding="utf8")
    with pytest.raises(ResultPackageError, match="artifact_path"):
        registry.load_artifact_manifest("run-1", artifact_types=frozenset({"metricstracker_parquet", "portfolio_equity_curve_parquet"}))


def test_selector_manifest_header_filename_or_type_and_corrupt_header(tmp_path):
    from app.runtime.registry import AppRegistry
    registry = AppRegistry(tmp_path)
    root = registry.app_paths["root"]
    preferred = _artifact(root / "managed", "preferred.json", candidate_id="c-1")
    excluded = _artifact(root / "managed", "excluded.json", candidate_id="c-1")
    header = _artifact(root / "managed", "metrics_overview_payload.json", candidate_id="c-1")
    preferred["artifact_type"] = "metricstracker_parquet"
    excluded["artifact_type"] = "other"
    header["artifact_type"] = "header"
    registry.result_packages.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id":"c-1"}], artifacts=[preferred, excluded, header])
    chosen = registry.load_artifact_manifest("run-1", artifact_types=frozenset({"metricstracker_parquet"}), artifact_filenames=frozenset({"metrics_overview_payload.json"}))
    assert [Path(a["path"]).name for a in chosen["artifacts"]] == ["preferred.json", "metrics_overview_payload.json"]
    assert len(registry.load_artifact_manifest("run-1")["artifacts"]) == 3
    assert [Path(a["path"]).name for a in registry.load_artifact_manifest("run-1", artifact_filenames=frozenset({"metrics_overview_payload.json"}))["artifacts"]] == ["metrics_overview_payload.json"]
    registry.verified_artifact_path("run-1", chosen["artifacts"][1])
    header["path"].write_text("tampered", encoding="utf8")
    with pytest.raises(ResultPackageError, match="artifact_size|artifact_hash"):
        registry.verified_artifact_path("run-1", chosen["artifacts"][1])


def test_selector_filename_identity_ignores_undeclared_symlink_target(tmp_path, monkeypatch):
    from app.runtime.registry import AppRegistry
    registry = AppRegistry(tmp_path)
    root = registry.app_paths["root"]
    target = _artifact(root / "managed", "metrics_overview_payload.json", candidate_id="c-1")
    target["artifact_type"] = "header"
    registry.result_packages.publish(run_id="run-1", workflow="matrix", candidates=[{"candidate_id":"c-1"}], artifacts=[target])
    alias = root / "managed" / "not_a_header.json"
    # Model resolved alias behavior independently of Windows symlink privileges.
    # A separate package-root junction test exercises real reparse handling.
    original_resolve = Path.resolve
    def resolve_with_alias(path, *args, **kwargs):
        if path == alias:
            return original_resolve(target["path"], *args, **kwargs)
        return original_resolve(path, *args, **kwargs)
    monkeypatch.setattr(Path, "resolve", resolve_with_alias)
    commit = registry.result_packages.commit_path("run-1")
    payload = json.loads(commit.read_text(encoding="utf8"))
    record = dict(payload["artifacts"][0], relative_path=alias.relative_to(root).as_posix(), artifact_type="alias")
    payload["artifacts"].insert(0, record)
    commit.write_text(json.dumps(payload), encoding="utf8")
    full = registry.load_artifact_manifest("run-1")
    assert Path(full["artifacts"][0]["path"]).name == "metrics_overview_payload.json"
    chosen = registry.load_artifact_manifest("run-1", artifact_filenames=frozenset({"metrics_overview_payload.json"}))
    assert len(chosen["artifacts"]) == 1
    assert chosen["artifacts"][0]["relative_path"] == payload["artifacts"][1]["relative_path"]
    registry.verified_artifact_path("run-1", chosen["artifacts"][0])
