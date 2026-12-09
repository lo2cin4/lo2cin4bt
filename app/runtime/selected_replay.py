"""Server-owned selected-replay preflight and staging boundary.

The service verifies committed source and immutable local inputs, uses the
existing native producer, and atomically publishes verified selected detail.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import secrets
from typing import Any

from .artifact_coordination import registry_scope
from .registry import AppRegistry


class SelectedReplayError(ValueError):
    def __init__(self, code: str, detail: str):
        super().__init__(f"{code}: {detail}")
        self.code = code


@dataclass(frozen=True)
class SelectedReplayRequest:
    source_run_id: str
    source_candidate_id: str
    immutable_provenance: Mapping[str, str]
    artifact_type: str = "cash_financial_events.v1"


@dataclass(frozen=True)
class SelectedReplayPlan:
    attempt_id: str
    source_run_id: str
    source_candidate_id: str
    request_key: str
    stage_dir: Path
    source_artifact: Path
    source_artifact_hash: str


_ATTEMPT_ROOT = "selected_replay_attempts"
_STAGE_ROOT = "selected_replay_stages"


class SelectedReplayService:
    def __init__(self, registry: AppRegistry):
        self.registry = registry

    def prepare(
        self, request: SelectedReplayRequest, *, require_summary: bool = False
    ) -> SelectedReplayPlan:
        source_run_id = str(request.source_run_id or "").strip()
        candidate_id = str(request.source_candidate_id or "").strip()
        if not source_run_id or not candidate_id:
            raise SelectedReplayError("source_identity_invalid", "run and candidate are required")
        try:
            self.registry.result_packages.commit_path(source_run_id)
            self.registry.result_packages.require_candidate(source_run_id, candidate_id)
        except Exception as exc:
            raise SelectedReplayError("source_identity_invalid", str(exc)) from exc
        provenance = _string_mapping(request.immutable_provenance, "immutable_provenance")
        stable_key = _digest({"source_run_id": source_run_id, "source_candidate_id": candidate_id})
        request_key = _digest({
            "source_run_id": source_run_id,
            "source_candidate_id": candidate_id,
            "immutable_provenance": provenance,
            "artifact_type": request.artifact_type,
        })
        app_root = self.registry.app_paths["root"]
        active_path = app_root / _ATTEMPT_ROOT / f"{stable_key}.json"
        with registry_scope(self.registry, source_run_id, "package"):
            active = _read_json(active_path)
            if active and active.get("status") == "active" and active.get("request_key") != request_key:
                raise SelectedReplayError("active_identity_conflict", "active source identity has different immutable request")
            source = self._verify_source(
                source_run_id=source_run_id,
                candidate_id=candidate_id,
                provenance=provenance,
                artifact_type=request.artifact_type,
            )
            if require_summary:
                self._require_summary(app_root / source["source_artifact_relative"])
            if active and active.get("status") == "active":
                return self._plan_from_record(
                    active,
                    source=source,
                    source_run_id=source_run_id,
                    candidate_id=candidate_id,
                    request_key=request_key,
                    stable_key=stable_key,
                    provenance=provenance,
                )
            attempt_id = secrets.token_hex(16)
            # Keep the filesystem path below Windows MAX_PATH while the
            # persisted record retains the full stable key and request hash.
            stage_dir = app_root / _STAGE_ROOT / stable_key[:16] / attempt_id
            stage_dir.mkdir(parents=True, exist_ok=False)
            record = {
                "status": "active",
                "attempt_id": attempt_id,
                "source_run_id": source_run_id,
                "source_candidate_id": candidate_id,
                "request_key": request_key,
                "stable_key": stable_key,
                "immutable_provenance": provenance,
                "immutable_inputs": source["immutable_inputs"],
                "source_artifact_relative": source["source_artifact_relative"],
                "source_artifact_hash": source["source_artifact_hash"],
                "stage_relative": stage_dir.relative_to(app_root).as_posix(),
            }
            _write_json(stage_dir / "request.json", record)
            _write_json(stage_dir / "status.json", {"status": "active", "attempt_id": attempt_id})
            _write_json(active_path, record)
            return SelectedReplayPlan(
                attempt_id=attempt_id,
                source_run_id=source_run_id,
                source_candidate_id=candidate_id,
                request_key=request_key,
                stage_dir=stage_dir,
                source_artifact=app_root / source["source_artifact_relative"],
                source_artifact_hash=source["source_artifact_hash"],
            )

    def cancel(self, plan: SelectedReplayPlan, *, reason: str) -> None:
        self._close_attempt(plan, status="cancelled", code="cancelled", detail=reason)

    def record_mismatch(self, plan: SelectedReplayPlan, *, code: str, detail: str) -> None:
        self._close_attempt(plan, status="mismatch", code=code, detail=detail)

    def prepare_candidate(self, run_id: str, candidate_id: str) -> SelectedReplayPlan:
        """Only server-committed identity is accepted by the public endpoint."""
        from .composition_sources import CompositionSourceError, validate_composition_run_id
        from .result_package import ResultPackageError

        # Keep the existing path resolver's errors for traversal and ADS.
        self.registry.resolve_run_paths(run_id)
        try:
            validate_composition_run_id(run_id)
        except CompositionSourceError as exc:
            raise ResultPackageError(
                "run_identity", "identity must be a non-empty filename-safe string",
            ) from exc
        entry = self.registry.load_registry_entry(run_id)
        candidate = self.registry.result_packages.require_candidate(run_id, candidate_id)
        package = self.registry.result_packages.load_committed(run_id)
        refs = set(candidate['artifact_refs'])
        native = [row for row in package['artifacts']
                  if row.get('candidate_id') == candidate_id and row['relative_path'] in refs
                  and row['artifact_type'] in {'perpetual_backtest_result.v1', 'cash_summary_result.v1'}]
        types = {row['artifact_type'] for row in native}
        if len(types) != 1:
            raise SelectedReplayError('source_artifact_invalid', 'native source result is not uniquely committed')
        if next(iter(types)) != 'perpetual_backtest_result.v1':
            raise SelectedReplayError('selected_replay_unavailable', 'cash Summary has no admitted public producer')
        if len(native) != 1:
            raise SelectedReplayError('source_artifact_invalid', 'candidate artifact is not uniquely committed')
        artifact = self.registry.result_packages._resolve_record_path(native[0])
        try:
            self.registry.result_packages.verify_artifact_path(run_id, artifact)
        except ValueError as exc:
            raise SelectedReplayError("source_artifact_invalid", str(exc)) from exc
        self._require_summary(artifact)
        return self.prepare(SelectedReplayRequest(run_id, candidate_id,
            entry.get('immutable_provenance'), next(iter(types))), require_summary=True)

    @staticmethod
    def _require_summary(artifact: Path) -> None:
        from runtime_contracts.windows_path_io import read_text
        content = json.loads(read_text(artifact, encoding="utf-8"))
        if not isinstance(content, dict) or content.get("result_materialization") != "summary_only":
            raise SelectedReplayError("detail_already_available", "candidate already has Full detail")

    def execute(self, plan: SelectedReplayPlan, emit=None) -> Any:
        """Replay original sealed bytes through the existing engine, then publish."""
        from runtime_transport import rust_core_bridge as bridge
        from runtime_contracts.windows_path_io import read_bytes, read_text, io_path
        from backtester.EngineRequest_backtester import validate_engine_request
        from backtester.PerpetualResult_backtester import validated_response
        emit = emit or (lambda stage, message: None)
        record = _read_json(plan.stage_dir / 'request.json')
        entry = self.registry.load_registry_entry(plan.source_run_id)
        provenance = record['immutable_provenance']
        self._verify_source(source_run_id=plan.source_run_id, candidate_id=plan.source_candidate_id,
            provenance=provenance, artifact_type='perpetual_backtest_result.v1')
        if hashlib.sha256(read_bytes(bridge._ENGINE_SERVICE_BIN)).hexdigest() != provenance['native_sha256']:
            raise SelectedReplayError('compatible_engine_unavailable', 'original native binary identity is unavailable')
        emit('replay_inputs', 'Verifying original sealed inputs')
        inputs = _verify_inputs(self.registry, entry.get('immutable_inputs'))
        root = self.registry.app_paths['root']
        collection = root / entry['replay_request_collection']
        self.registry.result_packages.verify_artifact_path(plan.source_run_id, collection)
        requests = json.loads(read_text(collection, encoding='utf-8'))
        matches = [request for request in requests if request['strategy']['strategy_id'] == plan.source_candidate_id]
        if len(matches) != 1:
            raise SelectedReplayError('immutable_request_invalid', 'original candidate request is not unique')
        request = matches[0]
        validate_engine_request(request)
        manifests = [root / item['relative_path'] for item in inputs
                     if Path(item['relative_path']).name == 'manifest.json']
        if len(manifests) != 1:
            raise SelectedReplayError('immutable_input_unavailable', 'original sealed manifest is not unique')
        manifest_path = manifests[0]
        manifest = json.loads(read_text(manifest_path, encoding='utf-8'))
        original = json.loads(read_text(plan.source_artifact, encoding='utf-8'))
        if original.get('result_materialization') != 'summary_only':
            raise SelectedReplayError('detail_already_available', 'candidate already has Full detail')
        managed = self.registry.resolve_run_paths(plan.source_run_id)['snapshot_dir'] / 'managed_artifacts'
        output = managed / 'selected_replays' / plan.attempt_id
        Path(io_path(output.parent)).mkdir(parents=True, exist_ok=True)
        Path(io_path(output)).mkdir(exist_ok=False)
        emit('replay_engine', 'Materializing selected candidate through the original Rust engine')
        envelope = bridge._ENGINE_SERVICE_CLIENT.execute_engine_request(request, manifest,
            market_data_bundle_root=str(manifest_path.parent), artifact_output_dir=str(output),
            artifact_run_id=original['run_id'], timeout=None,
            progress_callback=lambda event: emit('replay_engine', str(event.get('message') or 'Running selected candidate')))
        result, report, _ = validated_response(envelope, request, manifest, output, original['run_id'])
        for field in ('candidate_id', 'request_id', 'request_hash', 'source_content_hash', 'execution_spec', 'receipt', 'summary'):
            if result[field] != original[field]:
                self.record_mismatch(plan, code='financial_identity_mismatch', detail=field)
                raise SelectedReplayError('financial_identity_mismatch', field)
        saved_envelope = plan.source_artifact.with_name('normal_execution_result.json')
        saved_report = json.loads(read_text(saved_envelope, encoding='utf-8'))['result_validation']
        if report['table_row_counts'] != saved_report['table_row_counts']:
            self.record_mismatch(plan, code='financial_identity_mismatch', detail='table_row_counts')
            raise SelectedReplayError('financial_identity_mismatch', 'table_row_counts')
        emit('replay_publish', 'Publishing verified selected detail')
        self._publish_full(plan, result, report, output)
        self._close_attempt(plan, status='completed', code='verified_full', detail='Original financial facts preserved')
        return {'run_id':plan.source_run_id, 'candidate_id':plan.source_candidate_id,
                'attempt_id':plan.attempt_id, 'status':'completed'}

    def _publish_full(self, plan, result, report, output):
        """One atomic package commit activates a single current index and metadata."""
        import copy
        import pandas as pd
        from backtester.PerpetualResult_backtester import publication_artifacts
        from runtime_contracts.windows_path_io import read_text, read_bytes, io_path
        package = self.registry.result_packages.load_committed(plan.source_run_id)
        summaries = [row for row in package['artifacts'] if row['artifact_type'] == 'portfolio_matrix_summary_json']
        if len(summaries) != 1:
            raise SelectedReplayError('source_metadata_invalid', 'current matrix metadata is not unique')
        summary_record = summaries[0]
        summary_path = self.registry.result_packages._resolve_record_path(summary_record)
        self.registry.result_packages.verify_artifact_path(plan.source_run_id, summary_path)
        metadata = json.loads(read_text(summary_path, encoding='utf-8'))
        shared = metadata['shared_artifact_metadata']
        index_path = Path(shared['index_path'])
        self.registry.result_packages.verify_artifact_path(plan.source_run_id, index_path)
        indexes = [row for row in package['artifacts'] if row['relative_path'] == index_path.relative_to(self.registry.app_paths['root']).as_posix()]
        if len(indexes) != 1:
            raise SelectedReplayError('source_metadata_invalid', 'current candidate index is not unique')
        frame = pd.read_parquet(io_path(index_path))
        selected = frame[frame.candidate_id == plan.source_candidate_id]
        if len(selected) != 1 or selected.iloc[0]['record_kind'] != 'verified_summary':
            raise SelectedReplayError('source_metadata_invalid', 'selected current index is not Summary')
        base = selected.iloc[0].to_dict()
        rows = []
        for role, ref in result['artifacts'].items():
            row = dict(base, table_name=role, path=ref['path'], row_count=ref['row_count'], record_kind='table', detail_available=True)
            for key in ('summary_sha256','request_hash','source_content_hash','execution_spec_json'):
                row[key] = None
            rows.append(row)
        current_index = output / 'current_candidate_detail_index.parquet'
        pd.concat([frame[frame.candidate_id != plan.source_candidate_id], pd.DataFrame(rows)], ignore_index=True).to_parquet(io_path(current_index), index=False)
        changed = copy.deepcopy(metadata)
        changed['shared_artifact_metadata'].update(index_path=str(current_index),
            index_content_hash='sha256:' + hashlib.sha256(read_bytes(current_index)).hexdigest())
        for row in changed['rows']:
            if row.get('strategy_id') == plan.source_candidate_id or row.get('backtest_id') == plan.source_candidate_id:
                row.update(result_materialization='full', detail_available=True)
        current_summary = output / 'portfolio_matrix_summary.json'
        _write_json(current_summary, changed)
        _, native = publication_artifacts(result, report, output)
        artifacts = [{'path':path, 'artifact_type':kind,
                      'schema_version':kind, 'candidate_id':plan.source_candidate_id} for path,kind in native.items()]
        artifacts += [{'path':summary_path, 'artifact_type':'portfolio_matrix_summary_history_json'},
                      {'path':plan.source_artifact, 'artifact_type':'perpetual_summary_backtest_result.v1', 'candidate_id':plan.source_candidate_id},
                      {'path':index_path, 'artifact_type':'candidate_detail_index_history_parquet'},
                      {'path':current_index, 'artifact_type':indexes[0]['artifact_type'], 'schema_version':'candidate_detail_index.v1'},
                      {'path':current_summary, 'artifact_type':'portfolio_matrix_summary_json'}]
        from .artifact_store import _ArtifactStoreMixin
        from .result_package import ResultPackageStore
        for artifact in artifacts:
            path = Path(artifact['path'])
            artifact['schema_version'] = _ArtifactStoreMixin._result_artifact_schema(path, artifact['artifact_type'])
            count = ResultPackageStore._count_rows(path)
            artifact['row_count'] = count if count is not None else 1
        self.registry.result_packages.append_artifacts(run_id=plan.source_run_id, artifacts=artifacts,
            replace_artifact_types=(indexes[0]['artifact_type'], 'portfolio_matrix_summary_json'),
            replace_candidate_artifacts=((plan.source_candidate_id, 'perpetual_backtest_result.v1'),))

    def _verify_source(
        self,
        *,
        source_run_id: str,
        candidate_id: str,
        provenance: dict[str, str],
        artifact_type: str,
    ) -> dict[str, Any]:
        package = self.registry.result_packages.load_committed(source_run_id)
        candidate = self.registry.result_packages.require_candidate(source_run_id, candidate_id)
        entry = self.registry.load_registry_entry(source_run_id)
        if entry.get("run_id") != source_run_id or entry.get("status") != "completed":
            raise SelectedReplayError("source_identity_invalid", "registry identity is not committed")
        server_provenance = entry.get("immutable_provenance")
        if not isinstance(server_provenance, Mapping) or dict(server_provenance) != provenance:
            raise SelectedReplayError("provenance_mismatch", "request provenance differs from server-derived provenance")
        immutable_inputs = _verify_inputs(self.registry, entry.get("immutable_inputs"))
        refs = set(candidate.get("artifact_refs") or [])
        matches = [
            row for row in package["artifacts"]
            if row.get("candidate_id") == candidate_id
            and row.get("artifact_type") == artifact_type
            and row.get("relative_path") in refs
        ]
        if len(matches) != 1:
            raise SelectedReplayError("source_artifact_invalid", "candidate artifact is not uniquely committed")
        record = matches[0]
        path = self.registry.result_packages._resolve_record_path(record)
        try:
            self.registry.result_packages.verify_artifact_path(source_run_id, path)
        except Exception as exc:
            raise SelectedReplayError("source_artifact_invalid", str(exc)) from exc
        return {
            "immutable_inputs": immutable_inputs,
            "source_artifact_relative": record["relative_path"],
            "source_artifact_hash": record["content_hash"],
        }

    def _plan_from_record(
        self,
        record: Mapping[str, Any],
        *,
        source: Mapping[str, Any],
        source_run_id: str,
        candidate_id: str,
        request_key: str,
        stable_key: str,
        provenance: Mapping[str, str],
    ) -> SelectedReplayPlan:
        app_root = self.registry.app_paths["root"]
        if (
            record.get("source_run_id") != source_run_id
            or record.get("source_candidate_id") != candidate_id
            or record.get("request_key") != request_key
            or record.get("stable_key") != stable_key
            or record.get("immutable_provenance") != dict(provenance)
        ):
            raise SelectedReplayError("active_identity_conflict", "active record identity does not match request")
        if (
            record.get("source_artifact_relative") != source.get("source_artifact_relative")
            or record.get("source_artifact_hash") != source.get("source_artifact_hash")
        ):
            raise SelectedReplayError("source_artifact_invalid", "active source locator differs from committed artifact")
        stage_relative = str(record.get("stage_relative") or "")
        stage_path = Path(stage_relative)
        if (
            not stage_relative
            or stage_path.is_absolute()
            or any(part in {"", ".", ".."} for part in stage_path.parts)
        ):
            raise SelectedReplayError("stage_path_invalid", stage_relative)
        app_root_resolved = app_root.resolve()
        stage_dir = (app_root / stage_path).resolve()
        try:
            stage_dir.relative_to(app_root_resolved)
        except ValueError as exc:
            raise SelectedReplayError("stage_path_invalid", stage_relative) from exc
        request_path = stage_dir / "request.json"
        if stage_dir.is_symlink() or request_path.is_symlink():
            raise SelectedReplayError("stage_path_invalid", stage_relative)
        if not stage_dir.is_dir() or not request_path.is_file():
            raise SelectedReplayError("active_stage_unavailable", "active attempt stage is missing")
        request_record = _read_json(request_path)
        if (
            request_record.get("status") != "active"
            or request_record.get("attempt_id") != record.get("attempt_id")
            or request_record.get("source_run_id") != source_run_id
            or request_record.get("source_candidate_id") != candidate_id
            or request_record.get("request_key") != request_key
            or request_record.get("stable_key") != stable_key
            or request_record.get("source_artifact_relative") != source.get("source_artifact_relative")
            or request_record.get("source_artifact_hash") != source.get("source_artifact_hash")
        ):
            raise SelectedReplayError("active_stage_invalid", "active request record does not match active identity")
        artifact = app_root / str(source["source_artifact_relative"])
        return SelectedReplayPlan(
            attempt_id=str(record["attempt_id"]),
            source_run_id=str(record["source_run_id"]),
            source_candidate_id=str(record["source_candidate_id"]),
            request_key=str(record["request_key"]),
            stage_dir=stage_dir,
            source_artifact=artifact,
            source_artifact_hash=str(record["source_artifact_hash"]),
        )

    def _close_attempt(self, plan: SelectedReplayPlan, *, status: str, code: str, detail: str) -> None:
        app_root = self.registry.app_paths["root"]
        try:
            stage_dir = plan.stage_dir.resolve()
            stage_dir.relative_to(app_root.resolve())
        except (OSError, ValueError) as exc:
            raise SelectedReplayError("stage_path_invalid", str(plan.stage_dir)) from exc
        with registry_scope(self.registry, plan.source_run_id, "package"):
            record = _read_json(stage_dir / "request.json")
            if record.get("attempt_id") != plan.attempt_id or record.get("status") != "active":
                raise SelectedReplayError("attempt_not_active", "attempt is already closed")
            _write_json(stage_dir / "status.json", {
                "status": status,
                "attempt_id": plan.attempt_id,
                "diagnostic": {"code": code, "detail": str(detail)},
            })
            active_path = app_root / _ATTEMPT_ROOT / f"{record['stable_key']}.json"
            record["status"] = status
            record["diagnostic"] = {"code": code, "detail": str(detail)}
            _write_json(active_path, record)


def _string_mapping(value: Mapping[str, str], field: str) -> dict[str, str]:
    if not isinstance(value, Mapping):
        raise SelectedReplayError("provenance_invalid", f"{field} must be an object")
    result = {str(key): str(item) for key, item in value.items()}
    if not result or any(not key or not item for key, item in result.items()):
        raise SelectedReplayError("provenance_invalid", f"{field} contains an empty value")
    return dict(sorted(result.items()))


def _digest(payload: Mapping[str, Any]) -> str:
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _read_json(path: Path) -> dict[str, Any] | None:
    if not path.exists():
        return None
    if path.is_symlink() or not path.is_file():
        raise SelectedReplayError("stage_path_invalid", str(path))
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as exc:
        raise SelectedReplayError("stage_state_invalid", str(path)) from exc
    if not isinstance(value, dict):
        raise SelectedReplayError("stage_state_invalid", str(path))
    return value


def _write_json(path: Path, payload: Mapping[str, Any]) -> None:
    from runtime_contracts.windows_path_io import io_path
    Path(io_path(path.parent)).mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{secrets.token_hex(8)}.tmp")
    encoded = json.dumps(payload, ensure_ascii=False, sort_keys=True, indent=2).encode("utf-8")
    try:
        with open(io_path(temporary), "xb") as handle:
            handle.write(encoded)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(io_path(temporary), io_path(path))
    except OSError as exc:
        try:
            temporary.unlink(missing_ok=True)
        except OSError:
            pass
        raise SelectedReplayError("stage_write", str(path)) from exc


def _verify_inputs(registry: AppRegistry, raw_inputs: Any) -> list[dict[str, str]]:
    from runtime_contracts.windows_path_io import is_file, is_symlink, io_path
    if not isinstance(raw_inputs, list) or not raw_inputs:
        raise SelectedReplayError("immutable_input_unavailable", "server registry has no immutable inputs")
    app_root = registry.app_paths["root"].resolve()
    verified: list[dict[str, str]] = []
    for raw in raw_inputs:
        if not isinstance(raw, Mapping):
            raise SelectedReplayError("immutable_input_invalid", "input descriptor is not an object")
        relative_text = str(raw.get("relative_path") or "")
        expected = str(raw.get("content_hash") or "")
        relative = Path(relative_text)
        if not relative_text or relative.is_absolute() or ".." in relative.parts or not expected.startswith("sha256:"):
            raise SelectedReplayError("immutable_input_invalid", relative_text)
        path = (app_root / relative).resolve()
        try:
            path.relative_to(app_root)
        except ValueError as exc:
            raise SelectedReplayError("immutable_input_invalid", relative_text) from exc
        if is_symlink(path) or not is_file(path):
            raise SelectedReplayError("immutable_input_unavailable", relative_text)
        digest = hashlib.sha256()
        with open(io_path(path), "rb") as stream:
            for block in iter(lambda:stream.read(1024 * 1024), b""):
                digest.update(block)
        actual = "sha256:" + digest.hexdigest()
        if actual != expected:
            raise SelectedReplayError("immutable_input_mismatch", relative_text)
        verified.append({"relative_path": relative.as_posix(), "content_hash": actual})
    return verified
