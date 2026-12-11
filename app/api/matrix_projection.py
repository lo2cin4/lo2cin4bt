"""Persist projections after the existing full schema and semantic validation.

Hits resolve committed records through the package and use its byte-measurement
primitive.  This preserves managed-path and content proofs without decoding each
previously validated JSON ledger on every read.
"""
from __future__ import annotations

import hashlib
import inspect
import json
import marshal
import os
import sys
from pathlib import Path

from app.runtime.artifact_coordination import coordinate
from app.runtime.result_package import ResultPackageError
from runtime_contracts.windows_path_io import io_path

ARTIFACT_TYPE = 'parameter_matrix_complete_projection.v1'
SCHEMA = 'parameter_matrix_complete_projection.v1'


def source_manifest(payload, types):
    return {'workflow': payload['workflow'], 'candidates': [x['candidate_id'] for x in payload['candidates']],
            'artifacts': [x for x in payload['artifacts'] if x['artifact_type'] in types]}


def capture_dependencies(package, entries, artifacts):
    refs = []
    for _path, (record, _, owner) in artifacts.items():
        if owner not in entries or entries[owner]['artifacts'].get(record['relative_path']) != record:
            raise ResultPackageError('artifact_identity_mismatch', 'projection source owner differs')
        refs.append({'run_id': owner, 'record': record})
    owners = {}
    for run_id, entry in entries.items():
        types = sorted({x['record']['artifact_type'] for x in refs if x['run_id'] == run_id}
                       | {'portfolio_matrix_summary_json', 'canonical_result_bundle_json',
                          'engine_request_collection.v2', 'tradable_benchmark_relation.v1'})
        owners[run_id] = {'types': types, 'manifest': source_manifest(entry['payload'], types)}
    return {'owners': owners, 'refs': sorted(refs, key=lambda x: (x['run_id'], x['record']['relative_path']))}


def verify_dependencies(package, deps):
    for run_id, expected in deps['owners'].items():
        if source_manifest(package.load_committed(run_id), expected['types']) != expected['manifest']:
            return False
    for item in deps['refs']:
        record = item['record']
        path = package._resolve_record_path(record)
        actual = package.require_artifact_path(item['run_id'], path)
        if actual != record:
            return False
        if package._measure_file(path) != (record['size_bytes'], record['content_hash']):
            raise ResultPackageError('artifact_hash', record['relative_path'])
    return True


def _loaded_methods(*classes):
    """Fingerprint the code objects actually loaded, not just source on disk."""
    digest = hashlib.sha256()
    for cls in classes:
        digest.update((cls.__module__ + '.' + cls.__qualname__).encode())
        for name, value in sorted(cls.__dict__.items()):
            if isinstance(value, (staticmethod, classmethod)):
                value = value.__func__
            code = getattr(value, '__code__', None)
            if code is not None:
                digest.update(name.encode())
                digest.update(marshal.dumps(code, 0))
    return digest.hexdigest()


def _loaded_functions(*functions):
    digest = hashlib.sha256()
    for value in functions:
        value = inspect.unwrap(value)
        digest.update((value.__module__ + '.' + value.__qualname__).encode())
        digest.update(marshal.dumps(value.__code__, 0))
    return digest.hexdigest()


def _module_functions(*modules):
    values = []
    for module in modules:
        values.extend(value for _name, value in sorted(vars(module).items())
                      if inspect.isfunction(value) and value.__module__ == module.__name__)
    return _loaded_functions(*values)


def runtime_identity(service):
    from .cash_analysis_contract import CashAnalysisContract
    from .payload_builders.parameter_matrix import _ParameterMatrixMixin
    from validation_workflow.HeatmapMatrixBuilder_validation_workflow import HeatmapMatrixBuilder
    from validation_workflow.RobustSelector_validation_workflow import RobustSelector, CLUSTERING_METHOD_VERSION
    from runtime_transport import rust_core_bridge as bridge
    from .service import _matrix_executable_hash
    from . import cash_analysis_contract, matrix_presentation, metrics_contract_payload
    from .payload_builders import strategy_display
    from app.api import benchmark_account_report as PerpetualBenchmarkReport_metricstracker
    from backtester import SavedBenchmark_backtester, EngineRequest_backtester
    from validation_workflow import HeatmapMatrixBuilder_validation_workflow, RobustSelector_validation_workflow
    from validation_workflow import _dense_kmeans, WFAAcceptanceEvaluator_validation_workflow
    import numpy
    import pandas
    import pyarrow

    process = bridge._ENGINE_SERVICE_CLIENT.process
    if process is None or process.poll() is not None or not bridge._ENGINE_SERVICE_BIN.is_file():
        return None
    algorithm_modules = (sys.modules[__name__], sys.modules[type(service).__module__],
        matrix_presentation, metrics_contract_payload, strategy_display, cash_analysis_contract,
        PerpetualBenchmarkReport_metricstracker, SavedBenchmark_backtester, EngineRequest_backtester,
        HeatmapMatrixBuilder_validation_workflow, RobustSelector_validation_workflow, _dense_kmeans,
        WFAAcceptanceEvaluator_validation_workflow)
    algorithm_classes = (type(service), _ParameterMatrixMixin, CashAnalysisContract,
        HeatmapMatrixBuilder, RobustSelector, metrics_contract_payload.MetricsContractPayloadService,
        strategy_display._StrategyDisplayMixin, WFAAcceptanceEvaluator_validation_workflow.WFAAcceptanceEvaluator)
    return {'schema': SCHEMA, 'engine': _matrix_executable_hash(process, bridge._ENGINE_SERVICE_BIN),
            'algorithm_functions': _module_functions(*algorithm_modules),
            'algorithm_methods': _loaded_methods(*algorithm_classes),
            'clustering': CLUSTERING_METHOD_VERSION,
            'runtime': [list(sys.version_info[:3]), numpy.__version__, pandas.__version__, pyarrow.__version__],
            'defaults': service._default_parameter_review_overrides()}


def direct_sources(service, run_id):
    """Bind the small non-package snapshot inputs used by the matrix reader."""
    snapshot = service.registry.resolve_run_paths(run_id)['snapshot_dir']
    names = ('run_snapshot.json', 'run_config.json', 'strategy_run.json', 'execution_plan.json',
             'backtest_result_index.json', 'cash_matrix_validation.json', 'cash_ledger_validation.json',
             'bound_engine_request.json', 'market_data_bundle_ref.json')
    paths = [snapshot / name for name in names]
    sealed_paths = {str(snapshot / 'market_data_bundle_ref.json')}
    paths.append(service.registry.app_paths['root'] / 'chart_payloads' / run_id / 'metrics_overview_payload.json')
    source_ref = snapshot / 'market_data_bundle_ref.json'
    if source_ref.is_file():
        from dataloader.market_data_bundle import MarketDataBundleV3
        reference = json.loads(Path(io_path(source_ref)).read_text(encoding='utf8'))
        manifest = service.registry.result_packages._filesystem_path(reference['manifest_path']).resolve(strict=True)
        manifest.relative_to(service.registry.result_packages.app_root)
        bundle = MarketDataBundleV3.open(io_path(manifest))
        if bundle.bundle_id != reference['bundle_id'] or bundle.content_hash != reference['content_hash']:
            raise ResultPackageError('artifact_identity_mismatch', 'market data source differs')
        bundle_paths = [manifest, *bundle.artifact_paths()]
        paths.extend(bundle_paths)
        sealed_paths.update(str(path) for path in bundle_paths)
    result = {'sealed': {}, 'rebuildable': {}}
    for path in paths:
        if path.is_symlink():
            raise ResultPackageError('artifact_path', str(path))
        target = result['sealed' if str(path) in sealed_paths else 'rebuildable']
        if path.is_file():
            target[str(path.resolve())] = service.registry.result_packages._measure_file(path)[1]
        else:
            target[str(path)] = None
    entry = service.registry.load_registry_entry(run_id)
    relevant = {key: entry.get(key) for key in ('strategy_id', 'display_label', 'symbol',
                'immutable_provenance', 'parent_run_id', 'market_data_bundle_id', 'market_data_bundle_hash')}
    result['rebuildable']['registry_matrix_identity'] = hashlib.sha256(json.dumps(
        relevant, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()
    return result


def _existing(package, run_id):
    records = package.matrix_artifacts_by_type(run_id, ARTIFACT_TYPE)
    if not records:
        return None
    if len(records) != 1:
        raise ResultPackageError('artifact_identity_mismatch', 'multiple matrix projections')
    path = package._resolve_record_path(records[0])
    _, raw = package.read_verified_json_bytes(run_id, path)
    value = json.loads(raw.decode('utf-8'))
    if value.get('schema_version') != SCHEMA or value.get('run_id') != run_id:
        raise ResultPackageError('artifact_identity_mismatch', 'matrix projection identity differs')
    return value


def _publish(package, run_id, envelope):
    payload = json.dumps(envelope, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode('utf8')
    key = hashlib.sha256(payload).hexdigest()
    root = package.app_root / 'run_snapshots' / run_id / 'managed_artifacts' / 'matrix_projection'
    root.mkdir(parents=True, exist_ok=True)
    path = root / (key + '.json')
    if not path.exists():
        with open(io_path(path), 'xb') as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
    elif Path(io_path(path)).read_bytes() != payload:
        raise ResultPackageError('artifact_hash', str(path))
    package.append_artifacts(run_id=run_id, artifacts=[{'path': str(path), 'artifact_type': ARTIFACT_TYPE,
        'schema_version': SCHEMA, 'row_count': 1}], replace_artifact_types=[ARTIFACT_TYPE])
    # The first response and verified cache hits must use the same wire key order.
    return json.loads(payload)['payload']


def _verified_existing(service, run_id, identity):
    package = service.registry.result_packages
    if identity is None:
        return None
    existing = _existing(package, run_id)
    if existing is None or existing.get('identity') != identity:
        return None
    with package.matrix_snapshot_scope():
        if not verify_dependencies(package, existing['dependencies']):
            return None
        current = direct_sources(service, run_id)
        if current['sealed'] != existing['direct_sources']['sealed']:
            raise ResultPackageError('artifact_hash', 'sealed matrix source changed')
        if current != existing['direct_sources']:
            return None
        if runtime_identity(service) != identity:
            raise ResultPackageError('artifact_changed', 'matrix runtime identity changed during read')
        return existing['payload']


def deferred_saved_projection(service, run_id):
    """Return a verified, deferred view; a miss must never build benchmarks."""
    from backtester.EngineRequest_backtester import matrix_request_validation_scope
    from .service import _matrix_executable_read_scope
    package = service.registry.result_packages
    with package.read_scope(), matrix_request_validation_scope(), _matrix_executable_read_scope():
        payload = _verified_existing(service, run_id, runtime_identity(service))
        if payload is None:
            return None
        result = dict(payload)
        for key in ('rows', 'shortlist_rows'):
            if key in payload:
                result[key] = [{**row, 'Benchmark_available': None} for row in payload[key]]
        result['benchmark_verification'] = 'deferred'
        return result


def default_projection(service, run_id):
    """Read verified persisted default or build once from saved result inputs."""
    from backtester.EngineRequest_backtester import matrix_request_validation_scope
    from .service import _matrix_executable_read_scope
    package = service.registry.result_packages
    with package.read_scope(), matrix_request_validation_scope(), _matrix_executable_read_scope():
            identity = runtime_identity(service)
            if identity is None:
                with package.matrix_snapshot_scope():
                    return service._parameter_matrix_scoped(run_id, include_benchmark=True, projection='full')
            existing_payload = _verified_existing(service, run_id, identity)
            if existing_payload is not None:
                return existing_payload
            from .metrics_contract_payload import MetricsContractPayloadService
            MetricsContractPayloadService(service.registry).ensure(run_id)
            with package.matrix_snapshot_scope() as (entries, artifacts):
                before = direct_sources(service, run_id)
                payload = service._parameter_matrix_scoped(run_id, include_benchmark=True, projection='full')
                after = direct_sources(service, run_id)
                if before != after:
                    raise ResultPackageError('artifact_changed', 'matrix direct source changed during build')
                config_path = service.registry.resolve_run_paths(run_id)['snapshot_dir'] / 'strategy_run.json'
                config = json.loads(Path(io_path(config_path)).read_text(encoding='utf8'))
                declared = (config.get('data') or {}).get('tradable_benchmark') is not None
                benchmark_values = [row.get('Benchmark_available') for row in payload.get('rows', [])]
                if payload.get('result_type') != 'cash_spot':
                    return payload
                if (not benchmark_values or any(type(value) is not bool for value in benchmark_values)
                        or (declared and not all(benchmark_values))):
                    return payload
                deps = capture_dependencies(package, entries, artifacts)
                if not deps['refs']:
                    return payload
            # Close the snapshot before publication; take the projection lock only
            # here so nested metrics/projection readers retain their lock ordering.
            with coordinate(package.app_root, run_id, 'projection', 'complete_matrix'):
                if not verify_dependencies(package, deps) or direct_sources(service, run_id) != after:
                    raise ResultPackageError('artifact_changed', 'matrix source changed before publication')
                if runtime_identity(service) != identity:
                    raise ResultPackageError('artifact_changed', 'matrix runtime identity changed during build')
                winner = _existing(package, run_id)
                if (winner is not None and winner.get('identity') == identity
                        and winner.get('dependencies') == deps and winner.get('direct_sources') == after):
                    if verify_dependencies(package, winner['dependencies']):
                        return winner['payload']
                envelope = {'schema_version': SCHEMA, 'run_id': run_id, 'identity': identity,
                            'dependencies': deps, 'direct_sources': after, 'payload': payload}
                published = _publish(package, run_id, envelope)
                if not verify_dependencies(package, deps) or direct_sources(service, run_id) != after:
                    raise ResultPackageError('artifact_changed', 'matrix source changed during publication')
                return published
