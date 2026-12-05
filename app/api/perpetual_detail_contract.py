"""Bounded projections of committed Rust perpetual tables; no finance math."""
from __future__ import annotations

import base64
import hashlib
import json
import math
import re
import sys
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pyarrow as pa
import pyarrow.compute as pc

from backtester.PerpetualResult_backtester import VALIDATOR
from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
from runtime_contracts.windows_path_io import io_path, read_text, read_bytes, is_file
from .cash_financial_detail_contract import CashFinancialDetailError
from .candidate_detail_contract import CandidateDetailContractError


def validate_maximum_drawdown_segment(segment, stats, valuations):
    """Fail-closed validation of Rust's maximum_drawdown_segment against native rows."""
    maximum = stats.get('maximum_drawdown')
    longest = stats.get('longest_observed_duration_ns')
    has_negative = (
        type(maximum) in (int, float)
        and math.isfinite(maximum)
        and maximum < 0
    )
    if not has_negative:
        if segment is not None:
            raise ValueError('Rust maximum drawdown segment present without negative drawdown')
        return
    if not isinstance(segment, dict):
        raise ValueError('Rust maximum drawdown segment missing for negative drawdown')
    dur_str = segment.get('duration_ns')
    if (
        not isinstance(dur_str, str)
        or not re.fullmatch(r'[0-9]{1,20}', dur_str)
        or int(dur_str) > 2**64 - 1
        or not isinstance(longest, str)
        or not re.fullmatch(r'[0-9]{1,20}', longest)
        or int(dur_str) > int(longest)
        or segment.get('status') not in ('open', 'recovered')
    ):
        raise ValueError('Rust maximum drawdown segment duration/status invalid')
    peak, first, trough, end = (
        segment.get(key)
        for key in (
            'peak_row_index',
            'first_underwater_row_index',
            'trough_row_index',
            'recovery_row_index',
        )
    )
    if (
        type(peak) is not int
        or type(first) is not int
        or type(trough) is not int
        or not 0 <= peak < first <= trough < len(valuations)
        or trough != stats.get('deepest_drawdown_row_index')
        or segment.get('peak_time_ns') != valuations[peak]['observation_time_ns']
        or segment.get('trough_time_ns') != valuations[trough]['observation_time_ns']
    ):
        raise ValueError('Rust maximum drawdown segment peak/trough source differs')
    dd = segment.get('drawdown')
    if type(dd) not in (int, float) or not math.isfinite(dd) or abs(dd - maximum) > 1e-12:
        raise ValueError('Rust maximum drawdown segment depth differs')
    if segment['status'] == 'recovered':
        if (
            type(end) is not int
            or not trough < end < len(valuations)
            or segment.get('recovery_time_ns') != valuations[end]['observation_time_ns']
            or segment.get('observed_until_time_ns') != valuations[end]['observation_time_ns']
            or int(dur_str) != int(valuations[end]['observation_time_ns']) - int(valuations[peak]['observation_time_ns'])
        ):
            raise ValueError('Rust maximum drawdown recovered endpoint source differs')
    elif (
        end is not None
        or segment.get('recovery_time_ns') is not None
        or segment.get('observed_until_time_ns') != valuations[-1]['observation_time_ns']
        or int(dur_str) != int(valuations[-1]['observation_time_ns']) - int(valuations[peak]['observation_time_ns'])
    ):
        raise ValueError('Rust maximum drawdown open endpoint source differs')


class PerpetualDetailContractService:
    @staticmethod
    def _count_chart_bars(parquet, instrument, stream_id, window, has_sessions, start, end):
        """Cheap filtered count only; the following full pass validates every included bar."""
        count = 0
        column = 'session_label' if has_sessions else 'event_timestamp'
        for batch in parquet.iter_batches(batch_size=8192, columns=['symbol', 'execution_stream_id', column]):
            selected = batch.filter(pc.and_(pc.equal(batch.column('symbol'), instrument),
                                            pc.equal(batch.column('execution_stream_id'), stream_id)))
            if has_sessions:
                labels = selected.column(column)
                for raw in pc.unique(labels).to_pylist():
                    label = PerpetualDetailContractService._chart_session_label(raw)
                    if window['start'] <= label <= window['end']:
                        count += pc.sum(pc.cast(pc.equal(labels, raw), pa.int64())).as_py() or 0
            else:
                times = selected.column(column).cast(pa.timestamp('ns', tz='UTC')).cast(pa.int64())
                count += pc.sum(pc.cast(pc.and_(pc.greater(times, start), pc.less_equal(times, end)), pa.int64())).as_py() or 0
        return count

    SECTIONS = frozenset({'perpetual_account_history', 'perpetual_fills', 'perpetual_valuation_series', 'perpetual_orders', 'perpetual_trade_cycles'})
    MAX_PAGE_SIZE = 200
    MAX_RESPONSE_BYTES = 512 * 1024
    MAX_CHART_BYTES = 2 * 1024 * 1024
    MAX_CHART_BARS = 2_000
    MAX_CHART_MARKERS = 2_000
    # Only explicit cycle sorting retains matches; native scans retain one page.
    MAX_SORT_ROWS = 20_000
    MAX_SORT_BYTES = 32 * 1024 * 1024
    CYCLE_SORTS = frozenset({'native', 'entry_asc', 'entry_desc', 'net_realized_asc', 'net_realized_desc'})

    @classmethod
    def _cycle_query(cls, section, *, side=None, completed=None, entry_from_ns=None,
                     entry_to_ns=None, min_net_realized_atoms=None, sort_by=None):
        query = dict(side=side, completed=completed, entry_from_ns=entry_from_ns,
                     entry_to_ns=entry_to_ns, min_net_realized_atoms=min_net_realized_atoms, sort_by=sort_by)
        if section != 'perpetual_trade_cycles' and any(value is not None for value in query.values()):
            raise CashFinancialDetailError('perpetual_filter_section', 'cycle query parameters require perpetual_trade_cycles')
        if side is not None and side not in ('long', 'short'):
            raise CashFinancialDetailError('filter_invalid', 'side must be long or short')
        if isinstance(completed, str) and completed in ('true', 'false'):
            query['completed'] = completed == 'true'
        elif completed is not None and not isinstance(completed, bool):
            raise CashFinancialDetailError('filter_invalid', 'completed must be true or false')
        for key in ('entry_from_ns', 'entry_to_ns', 'min_net_realized_atoms'):
            value = query[key]
            if value is not None:
                if (not isinstance(value, str) or len(value) > 20 or not re.fullmatch(r'-?[0-9]+', value)
                    or not -(2**63) <= int(value) < 2**63):
                    raise CashFinancialDetailError('filter_invalid', f'{key} must be an exact signed i64 decimal string')
        if entry_from_ns is not None and entry_to_ns is not None and int(entry_from_ns) > int(entry_to_ns):
            raise CashFinancialDetailError('filter_invalid', 'entry_from_ns must not exceed entry_to_ns')
        if sort_by is not None and (not isinstance(sort_by, str) or sort_by not in cls.CYCLE_SORTS):
            raise CashFinancialDetailError('sort_invalid', 'unknown cycle sort order')
        return query

    @staticmethod
    def _validate_row(row, candidate_id):
        if row.get('Backtest_id') != candidate_id:
            raise CashFinancialDetailError('perpetual_row_identity', 'row belongs to different candidate')
        for key, value in row.items():
            if key.endswith(('_atoms', '_ns')) or key == 'sequence_decimal':
                if value is not None and (not isinstance(value, str) or not re.fullmatch(r'-?[0-9]+', value)):
                    raise CashFinancialDetailError('perpetual_money_invalid', 'exact financial or time field must remain a string')

    def __init__(self, registry: Any):
        self.registry = registry

    def _verified_wfa_parent_source(self, run_id, candidate_id, result):
        """Authenticate the committed child request and parent seal before following its source."""
        from backtester.EngineRequest_backtester import validate_engine_request
        from backtester.SavedBenchmark_backtester import _cash_wfa_parent_manifest
        from dataloader.market_data_bundle import MarketDataBundleV3
        store = self.registry.result_packages
        snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir']
        manifest = _cash_wfa_parent_manifest(self.registry, store, run_id, result, snapshot)
        if manifest is None:
            return None
        manifest = Path(str(manifest).removeprefix('\\\\?\\'))
        records = [a for a in store.load_committed(run_id)['artifacts'] if a.get('artifact_type') == 'engine_request_collection.v2']
        if len(records) != 1:
            raise ValueError('WFA child request collection is not unique')
        collection = (self.registry.app_paths['root'] / records[0]['relative_path']).resolve()
        collection.relative_to(snapshot.resolve())
        store.verify_artifact_path(run_id, collection)
        if collection.is_symlink() or Path(io_path(collection)).stat().st_size > 32*1024*1024:
            raise ValueError('WFA child request collection path or size invalid')
        requests = json.loads(read_text(collection, encoding='utf-8'))
        matches = [item for item in requests if item.get('strategy', {}).get('strategy_id') == candidate_id and item.get('request_hash') == result['request_hash']]
        if len(matches) != 1:
            raise ValueError('WFA child request identity differs')
        request = matches[0]
        validate_engine_request(request)
        if request['workflow'].get('run_scope') != 'validation_test_window' or request['simulation'].get('perpetual_execution_spec') != result['execution_spec']:
            raise ValueError('WFA child request scope or account differs')
        timing = result['summary']['display_timing']
        if request['workflow'].get('window') != {'history_start':timing['history_start'], 'start':timing['effective_score_start'], 'end':timing['effective_score_end']}:
            raise ValueError('WFA child request window differs')
        bundle = MarketDataBundleV3.open(io_path(manifest))
        if bundle.bundle_id != result['source_bundle_id'] or bundle.content_hash != result['source_content_hash']:
            raise ValueError('WFA parent bundle identity differs')
        bundle.validate_against_engine_request(request)
        parent = self.registry.load_registry_entry(run_id).get('parent_run_id')
        from utils.filename_utils import artifact_run_id_from_canonical_id
        if artifact_run_id_from_canonical_id(f"{parent}:{result['request_hash']}") != run_id:
            raise ValueError('WFA child owner differs from parent and request')
        return {'manifest_path': manifest, 'parent_run_id':parent, 'collection':collection}

    def load_source_audit(self, run_id):
        """Project the saved run lineage only; never follow its source locators."""
        from app.runtime.result_package import ResultPackageError
        unavailable = dict(available=False, reason='not_generated', scope='run')
        package = self.registry.result_packages
        try:
            manifest = package.load_committed(run_id)
            matches = [row for row in manifest['artifacts']
                       if row.get('artifact_type') == 'data_lineage_manifest_json']
            if not matches:
                return unavailable
            if len(matches) != 1 or matches[0].get('candidate_id'):
                raise ValueError('lineage must be uniquely published at run level')
            record = matches[0]
            if record['schema_version'] != '1.0':
                raise ValueError('lineage record schema differs')
            root = Path(self.registry.app_paths['root']).resolve()
            path = (root / record['relative_path']).resolve()
            path.relative_to(root)
            if not is_file(path):
                return unavailable
            if record['size_bytes'] > self.MAX_RESPONSE_BYTES:
                raise ValueError('saved lineage exceeds bounded JSON budget')
            verified = package.verify_artifact_path(run_id, path)
            content = read_bytes(path)
            if (len(content) != verified['size_bytes']
                or 'sha256:' + hashlib.sha256(content).hexdigest() != verified['content_hash']):
                raise ValueError('lineage changed after package verification')
            lineage = json.loads(content)
            if (not isinstance(lineage, dict) or lineage.get('run_id') != run_id
                or lineage.get('contract_id') != 'lo2cin4bt-app-data-lineage-manifest-v1'
                or lineage.get('schema_version') != '1.0'):
                raise ValueError('lineage run/contract/schema identity differs')
            audit = lineage['audit']
            # Historical lineage can declare coverage_level="indicator". Keep
            # that declaration; this projection's scope is still always run.
            if (lineage.get('lineage_status') not in ('complete', 'partial', 'unknown')
                or not isinstance(lineage.get('coverage_level'), str) or not lineage['coverage_level']
                or not isinstance(audit, dict)):
                raise ValueError('invalid lineage projection fields')
            for key in ('row_count', 'duplicate_timestamp_count'):
                if type(audit.get(key)) is not int or audit[key] < 0:
                    raise ValueError('invalid saved audit count')
            if (type(audit.get('missing_ratio')) not in (int, float) or not math.isfinite(audit['missing_ratio'])
                or audit['missing_ratio'] < 0 or type(audit.get('monotonic_time')) is not bool
                or type(audit.get('audit_available')) is not bool
                or not isinstance(audit.get('warnings'), list) or any(not isinstance(item, str) for item in audit['warnings'])):
                raise ValueError('invalid saved audit fields')
            if not isinstance(lineage.get('input_sources'), list):
                raise ValueError('invalid saved source list')
            sources = []
            for source in lineage['input_sources']:
                if not isinstance(source, dict):
                    raise ValueError('invalid saved source')
                projected_source = {key: source[key] for key in ('provider', 'symbols', 'calendar_id', 'requested_start', 'requested_end') if key in source}
                for key, value in projected_source.items():
                    if key == 'symbols':
                        if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
                            raise ValueError('invalid saved symbols')
                    elif value is not None and not isinstance(value, str):
                        raise ValueError('invalid saved source field')
                sources.append(projected_source)
            projected = dict(available=True, scope='run', run_id=run_id,
                candidate_audit_available=False,
                lineage_status=lineage['lineage_status'], coverage_level=lineage['coverage_level'],
                audit={key: audit[key] for key in ('row_count', 'missing_ratio', 'duplicate_timestamp_count', 'monotonic_time', 'audit_available')},
                coverage_audit_status='provided' if audit['audit_available'] else 'not_provided',
                input_sources=sources,
                warnings=audit['warnings'],
                seal_receipt=dict(available=False, reason='not_declared_in_lineage'))
            # In this schema neither legacy validity flags nor linked paths are
            # evidence about the current Rust candidate or a native seal receipt.
            if len(json.dumps(projected, allow_nan=False).encode('utf-8')) > self.MAX_RESPONSE_BYTES:
                raise ValueError('source audit projection exceeds response budget')
            return projected
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                return unavailable
            raise CandidateDetailContractError('perpetual_source_audit_invalid', 'saved run lineage failed package verification') from exc
        except Exception as exc:
            raise CandidateDetailContractError('perpetual_source_audit_invalid', 'saved run lineage failed identity/schema verification') from exc

    def load_summary(self, run_id, candidate_id, *, metadata, _trade_report_sources_only=False):
        package = self.registry.result_packages
        source_audit = self.load_source_audit(run_id)
        try:
            result = package.read_artifact(run_id, candidate_id, 'perpetual_backtest_result.v1')
            VALIDATOR.validate(result)
            if result['candidate_id'] != candidate_id:
                raise ValueError('candidate differs')
            if not source_audit.get('available'):
                bound = self._verified_wfa_parent_source(run_id, candidate_id, result)
                if bound is not None:
                    parent_audit = self.load_source_audit(bound['parent_run_id'])
                    if parent_audit.get('available'):
                        source_audit = {**parent_audit, 'scope':'parent_source', 'child_run_id':run_id}
            root = (self.registry.resolve_run_paths(run_id)['snapshot_dir'] / 'managed_artifacts').resolve()
            indexed = load_candidate_detail_index(metadata, managed_root=root, candidate_id=candidate_id)
            package.verify_artifact_path(run_id, Path(metadata['index_path']))
            if result.get('result_materialization') == 'summary_only':
                if candidate_id not in indexed.get('summary_refs', {}):
                    raise ValueError('Summary candidate has no verified current index record')
                return dict(schema_version='perpetual_detail.v1', result_type='usdt_perpetual',
                    run_id=run_id, backtest_id=candidate_id, result_materialization='summary_only', detail_available=False,
                    label=result['execution_spec']['account']['identity']['instrument'],
                    summary=result['summary'], execution_spec=result['execution_spec'], source_audit=source_audit)
            if set(indexed['tables']) != set(result['artifacts']):
                raise ValueError('native roles differ')
            for role, ref in result['artifacts'].items():
                # Amount report depends on cycles; its optional percentage reader
                # independently verifies fills/journal and fails that section closed.
                if _trade_report_sources_only and role != 'perpetual_trade_cycles':
                    continue
                kind = 'perpetual_' + role.removeprefix('perpetual_') + '.v1'
                record, path = package.require_candidate_artifact(run_id, candidate_id, (kind,))
                verified = package.verify_artifact_path(run_id, path)
                index_ref = indexed['tables'][role]
                if (Path(ref['path']).resolve() != path or Path(index_ref['path']).resolve() != path
                    or verified['content_hash'] != ref['sha256']
                    or record['row_count'] != ref['row_count']
                    or index_ref['row_count'] != ref['row_count']):
                    raise ValueError('native table binding differs')
            if not _trade_report_sources_only:
                _, journal = package.require_candidate_artifact(run_id, candidate_id, ('perpetual_account_journal.v1',))
                verified = package.verify_artifact_path(run_id, journal)
                if journal != Path(result['journal_path']).resolve() or verified['content_hash'] != result['journal_sha256']:
                    raise ValueError('native journal binding differs')
        except Exception as exc:
            raise CashFinancialDetailError('perpetual_artifact_invalid', 'committed perpetual summary failed verification') from exc
        return dict(schema_version='perpetual_detail.v1', result_type='usdt_perpetual',
                    run_id=run_id, backtest_id=candidate_id,
                    label=result['execution_spec']['account']['identity']['instrument'],
                    summary=result['summary'], execution_spec=result['execution_spec'], source_audit=source_audit)

    def load_trade_report(self, run_id, candidate_id, *, metadata):
        """Lazy full-table projection; Python does no trade statistics."""
        from runtime_transport.rust_core_bridge import run_perpetual_trade_report_via_cli
        try:
            summary = self.load_summary(run_id, candidate_id, metadata=metadata, _trade_report_sources_only=True)
            if summary.get('result_type') != 'usdt_perpetual':
                raise ValueError('trade report requires a verified perpetual candidate')
            account = summary['execution_spec']['account']
            currency, scale = account['identity']['base_currency'], account['scales']['money_scale']
            def unavailable(reason, source_hash=None):
                return dict(schema_version='perpetual_trade_report.v1', run_id=run_id, candidate_id=candidate_id,
                    source_hash=source_hash, scope='candidate', currency=currency, money_scale=scale,
                    available=False, reason=reason, capability_status='unavailable', statistics=None,
                    histogram_basis='net_realized_currency_amount', histogram=[],
                    positive_top_20_percent=None, concentration_reason=None, cycle_row_count=None,
                    positive_lorenz=None, positive_gini=None, positive_lorenz_reason=reason)
            if summary.get('result_materialization') == 'summary_only':
                return unavailable('summary_only_replay_required')
            declared = summary['summary'].get('trade_summary')
            if summary['summary'].get('closed_trade_statistics_available') is False:
                if declared is None or declared.get('available') is False:
                    return unavailable('original_account_receipt_projection_unavailable')
            package = self.registry.result_packages
            _, result_path = package.require_candidate_artifact(run_id, candidate_id, ('perpetual_backtest_result.v1',))
            package.verify_artifact_path(run_id, result_path)
            result = package.read_artifact(run_id, candidate_id, 'perpetual_backtest_result.v1')
            VALIDATOR.validate(result)
            if result['candidate_id'] != candidate_id or result['execution_spec']['account'] != account:
                raise ValueError('native report identity/scales differ from verified summary')
            if not isinstance(metadata, dict) or metadata.get('schema_version') != 'shared_matrix_artifact_metadata.v2':
                raise ValueError('canonical index metadata required')
            root = (self.registry.resolve_run_paths(run_id)['snapshot_dir'] / 'managed_artifacts').resolve()
            indexed = load_candidate_detail_index(metadata, managed_root=root, candidate_id=candidate_id)
            package.verify_artifact_path(run_id, Path(metadata['index_path']))
            section = 'perpetual_trade_cycles'
            record, path = package.require_candidate_artifact(run_id, candidate_id, (section + '.v1',))
            verified = package.verify_artifact_path(run_id, path)
            ref, index_ref = result['artifacts'][section], indexed['tables'][section]
            if (Path(ref['path']).resolve() != path or Path(index_ref['path']).resolve() != path
                or verified['content_hash'] != ref['sha256'] or record['row_count'] != ref['row_count']
                or index_ref['row_count'] != ref['row_count'] or record['schema_version'] != section + '.v1'):
                raise ValueError('native cycle package/result/index binding differs')
            parquet = pq.ParquetFile(io_path(path))
            if parquet.metadata.num_rows != record['row_count']:
                raise ValueError('native cycle row count differs')
            source_hash = verified['content_hash']
            if record['row_count'] > 20_000:
                return unavailable('cycle_budget_exceeded', source_hash)
            trade_summary = result['summary']['trade_summary']
            if trade_summary.get('available') is not True:
                raise ValueError('native trade summary is not available')
            expected = {key: trade_summary[key] for key in ('completed_count', 'winning_count', 'completed_net_realized_atoms')}
            cycles = []
            percentage_cycles = []
            for batch in parquet.iter_batches(batch_size=self.MAX_PAGE_SIZE):
                for row in batch.to_pylist():
                    self._validate_row(row, candidate_id)
                    if type(row['completed']) is not bool:
                        raise ValueError('native completion flag must be boolean')
                    self._chart_decimal(row['net_realized_atoms'])
                    cycles.append(dict(completed=row['completed'], net_realized_atoms=row['net_realized_atoms']))
                    percentage_cycles.append({key:row.get(key) for key in ('cycle_id','side','completed','opened_quantity_atoms','closed_quantity_atoms','net_realized_atoms','exit_time_ns')})
            if len(cycles) != record['row_count']:
                raise ValueError('native full-table scan row count differs')
            payload = dict(run_id=run_id, candidate_id=candidate_id, source_hash=source_hash,
                currency=currency, money_scale=scale, expected_summary=expected, cycles=cycles)
            from .perpetual_trade_evidence import load_percentage_evidence, validate_percentage_analysis
            payload['percentage_evidence'] = load_percentage_evidence(self,run_id,candidate_id,result,indexed,percentage_cycles,source_hash)
            response = run_perpetual_trade_report_via_cli(payload, timeout=30)
            identity = dict(schema_version='perpetual_trade_report.v1', run_id=run_id, candidate_id=candidate_id,
                source_hash=source_hash, scope='candidate', currency=currency, money_scale=scale,
                cycle_row_count=len(cycles))
            if (not isinstance(response, dict) or any(response.get(key) != value for key, value in identity.items())
                or type(response.get('money_scale')) is not int
                or type(response.get('cycle_row_count')) is not int
                or type(response.get('available')) is not bool or not isinstance(response.get('histogram'), list)
                or len(response['histogram']) > 20
                or len(json.dumps(response, allow_nan=False).encode('utf-8')) > self.MAX_RESPONSE_BYTES):
                raise ValueError('Rust trade report identity/shape/budget differs')
            if response['available']:
                stats = response.get('statistics')
                if not isinstance(stats, dict) or any(type(stats.get(key)) is not type(value) or stats.get(key) != value for key, value in expected.items()):
                    raise ValueError('Rust trade report summary differs')
                counts = [stats.get(key) for key in ('completed_count','open_count','winning_count','losing_count','breakeven_count')]
                if (any(type(n) is not int or n < 0 for n in counts)
                    or counts[0] + counts[1] != len(cycles) or sum(counts[2:]) != counts[0]):
                    raise ValueError('Rust full cycle/outcome counts differ')
                mean = stats.get('mean_pnl')
                if (counts[0] == 0 and mean is not None
                    or counts[0] > 0 and (not isinstance(mean,dict)
                        or mean.get('atoms_numerator') != stats.get('completed_net_realized_atoms')
                        or type(mean.get('completed_cycle_denominator')) is not int
                        or mean['completed_cycle_denominator'] != counts[0])):
                    raise ValueError('Rust exact mean amount denominator differs')
                curve, gini, reason = (response.get(key) for key in ('positive_lorenz','positive_gini','positive_lorenz_reason'))
                if stats['winning_count'] == 0:
                    if curve is not None or gini is not None or reason != 'no_positive_pnl':
                        raise ValueError('Rust positive Lorenz unavailable reason differs')
                else:
                    def unit(value):
                        return type(value) in (int,float) and math.isfinite(value) and 0 <= value <= 1
                    if (not isinstance(curve,dict) or reason is not None or not unit(gini)
                        or curve.get('population') != 'positive_completed_cycles_ascending_net_realized_atoms'
                        or type(curve.get('positive_cycle_count')) is not int or curve['positive_cycle_count'] != stats['winning_count']
                        or not isinstance(stats.get('positive_net_realized_atoms'),str)
                        or not re.fullmatch(r'[0-9]{1,39}',stats['positive_net_realized_atoms']) or int(stats['positive_net_realized_atoms']) <= 0
                        or curve.get('all_positive_atoms') != stats.get('positive_net_realized_atoms')):
                        raise ValueError('Rust positive Lorenz population/value differs')
                    points = curve.get('display_points')
                    if not isinstance(points,list) or not 2 <= len(points) <= 201:
                        raise ValueError('Rust positive Lorenz point budget differs')
                    prior_index, prior_x, prior_y = -1, -1, -1
                    for point in points:
                        if not isinstance(point,dict):
                            raise ValueError('Rust positive Lorenz point malformed')
                        index,x,y = (point.get(key) for key in ('positive_cycle_index','cycle_fraction','profit_fraction'))
                        if (type(index) is not int or not prior_index < index <= stats['winning_count']
                            or not unit(x) or not unit(y) or x <= prior_x or y < prior_y or y > x + 1e-12
                            or abs(x * stats['winning_count'] - index) > 1e-8):
                            raise ValueError('Rust positive Lorenz order/range differs')
                        prior_index,prior_x,prior_y = index,x,y
                    if (points[0] != dict(positive_cycle_index=0,cycle_fraction=0.0,profit_fraction=0.0)
                        or points[-1] != dict(positive_cycle_index=stats['winning_count'],cycle_fraction=1.0,profit_fraction=1.0)):
                        raise ValueError('Rust positive Lorenz endpoints differ')
            elif not isinstance(response.get('reason'), str) or not response['reason'] or response.get('statistics') is not None:
                raise ValueError('Rust unavailable trade report is malformed')
            validate_percentage_analysis(response.get('percentage_analysis'), payload['percentage_evidence'], expected['completed_count'], len(cycles))
            return response
        except (CashFinancialDetailError, CandidateDetailContractError):
            raise
        except Exception as exc:
            raise CashFinancialDetailError('perpetual_trade_report_invalid', 'saved native trade report failed verification') from exc

    def load_benchmark_report(self, run_id, candidate_id, *, metadata):
        from metricstracker.PerpetualBenchmarkReport_metricstracker import load_report
        try:
            self.load_summary(run_id, candidate_id, metadata=metadata)
            return load_report(self.registry, run_id, candidate_id)
        except Exception as exc:
            raise CashFinancialDetailError('perpetual_benchmark_report_invalid', 'saved account pair failed verification') from exc

    def load_equity_report(self, run_id, candidate_id, *, metadata):
        """Lazy verified full valuation scan; financial projection remains in Rust."""
        from runtime_transport.rust_core_bridge import run_perpetual_equity_report_via_cli
        try:
            summary = self.load_summary(run_id, candidate_id, metadata=metadata)
            if summary.get('result_type') != 'usdt_perpetual':
                raise ValueError('equity report requires a verified perpetual candidate')
            account = summary['execution_spec']['account']
            currency, scale = account['identity']['base_currency'], account['scales']['money_scale']
            def unavailable(reason, source_hash=None, row_count=0):
                return dict(schema_version='perpetual_equity_report.v1', run_id=run_id, candidate_id=candidate_id,
                    source_hash=source_hash, scope='candidate', currency=currency, money_scale=scale,
                    available=False, reason=reason, capability_status='unavailable', valuation_row_count=row_count,
                    definitions={}, statistics=None, months=[], years=[], maximum_drawdown_segment=None, recovery_segments=[],
                    recovery_segments_omitted_count=0, display_points=[])
            if summary.get('result_materialization') == 'summary_only':
                return unavailable('summary_only_replay_required')
            package = self.registry.result_packages
            _, result_path = package.require_candidate_artifact(run_id, candidate_id, ('perpetual_backtest_result.v1',))
            package.verify_artifact_path(run_id, result_path)
            result = package.read_artifact(run_id, candidate_id, 'perpetual_backtest_result.v1')
            VALIDATOR.validate(result)
            if result['candidate_id'] != candidate_id or result['execution_spec']['account'] != account:
                raise ValueError('native equity report identity/scales differ from verified summary')
            if not isinstance(metadata, dict) or metadata.get('schema_version') != 'shared_matrix_artifact_metadata.v2':
                raise ValueError('canonical index metadata required')
            root = (self.registry.resolve_run_paths(run_id)['snapshot_dir'] / 'managed_artifacts').resolve()
            indexed = load_candidate_detail_index(metadata, managed_root=root, candidate_id=candidate_id)
            package.verify_artifact_path(run_id, Path(metadata['index_path']))
            section = 'perpetual_valuation_series'
            if section not in result['artifacts']:
                return unavailable('not_generated')
            record, path = package.require_candidate_artifact(run_id, candidate_id, (section + '.v1',))
            verified = package.verify_artifact_path(run_id, path)
            ref, index_ref = result['artifacts'][section], indexed['tables'][section]
            if (Path(ref['path']).resolve() != path or Path(index_ref['path']).resolve() != path
                or verified['content_hash'] != ref['sha256'] or record['row_count'] != ref['row_count']
                or index_ref['row_count'] != ref['row_count'] or record['schema_version'] != section + '.v1'):
                raise ValueError('native valuation package/result/index binding differs')
            source_hash = verified['content_hash']
            self._chart_hash(source_hash)
            parquet = pq.ParquetFile(io_path(path))
            if parquet.metadata.num_rows != record['row_count']:
                raise ValueError('native valuation row count differs')
            if record['row_count'] > 200_000:
                return unavailable('valuation_budget_exceeded', source_hash, record['row_count'])
            valuations = []
            prior_time, prior_label = None, None
            columns = ['Backtest_id', 'observation_time_ns', 'session_label', 'opening_equity_anchor', 'equity_atoms']
            for batch in parquet.iter_batches(batch_size=self.MAX_PAGE_SIZE, columns=columns):
                for row in batch.to_pylist():
                    self._validate_row(row, candidate_id)
                    time = self._chart_decimal(row['observation_time_ns'])
                    self._chart_decimal(row['equity_atoms'])
                    label = self._chart_session_label(row['session_label'])
                    if (type(row['opening_equity_anchor']) is not bool
                        or row['opening_equity_anchor'] != (not valuations)
                        or (prior_time is not None and time < prior_time)
                        or (prior_label is not None and label < prior_label)):
                        raise ValueError('native valuation anchor/order differs')
                    prior_time, prior_label = time, label
                    valuations.append({key: row[key] for key in columns[1:]})
            if len(valuations) != record['row_count']:
                raise ValueError('native full valuation scan row count differs')
            position_intervals = dict(source_hash=None, intervals=None, unavailable_reason='complete_verified_position_intervals_not_generated')
            cycle_section = 'perpetual_trade_cycles'
            if cycle_section in result['artifacts'] and cycle_section in indexed['tables']:
                cr, cp = package.require_candidate_artifact(run_id, candidate_id, (cycle_section+'.v1',))
                cv = package.verify_artifact_path(run_id, cp)
                native_cycle, index_cycle = result['artifacts'][cycle_section], indexed['tables'][cycle_section]
                if (Path(native_cycle['path']).resolve()!=cp or Path(index_cycle['path']).resolve()!=cp
                    or cv['content_hash']!=native_cycle['sha256'] or cr['row_count']!=native_cycle['row_count']
                    or index_cycle['row_count']!=cr['row_count'] or cr['schema_version']!=cycle_section+'.v1'):
                    raise ValueError('exposure cycle package/result/index binding differs')
                if cr['row_count']>20000:
                    position_intervals['unavailable_reason']='cycle_budget_exceeded'
                else:
                    cycle_table=pq.ParquetFile(io_path(cp))
                    if cycle_table.metadata.num_rows!=cr['row_count']:
                        raise ValueError('exposure native cycle count differs')
                    intervals=[]
                    for batch in cycle_table.iter_batches(batch_size=self.MAX_PAGE_SIZE,
                        columns=['Backtest_id','instrument','cycle_id','entry_time_ns','exit_time_ns','completed']):
                        for row in batch.to_pylist():
                            self._validate_row(row,candidate_id)
                            if type(row['completed']) is not bool:
                                raise ValueError('exposure completion flag differs')
                            intervals.append({key:row[key] for key in ('instrument','cycle_id','entry_time_ns','exit_time_ns','completed')})
                    declared=result['summary'].get('trade_summary') or {}
                    if declared.get('available') is True:
                        if (len(intervals)!=cr['row_count']
                            or sum(row['completed'] for row in intervals)!=declared.get('completed_count')
                            or sum(not row['completed'] for row in intervals)!=declared.get('open_count')):
                            raise ValueError('exposure complete cycle summary differs')
                        position_intervals=dict(source_hash=cv['content_hash'],intervals=intervals,unavailable_reason=None)
            timing=result['summary'].get('display_timing') or {}
            start_date,end_date=timing.get('effective_score_start'),timing.get('effective_score_end')
            score_window=None
            if start_date and end_date:
                if len(valuations)<2 or valuations[1]['session_label']!=start_date[:10] or valuations[-1]['session_label']!=end_date[:10]:
                    raise ValueError('exposure formal score dates differ from native valuations')
                score_window=dict(start_time_ns=valuations[0]['observation_time_ns'],end_time_ns=valuations[-1]['observation_time_ns'])
            payload = dict(run_id=run_id, candidate_id=candidate_id, source_hash=source_hash,
                currency=currency, money_scale=scale, valuations=valuations,
                score_window=score_window, position_intervals=position_intervals)
            response = run_perpetual_equity_report_via_cli(payload, timeout=30)
            identity = dict(schema_version='perpetual_equity_report.v1', run_id=run_id, candidate_id=candidate_id,
                source_hash=source_hash, scope='candidate', currency=currency, money_scale=scale, valuation_row_count=len(valuations))
            if (not isinstance(response, dict) or any(type(response.get(key)) is not type(value) or response.get(key) != value for key, value in identity.items())
                or type(response.get('available')) is not bool
                or not isinstance(response.get('definitions'), dict)
                or not isinstance(response.get('display_points'), list) or len(response['display_points']) > 2_000
                or not isinstance(response.get('recovery_segments'), list) or len(response['recovery_segments']) > 20
                or any(not isinstance(response.get(key), list) for key in ('months', 'years'))
                or len(json.dumps(response, ensure_ascii=False, allow_nan=False).encode('utf-8')) > self.MAX_CHART_BYTES):
                raise ValueError('Rust equity report identity/shape/budget differs')
            if response['available']:
                stats = response.get('statistics')
                expected = dict(opening_equity_atoms=valuations[0]['equity_atoms'], terminal_equity_atoms=valuations[-1]['equity_atoms'],
                    start_time_ns=valuations[0]['observation_time_ns'], end_time_ns=valuations[-1]['observation_time_ns'])
                if not isinstance(stats, dict) or any(type(stats.get(key)) is not str or stats.get(key) != value for key, value in expected.items()):
                    raise ValueError('Rust equity report endpoints differ')
                total, recovered, omitted = stats.get('recovery_segment_count'), stats.get('recovered_segment_count'), response.get('recovery_segments_omitted_count')
                if (any(type(value) is not int or value < 0 for value in (total, recovered, omitted))
                    or recovered > total or total != len(response['recovery_segments']) + omitted):
                    raise ValueError('Rust recovery segment counts differ')
                def finite(value):
                    return type(value) in (int, float) and math.isfinite(value)
                def duration(value):
                    return (isinstance(value, str) and re.fullmatch(r'[0-9]{1,20}', value)
                            and int(value) <= 2**64 - 1)
                maximum, average = stats.get('maximum_drawdown'), stats.get('average_drawdown')
                if (maximum is not None and (not finite(maximum) or maximum > 0)
                    or (average is None) != (maximum is None)
                    or average is not None and (not finite(average) or average > 0 or average < maximum - 1e-12)
                    or stats.get('average_drawdown_reason') != ('no_positive_running_peak' if average is None else None)):
                    raise ValueError('Rust average drawdown value/reason invalid')
                recovery_reason = ('non_positive_opening_equity' if int(valuations[0]['equity_atoms']) <= 0
                                   else 'no_negative_drawdown' if maximum is None or maximum >= 0 else None)
                factor = stats.get('recovery_factor')
                if (stats.get('recovery_factor_reason') != recovery_reason
                    or (factor is None) != (recovery_reason is not None)
                    or factor is not None and not finite(factor)):
                    raise ValueError('Rust recovery factor value/reason invalid')
                p75, p90, longest = (stats.get(key) for key in ('recovered_duration_p75_ns', 'recovered_duration_p90_ns', 'longest_observed_duration_ns'))
                if (not duration(longest)
                    or stats.get('recovery_percentile_reason') != ('no_recovered_segments' if recovered == 0 else None)
                    or recovered == 0 and (p75 is not None or p90 is not None)
                    or recovered > 0 and (not duration(p75) or not duration(p90) or not int(p75) <= int(p90) <= int(longest))):
                    raise ValueError('Rust recovered duration percentiles invalid')
                validate_maximum_drawdown_segment(
                    response.get('maximum_drawdown_segment'), stats, valuations
                )
                for segment in response['recovery_segments']:
                    if (not isinstance(segment, dict) or not duration(segment.get('duration_ns'))
                        or int(segment['duration_ns']) > int(longest)
                        or segment.get('status') not in ('open', 'recovered')):
                        raise ValueError('Rust recovery segment duration/status invalid')
                    peak, first, end = (segment.get(key) for key in ('peak_row_index', 'first_underwater_row_index', 'recovery_row_index'))
                    if (type(peak) is not int or type(first) is not int or not 0 <= peak < first < len(valuations)
                        or segment.get('peak_time_ns') != valuations[peak]['observation_time_ns']):
                        raise ValueError('Rust recovery peak source differs')
                    if segment['status'] == 'recovered':
                        if (type(end) is not int or not first <= end < len(valuations)
                            or segment.get('recovery_time_ns') != valuations[end]['observation_time_ns']
                            or segment.get('observed_until_time_ns') != valuations[end]['observation_time_ns']):
                            raise ValueError('Rust recovered endpoint source differs')
                    elif (end is not None or segment.get('recovery_time_ns') is not None
                          or segment.get('observed_until_time_ns') != valuations[-1]['observation_time_ns']):
                        raise ValueError('Rust open recovery endpoint source differs')
                points = response['display_points']
                indices = [point.get('row_index') for point in points if isinstance(point, dict)]
                if (len(indices) != len(points) or not indices or any(type(index) is not int or not 0 <= index < len(valuations) for index in indices)
                    or indices != sorted(set(indices)) or indices[0] != 0 or indices[-1] != len(valuations) - 1
                    or stats.get('deepest_drawdown_row_index') is not None and stats['deepest_drawdown_row_index'] not in indices):
                    raise ValueError('Rust equity display indices differ')
                for point, index in zip(points, indices):
                    if any(type(point.get(key)) is not type(value) or point.get(key) != value for key, value in valuations[index].items()):
                        raise ValueError('Rust equity display source echo differs')
                if any(not isinstance(period, dict) or period.get('coverage') != 'observed' or period.get('partial') is not True
                       for period in response['months'] + response['years']):
                    raise ValueError('Rust observed period coverage differs')
            elif (not isinstance(response.get('reason'), str) or not response['reason'] or response.get('statistics') is not None
                  or response.get('maximum_drawdown_segment') is not None
                  or any(response[key] for key in ('display_points', 'recovery_segments', 'months', 'years'))):
                raise ValueError('Rust unavailable equity report is malformed')
            return response
        except (CashFinancialDetailError, CandidateDetailContractError):
            raise
        except Exception as exc:
            raise CashFinancialDetailError('perpetual_equity_report_invalid', 'saved native equity report failed verification') from exc

    def load_market_price_reference(self, run_id, candidate_id, *, metadata):
        """Lazy sealed-source verification only; both indices are computed in Rust."""
        import pandas as pd
        from dataloader.market_data_bundle import (MarketDataBundleV3,
            validate_market_data_bundle_v3_replay, _validate_v3_reference_requirements)
        from app.runtime.selected_replay import _verify_inputs
        from runtime_transport.rust_core_bridge import run_market_price_reference_via_cli
        try:
            def unavailable(reason):
                return dict(schema_version='market_price_reference.v1', run_id=run_id, candidate_id=candidate_id,
                    available=False, reason=reason, tradable=False, base=100, display_points=[],
                    definitions={'kind':'Non-tradable dimensionless market price reference; no benchmark costs modeled.'})
            summary = self.load_summary(run_id, candidate_id, metadata=metadata)
            if summary.get('result_type') != 'usdt_perpetual':
                raise ValueError('market reference requires a verified perpetual candidate')
            if summary.get('result_materialization') == 'summary_only':
                return unavailable('summary_only_replay_required')
            snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir'].resolve()
            config_path = snapshot / 'strategy_run.json'
            if not is_file(config_path):
                return unavailable('benchmark_config_missing')
            if config_path.is_symlink() or Path(io_path(config_path)).stat().st_size > self.MAX_CHART_BYTES:
                raise ValueError('saved config path or size invalid')
            config = json.loads(read_text(config_path, encoding='utf-8'))
            benchmark = config.get('data', {}).get('benchmark')
            if benchmark is None:
                return unavailable('benchmark_not_configured')
            if (not isinstance(benchmark, dict) or any(not isinstance(benchmark.get(k), str)
                or not benchmark[k].strip() for k in ('provider', 'symbol'))):
                raise ValueError('benchmark provider/symbol must be explicit')
            package = self.registry.result_packages
            _, result_path = package.require_candidate_artifact(run_id, candidate_id, ('perpetual_backtest_result.v1',))
            package.verify_artifact_path(run_id, result_path)
            result = package.read_artifact(run_id, candidate_id, 'perpetual_backtest_result.v1')
            VALIDATOR.validate(result)
            if result['candidate_id'] != candidate_id or result['execution_spec'] != summary['execution_spec']:
                raise ValueError('native reference candidate differs from verified summary')
            if not isinstance(metadata, dict) or metadata.get('schema_version') != 'shared_matrix_artifact_metadata.v2':
                raise ValueError('canonical candidate index required')
            indexed = load_candidate_detail_index(metadata, managed_root=(snapshot/'managed_artifacts').resolve(), candidate_id=candidate_id)
            package.verify_artifact_path(run_id, Path(metadata['index_path']))
            section = 'perpetual_valuation_series'
            if section not in result['artifacts']:
                return unavailable('valuation_not_generated')
            record, valuation_path = package.require_candidate_artifact(run_id, candidate_id, (section+'.v1',))
            verified = package.verify_artifact_path(run_id, valuation_path)
            ref, index_ref = result['artifacts'][section], indexed['tables'][section]
            if (Path(ref['path']).resolve() != valuation_path or Path(index_ref['path']).resolve() != valuation_path
                or verified['content_hash'] != ref['sha256'] or record['row_count'] != ref['row_count']
                or index_ref['row_count'] != ref['row_count'] or record['schema_version'] != section+'.v1'):
                raise ValueError('valuation package/result/index binding differs')
            self._chart_hash(verified['content_hash'])
            parquet = pq.ParquetFile(io_path(valuation_path))
            if parquet.metadata.num_rows != record['row_count']:
                raise ValueError('valuation row count differs')
            if record['row_count'] > 200_000:
                return unavailable('valuation_budget_exceeded')
            bundle_id, bundle_hash = result['source_bundle_id'], self._chart_hash(result['source_content_hash'])
            if bundle_id != 'mdbv3-sha256-'+bundle_hash:
                raise ValueError('native sealed bundle identity differs')
            manifest_path = snapshot/'market_data_bundle'/bundle_id/'manifest.json'
            reference_path = snapshot/'market_data_bundle_ref.json'
            entry = self.registry.load_registry_entry(run_id)
            parent_source = self._verified_wfa_parent_source(run_id, candidate_id, result)
            if parent_source is not None:
                manifest_path = parent_source['manifest_path']
                saved_ref = {'bundle_id':bundle_id, 'content_hash':bundle_hash}
                entry = {**entry, 'market_data_bundle_id':bundle_id, 'market_data_bundle_hash':bundle_hash,
                         'replay_request_collection':parent_source['collection'].relative_to(self.registry.app_paths['root'].resolve()).as_posix()}
            else:
                if not is_file(manifest_path) or not is_file(reference_path):
                    return unavailable('sealed_reference_missing')
                if manifest_path.is_symlink() or manifest_path.parent.is_symlink():
                    raise ValueError('sealed manifest symlink invalid')
                manifest_path.resolve().relative_to(snapshot)
                saved_ref = json.loads(read_text(reference_path, encoding='utf-8'))
            if any(item.get('bundle_id') != bundle_id or item.get('content_hash') != bundle_hash for item in [saved_ref]):
                raise ValueError('saved source reference identity differs')
            if entry.get('market_data_bundle_id') != bundle_id or entry.get('market_data_bundle_hash') != bundle_hash:
                raise ValueError('registry sealed source identity differs')
            manifest = json.loads(read_text(manifest_path, encoding='utf-8'))
            if manifest.get('bundle_id') != bundle_id or manifest.get('seal', {}).get('content_hash') != bundle_hash:
                raise ValueError('manifest candidate identity differs')
            matches = [s for s in manifest.get('reference_streams', []) if s.get('source', {}).get('provider_id') == benchmark['provider']
                       and s.get('source', {}).get('symbol') == benchmark['symbol']]
            if len(matches) != 1:
                return unavailable('benchmark_reference_missing' if not matches else 'benchmark_reference_ambiguous')
            stream = matches[0]
            spec = manifest.get('tables', {}).get('reference_rows', {}).get(stream.get('table'))
            if not isinstance(spec, dict):
                return unavailable('benchmark_reference_missing')
            if type(spec.get('row_count')) is not int or spec['row_count'] < 0:
                raise ValueError('reference row count invalid')
            if spec['row_count'] > 200_000:
                return unavailable('reference_budget_exceeded')
            reference_hash = self._chart_hash(spec['logical_rows_hash'])
            manifest = MarketDataBundleV3.open(io_path(manifest_path)).read_manifest()
            if entry.get('immutable_inputs'):
                _verify_inputs(self.registry, entry['immutable_inputs'])
            collection_name = entry.get('replay_request_collection')
            if not collection_name:
                return unavailable('candidate_request_binding_missing')
            relative = Path(collection_name)
            if relative.is_absolute() or '..' in relative.parts:
                raise ValueError('request collection escapes state root')
            collection = (self.registry.app_paths['root']/relative).resolve()
            collection.relative_to(snapshot)
            package.verify_artifact_path(run_id, collection)
            if collection.is_symlink() or Path(io_path(collection)).stat().st_size > 32*1024*1024:
                raise ValueError('request collection path or size invalid')
            requests = json.loads(read_text(collection, encoding='utf-8'))
            selected = [r for r in requests if r.get('strategy', {}).get('strategy_id') == candidate_id
                        and r.get('request_hash') == result['request_hash']]
            if len(selected) != 1 or selected[0]['simulation']['perpetual_execution_spec'] != result['execution_spec']:
                raise ValueError('candidate request identity differs')
            requirements = selected[0]['data_requirements']
            requested = requirements.get('benchmark') or {}
            if requested.get('provider', requested.get('provider_id')) != benchmark['provider'] or requested.get('symbol') != benchmark['symbol']:
                raise ValueError('saved config benchmark differs from authenticated candidate request')
            _validate_v3_reference_requirements(manifest=manifest, requirements=requirements)
            max_age = pd.Timedelta(stream['availability_identity']['max_age']).value
            self._chart_decimal(str(max_age))
            if max_age < 0 or stream['feature_identity']['field'] != 'close':
                raise ValueError('unsupported reference field or max age')
            relative = Path(spec['path'])
            if relative.is_absolute() or '..' in relative.parts:
                raise ValueError('reference table escapes sealed bundle')
            path = (manifest_path.parent/relative).resolve()
            path.relative_to(manifest_path.parent.resolve())
            if path.is_symlink():
                raise ValueError('reference table symlink invalid')
            reference = pq.ParquetFile(io_path(path))
            if reference.metadata.num_rows != spec['row_count'] or reference.schema_arrow.names != [f['name'] for f in spec['ordered_fields']]:
                raise ValueError('reference file row count/columns differ')
            # The existing Rust replay validates the seal descriptor and actual
            # Parquet logical row hashes. No Python reimplementation of sealing.
            replay = validate_market_data_bundle_v3_replay(manifest, Path(io_path(manifest_path.parent)), batch_rows=200, timeout=30)
            if replay.get('status') != 'pass' or replay.get('bundle_id') != bundle_id or replay.get('content_hash') != bundle_hash:
                raise ValueError('sealed reference logical hash verification failed')
            valuations, references = [], []
            previous_time, previous_label = None, None
            columns = ['Backtest_id','observation_time_ns','session_label','opening_equity_anchor','equity_atoms']
            for batch in parquet.iter_batches(batch_size=200, columns=columns):
                for row in batch.to_pylist():
                    self._validate_row(row, candidate_id)
                    time = self._chart_decimal(row['observation_time_ns'])
                    self._chart_decimal(row['equity_atoms'])
                    label = self._chart_session_label(row['session_label'])
                    if (type(row['opening_equity_anchor']) is not bool or row['opening_equity_anchor'] != (not valuations)
                        or previous_time is not None and time < previous_time or previous_label is not None and label < previous_label):
                        raise ValueError('valuation anchor/order differs')
                    previous_time, previous_label = time, label
                    valuations.append({key:row[key] for key in columns[1:]})
            previous = None
            for batch in reference.iter_batches(batch_size=200):
                event = batch.column(batch.schema.get_field_index('event_timestamp')).cast(pa.timestamp('ns',tz='UTC')).cast(pa.int64()).to_pylist()
                available = batch.column(batch.schema.get_field_index('available_timestamp')).cast(pa.timestamp('ns',tz='UTC')).cast(pa.int64()).to_pylist()
                for row, ev, av in zip(batch.to_pylist(), event, available):
                    label = self._chart_session_label(row['source_session_label'])
                    if (row['feature_id'] != stream['feature_id'] or row['symbol'] != benchmark['symbol']
                        or type(ev) is not int or type(av) is not int or ev > av
                        or previous is not None and (av,ev) <= previous
                        or type(row['value']) not in (int,float) or not math.isfinite(row['value']) or row['value'] <= 0):
                        raise ValueError('reference row identity/time/value invalid')
                    previous = (av,ev)
                    references.append(dict(event_time_ns=str(ev),available_time_ns=str(av),source_session_label=label,value=row['value']))
            if len(valuations) != record['row_count'] or len(references) != spec['row_count']:
                raise ValueError('full source scan counts differ')
            payload = dict(run_id=run_id,candidate_id=candidate_id,valuation_source_hash=verified['content_hash'],
                reference_source_hash=reference_hash,feature_id=stream['feature_id'],provider=benchmark['provider'],symbol=benchmark['symbol'],
                max_age_ns=str(max_age),valuations=valuations,references=references)
            response = run_market_price_reference_via_cli(payload, timeout=30)
            expected = {key:payload[key] for key in ('run_id','candidate_id','valuation_source_hash','reference_source_hash','feature_id','provider','symbol','max_age_ns')}
            expected.update(schema_version='market_price_reference.v1',tradable=False,base=100,
                valuation_row_count=len(valuations),reference_row_count=len(references))
            if (not isinstance(response, dict) or any(type(response.get(k)) is not type(v) or response.get(k) != v for k,v in expected.items())
                or type(response.get('available')) is not bool or not isinstance(response.get('definitions'),dict)
                or not isinstance(response.get('display_points'),list) or len(response['display_points']) > 2000
                or len(json.dumps(response,ensure_ascii=False,allow_nan=False).encode()) > self.MAX_CHART_BYTES):
                raise ValueError('Rust market reference identity/shape/budget differs')
            for key in ('common_count','missing_count'):
                if type(response.get(key)) is not int or not 0 <= response[key] <= len(valuations):
                    raise ValueError('Rust source counts invalid')
            if response['available']:
                points = response['display_points']
                indices = [p.get('row_index') for p in points if isinstance(p,dict)]
                if (not points or len(indices)!=len(points) or any(type(i) is not int or not 0<=i<len(valuations) for i in indices)
                    or indices != sorted(set(indices)) or indices[0]!=0 or indices[-1]!=len(valuations)-1
                    or response['common_count']+response['missing_count']!=len(valuations)):
                    raise ValueError('Rust market reference sample/counts invalid')
                for point,index in zip(points,indices):
                    if point.get('observation_time_ns')!=valuations[index]['observation_time_ns'] or point.get('session_label')!=valuations[index]['session_label']:
                        raise ValueError('Rust market reference point source differs')
                    j=point.get('reference_row_index')
                    if j is not None and (type(j) is not int or not 0<=j<len(references)):
                        raise ValueError('Rust reference index invalid')
                    if (type(point.get('missing_rows_before')) is not int or point['missing_rows_before']<0
                        or any(v is not None and (type(v) not in (int,float) or not math.isfinite(v)) for v in (point.get('market_index'),point.get('strategy_index')))):
                        raise ValueError('Rust market reference point malformed')
            elif not isinstance(response.get('reason'),str) or not response['reason'] or response['display_points']:
                raise ValueError('Rust unavailable market reference malformed')
            return response
        except (CashFinancialDetailError, CandidateDetailContractError):
            raise
        except Exception as exc:
            raise CashFinancialDetailError('market_price_reference_invalid','saved market reference failed verification') from exc

    @staticmethod
    def _chart_hash(value):
        if not isinstance(value, str) or not re.fullmatch(r'(?:sha256:)?[0-9a-fA-F]{64}', value):
            raise ValueError('invalid chart source hash')
        return value.removeprefix('sha256:')

    @staticmethod
    def _chart_decimal(value):
        if not isinstance(value, str) or not re.fullmatch(r'-?[0-9]{1,19}', value) or not -(2**63) <= int(value) < 2**63:
            raise ValueError('chart timestamp/atoms must be exact i64 strings')
        return int(value)

    @staticmethod
    def _chart_session_label(value):
        from datetime import date
        if not isinstance(value, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', value) or date.fromisoformat(value).isoformat() != value:
            raise ValueError('workflow window requires canonical YYYY-MM-DD session labels')
        return value

    def _chart_sessions(self, manifest, bundle_root, window):
        """Use the sealed calendar table, never an assumed timezone/day length."""
        history, first, last = (self._chart_session_label(window.get(key)) for key in ('history_start', 'start', 'end'))
        if not history <= first <= last:
            raise ValueError('workflow window requires history_start <= start <= end')
        name = manifest['execution_stream'].get('session_window_table')
        spec = manifest['tables'].get('session_windows', {}).get(name)
        if not isinstance(spec, dict):
            raise ValueError('selected execution session table is missing')
        relative = Path(spec['path'])
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError('session table escapes sealed bundle')
        path = (bundle_root / relative).resolve()
        path.relative_to(bundle_root.resolve())
        if path.is_symlink():
            raise ValueError('session table must not be a symlink')
        parquet = pq.ParquetFile(io_path(path))
        if parquet.metadata.num_rows != spec['row_count']:
            raise ValueError('sealed session row count differs')
        selected = {}
        previous = None
        for batch in parquet.iter_batches(batch_size=200, columns=['session_label', 'open_timestamp', 'close_timestamp']):
            labels = batch.column(batch.schema.get_field_index('session_label')).to_pylist()
            opens = batch.column(batch.schema.get_field_index('open_timestamp')).cast(pa.timestamp('ns', tz='UTC')).cast(pa.int64()).to_pylist()
            closes = batch.column(batch.schema.get_field_index('close_timestamp')).cast(pa.timestamp('ns', tz='UTC')).cast(pa.int64()).to_pylist()
            for label, opened, closed in zip(labels, opens, closes):
                label = self._chart_session_label(label)
                if (not isinstance(opened, int) or not isinstance(closed, int) or opened >= closed
                    or previous is not None and (label <= previous[0] or opened < previous[1])):
                    raise ValueError('sealed sessions are unordered or have invalid boundaries')
                previous = (label, closed)
                if first <= label <= last:
                    if len(selected) >= 100_000:
                        raise ValueError('selected session table exceeds bounded read budget')
                    selected[label] = (opened, closed)
        if first not in selected or last not in selected:
            raise ValueError('selected start/end session is missing from sealed calendar')
        return selected

    def load_price_chart(self, run_id, candidate_id, *, metadata):
        """Verify immutable inputs, merge display OHLC, then use the Rust projector."""
        import pandas as pd
        from datetime import datetime, timezone
        from backtester.EngineRequest_backtester import validate_engine_request
        from dataloader.market_data_bundle import MarketDataBundleV3, validate_market_data_bundle_v3_replay, _execution_bar_duration
        from app.runtime.selected_replay import _verify_inputs
        from runtime_transport.rust_core_bridge import run_plot_bundle_via_cli

        try:
            summary = self.load_summary(run_id, candidate_id, metadata=metadata)
            if summary.get('result_materialization') == 'summary_only':
                return dict(available=False, reason='summary_only')
            package = self.registry.result_packages
            result_record, result_path = package.require_candidate_artifact(run_id, candidate_id, ('perpetual_backtest_result.v1',))
            result = package.read_artifact(run_id, candidate_id, 'perpetual_backtest_result.v1')
            snapshot = self.registry.resolve_run_paths(run_id)['snapshot_dir'].resolve()
            entry = self.registry.load_registry_entry(run_id)
            bundle_id, source_hash = result['source_bundle_id'], self._chart_hash(result['source_content_hash'])
            if not re.fullmatch(r'mdbv3-sha256-[0-9a-fA-F]{64}', bundle_id):
                raise ValueError('invalid sealed bundle identity')
            manifest_path = snapshot / 'market_data_bundle' / bundle_id / 'manifest.json'
            ref_path = snapshot / 'market_data_bundle_ref.json'
            parent_source = self._verified_wfa_parent_source(run_id, candidate_id, result)
            if parent_source is not None:
                manifest_path = parent_source['manifest_path']
                ref = {'bundle_id':bundle_id, 'content_hash':source_hash}
                entry = {**entry, 'market_data_bundle_id':bundle_id, 'market_data_bundle_hash':source_hash,
                         'replay_request_collection':parent_source['collection'].relative_to(self.registry.app_paths['root'].resolve()).as_posix()}
            else:
                if not is_file(manifest_path) and not is_file(ref_path):
                    return dict(available=False, reason='not_generated')
                manifest_path.resolve().relative_to(snapshot)
                if manifest_path.is_symlink() or manifest_path.parent.is_symlink():
                    raise ValueError('sealed source must not be a symlink')
                ref = json.loads(read_text(ref_path, encoding='utf-8'))
            provenance = entry.get('immutable_provenance') or {}
            if (ref.get('bundle_id') != bundle_id or ref.get('content_hash') != source_hash
                or entry.get('market_data_bundle_id') != bundle_id or entry.get('market_data_bundle_hash') != source_hash
                or provenance.get('source_bundle_id', bundle_id) != bundle_id
                or provenance.get('source_content_hash', source_hash) != source_hash):
                raise ValueError('result, registry and source reference identities differ')
            # Ref absolute paths are deliberately ignored. Only this run's fixed
            # relative manifest may be opened, even when a saved path is stale.
            bundle = MarketDataBundleV3.open(io_path(manifest_path))
            manifest = bundle.read_manifest()
            if manifest['bundle_id'] != bundle_id or manifest['seal']['content_hash'] != source_hash:
                raise ValueError('sealed manifest identity differs from native candidate')
            if entry.get('immutable_inputs'):
                _verify_inputs(self.registry, entry['immutable_inputs'])
            account = result['execution_spec']['account']
            if account['identity']['candidate_id'] != candidate_id:
                raise ValueError('native account candidate differs')
            instrument = account['identity']['instrument']
            stream = manifest['execution_stream']
            semantics = stream['timestamp_semantics']
            if (stream.get('market_type') != 'usdt_perpetual' or instrument not in stream['symbols']
                or semantics.get('timestamp_convention') != 'bar_close'
                or semantics.get('interval_boundary') != 'left_open_right_closed'
                or semantics.get('availability_policy') != 'bar_close'):
                raise ValueError('unsupported execution source or timestamp semantics')
            sources = [self._chart_hash(result_record['content_hash']), source_hash]
            refs = [result_path.relative_to(snapshot).as_posix(), (manifest_path.relative_to(self.registry.app_paths['root'].resolve()) if parent_source is not None else manifest_path.relative_to(snapshot)).as_posix()]
            # A collection is authenticated before selecting exactly one matching
            # candidate+request_hash. Never borrow a sibling's bound request.
            collection_name = entry.get('replay_request_collection')
            window = None
            if collection_name:
                relative = Path(collection_name)
                if relative.is_absolute() or '..' in relative.parts:
                    raise ValueError('request collection escapes app root')
                collection = (self.registry.app_paths['root'] / relative).resolve()
                collection.relative_to(snapshot)
                record = package.verify_artifact_path(run_id, collection)
                if Path(io_path(collection)).stat().st_size > 32 * 1024 * 1024:
                    raise ValueError('request collection exceeds bounded read budget')
                requests = json.loads(read_text(collection, encoding='utf-8'))
                matches = [request for request in requests if request.get('strategy', {}).get('strategy_id') == candidate_id
                           and request.get('request_hash') == result['request_hash']]
                if len(matches) != 1:
                    raise ValueError('candidate request identity is not unique')
                request = matches[0]
                validate_engine_request(request)
                if request['simulation']['perpetual_execution_spec'] != result['execution_spec']:
                    raise ValueError('candidate execution spec differs')
                binding = request['strategy']['stream_binding']['execution_stream_id']
                if binding != stream['stream_id']:
                    raise ValueError('candidate execution stream differs')
                window = request.get('workflow', {}).get('window')
                start_text = request['data_requirements'].get('start_date')
                end_text = request['data_requirements'].get('end_date')
                sources.append(self._chart_hash(record['content_hash']))
                refs.append(collection.relative_to(snapshot).as_posix())
            else:
                timing = result['summary'].get('display_timing') or {}
                start_text, end_text = timing.get('effective_score_start'), timing.get('effective_score_end')
                if not start_text or not end_text:
                    return dict(available=False, reason='not_generated')
            def timestamp(value):
                value = pd.Timestamp(value)
                if value.tzinfo is None:
                    raise ValueError('candidate window requires explicit timezone; session-date timing unsupported')
                return value.value
            sessions = self._chart_sessions(manifest, manifest_path.parent, window) if window is not None else None
            if sessions is not None:
                start, end = sessions[window['start']][0], sessions[window['end']][1]
            else:
                start, end = timestamp(start_text), timestamp(end_text)
            if start >= end:
                raise ValueError('invalid candidate source window')
            session_ranges = list(sessions.values()) if sessions else []
            session_opens = [bounds[0] for bounds in session_ranges]
            day_bar = stream['bar_spec'].get('unit') == 'day'
            duration_ns = int(_execution_bar_duration(stream['bar_spec']).value) if sessions is not None and not day_bar else None
            replay = validate_market_data_bundle_v3_replay(manifest, Path(io_path(manifest_path.parent)), batch_rows=200, timeout=30)
            if replay.get('status') != 'pass' or replay.get('bundle_id') != bundle_id or replay.get('content_hash') != source_hash:
                raise ValueError('sealed source replay did not verify candidate identity')
            digest = hashlib.sha256()
            with open(io_path(manifest_path), 'rb') as handle:
                for block in iter(lambda: handle.read(1024 * 1024), b''):
                    digest.update(block)
            sources.append(digest.hexdigest())
            table_path = (manifest_path.parent / manifest['tables']['execution_rows']['path']).resolve()
            table_path.relative_to(manifest_path.parent.resolve())
            if table_path.is_symlink():
                raise ValueError('execution table must not be a symlink')
            parquet = pq.ParquetFile(io_path(table_path))
            if parquet.metadata.num_rows != manifest['tables']['execution_rows']['row_count']:
                raise ValueError('sealed execution row count differs')
            def bars():
                previous = None
                for batch in parquet.iter_batches(batch_size=200, columns=['execution_stream_id', 'symbol', 'session_label', 'event_timestamp', 'available_timestamp', 'open', 'high', 'low', 'close']):
                    times = batch.column(batch.schema.get_field_index('event_timestamp')).cast(pa.timestamp('ns', tz='UTC')).cast(pa.int64()).to_pylist()
                    available = batch.column(batch.schema.get_field_index('available_timestamp')).cast(pa.timestamp('ns', tz='UTC')).cast(pa.int64()).to_pylist()
                    for row, ns, available_ns in zip(batch.to_pylist(), times, available):
                        if row['symbol'] != instrument or row['execution_stream_id'] != stream['stream_id']:
                            continue
                        if not isinstance(ns, int):
                            raise ValueError('invalid execution event timestamp')
                        if sessions is not None:
                            label = self._chart_session_label(row['session_label'])
                            if not window['start'] <= label <= window['end']:
                                continue
                            bounds = sessions.get(label)
                            if bounds is None or not isinstance(available_ns, int):
                                raise ValueError('execution bar lies outside its sealed session boundaries')
                            opened_ns = bounds[0] if day_bar else ns - duration_ns
                            if not bounds[0] <= opened_ns < ns <= available_ns <= bounds[1]:
                                raise ValueError('execution bar lies outside its sealed session boundaries')
                            row['_open_ns'], row['_available_ns'] = opened_ns, available_ns
                        elif not start < ns <= end:
                            continue
                        if previous is not None and ns <= previous:
                            raise ValueError('execution bars are not strictly ordered')
                        prices = [row[key] for key in ('open', 'high', 'low', 'close')]
                        if any(not isinstance(value, (float, int)) or not math.isfinite(value) for value in prices):
                            raise ValueError('invalid execution OHLC')
                        previous = ns
                        yield ns, row
            # Count only routing/window columns, then validate OHLC/time exactly once.
            count = self._count_chart_bars(parquet, instrument, stream['stream_id'], window, sessions is not None, start, end)
            execution_start, execution_end = None, None
            if count == 0:
                raise ValueError('candidate window has no sealed execution bars')
            size = (count + self.MAX_CHART_BARS - 1) // self.MAX_CHART_BARS
            display = []
            validated_count = 0
            for ns, row in bars():
                validated_count += 1
                if sessions is not None:
                    if execution_start is None:
                        execution_start = row['_open_ns']
                    execution_end = row['_available_ns']
                if not display or display[-1]['source_row_count'] == size:
                    display.append(dict(start_time_ns=str(ns), end_time_ns=str(ns), open=row['open'], high=row['high'], low=row['low'], close=row['close'], source_row_count=1))
                else:
                    bar = display[-1]
                    bar.update(end_time_ns=str(ns), high=max(bar['high'], row['high']), low=min(bar['low'], row['low']), close=row['close'], source_row_count=bar['source_row_count'] + 1)
            if validated_count != count:
                raise ValueError('sealed execution rows changed during chart read')
            fill_record, fill_path = package.require_candidate_artifact(run_id, candidate_id, ('perpetual_fills.v1',))
            verified = package.verify_artifact_path(run_id, fill_path)
            if verified['content_hash'] != result['artifacts']['perpetual_fills']['sha256']:
                raise ValueError('native fills hash differs')
            fills = pq.ParquetFile(io_path(fill_path))
            fill_count = fill_record['row_count']
            if fills.metadata.num_rows != fill_count or result['summary']['actual_fills'] != fill_count:
                raise ValueError('native fill count differs')
            kept = min(fill_count, self.MAX_CHART_MARKERS)
            indices = set(range(fill_count)) if fill_count <= self.MAX_CHART_MARKERS else {i * (fill_count - 1) // (kept - 1) for i in range(kept)}
            markers = []
            scanned = 0
            for batch in fills.iter_batches(batch_size=200):
                for row in batch.to_pylist():
                    self._validate_row(row, candidate_id)
                    ns = self._chart_decimal(row.get('event_time_ns'))
                    self._chart_decimal(row.get('price_atoms'))
                    if sessions is not None:
                        from bisect import bisect_right
                        position = bisect_right(session_opens, ns) - 1
                        in_window = position >= 0 and ns <= session_ranges[position][1] and execution_start <= ns <= execution_end
                    else:
                        in_window = start <= ns <= end
                    if not in_window or not isinstance(row.get('fill_id'), str) or not row['fill_id'] or not row.get('side'):
                        raise ValueError('native fill identity or window differs')
                    if scanned in indices:
                        markers.append({key: row[key] for key in ('fill_id', 'event_time_ns', 'price_atoms', 'side', 'order_id', 'cycle_id', 'open_cycle_id', 'close_cycle_id') if row.get(key) is not None})
                    scanned += 1
            if scanned != fill_count:
                raise ValueError('native fill table changed during read')
            sources.append(self._chart_hash(verified['content_hash']))
            refs.append(fill_path.relative_to(snapshot).as_posix())
            chart = dict(candidate_id=candidate_id, instrument=instrument, price_scale=account['scales']['price_scale'],
                source=dict(bundle_id=bundle_id, content_hash=source_hash), original_bar_count=count, displayed_bar_count=len(display),
                original_fill_count=fill_count, displayed_fill_count=len(markers),
                display_mode=('aggregated_bars' if size > 1 else 'native_bars') + ('_sampled_markers' if kept < fill_count else '_all_markers'),
                bars=display, markers=markers)
            payload = dict(run_id=run_id, chart_type='perpetual_price', title=instrument, x_axis='UTC', y_axis='Price',
                generated_at=datetime.now(timezone.utc).isoformat(), source_hashes=sources, artifact_source_refs=refs,
                series=[dict(series_id=candidate_id, label=instrument, x=[pd.Timestamp(int(bar['end_time_ns']), tz='UTC').isoformat() for bar in display], y=[bar['close'] for bar in display])], price_chart=chart)
            if len(json.dumps(payload, allow_nan=False).encode()) > self.MAX_CHART_BYTES:
                raise CashFinancialDetailError('perpetual_chart_budget', 'price chart exceeds 2 MiB display budget')
            response = run_plot_bundle_via_cli(payload, timeout=30)
            if (response.get('schema_version') != 'plot_bundle.v1' or response.get('price_chart') != chart
                or response.get('source_hashes') != sources or response.get('artifact_source_refs') != refs
                or response.get('run_id') != run_id or response.get('chart_type') != 'perpetual_price'):
                raise ValueError('Rust price chart projection identity differs')
            if len(json.dumps(response, allow_nan=False).encode()) > self.MAX_CHART_BYTES:
                raise CashFinancialDetailError('perpetual_chart_budget', 'price chart exceeds 2 MiB display budget')
            return response
        except CashFinancialDetailError:
            raise
        except Exception as exc:
            raise CashFinancialDetailError('perpetual_chart_invalid', f'verified perpetual price source unavailable: {exc}') from exc

    @staticmethod
    def _offset(cursor, identity):
        if cursor is None:
            return 0
        try:
            if not isinstance(cursor, str) or len(cursor) > 4096:
                raise ValueError('cursor bounds')
            payload = json.loads(base64.b64decode(cursor, altchars=b'-_', validate=True))
            if not isinstance(payload, dict):
                raise ValueError('cursor object')
        except (ValueError, TypeError, UnicodeError) as exc:
            raise CashFinancialDetailError('cursor_invalid', 'invalid perpetual cursor') from exc
        if any(payload.get(key) != value for key, value in identity.items()):
            raise CashFinancialDetailError('cursor_identity', 'cursor belongs to different result data')
        offset = payload.get('offset')
        if isinstance(offset, bool) or not isinstance(offset, int) or offset < 0:
            raise CashFinancialDetailError('cursor_invalid', 'offset must be a nonnegative integer')
        return offset

    def load_page(self, run_id, candidate_id, section, *, metadata, cursor=None, page_size=50, order_id=None, cycle_id=None, time_ns=None, fill_id=None,
                  side=None, completed=None, entry_from_ns=None, entry_to_ns=None, min_net_realized_atoms=None, sort_by=None):
        if isinstance(page_size, bool) or not isinstance(page_size, int) or not 1 <= page_size <= self.MAX_PAGE_SIZE:
            raise CashFinancialDetailError('page_size', 'perpetual page_size must be 1..200')
        if section not in self.SECTIONS:
            raise CashFinancialDetailError('section_invalid', 'unknown perpetual section')
        if fill_id is not None and section != 'perpetual_fills':
            raise CashFinancialDetailError('perpetual_filter_section', 'fill_id requires perpetual_fills')
        cycle_query = self._cycle_query(section, side=side, completed=completed, entry_from_ns=entry_from_ns,
            entry_to_ns=entry_to_ns, min_net_realized_atoms=min_net_realized_atoms, sort_by=sort_by)
        package = self.registry.result_packages
        try:
            result_record, result_path = package.require_candidate_artifact(
                run_id, candidate_id, ('perpetual_backtest_result.v1',))
            result = package.read_artifact(run_id, candidate_id, 'perpetual_backtest_result.v1')
            VALIDATOR.validate(result)
            if result['candidate_id'] != candidate_id:
                raise ValueError('candidate differs')
            root = (self.registry.resolve_run_paths(run_id)['snapshot_dir'] / 'managed_artifacts').resolve()
            if not isinstance(metadata, dict) or metadata.get('schema_version') != 'shared_matrix_artifact_metadata.v2':
                raise ValueError('canonical index metadata required')
            indexed = load_candidate_detail_index(metadata, managed_root=root, candidate_id=candidate_id)
            index_record = package.verify_artifact_path(run_id, Path(metadata['index_path']))
            if section in {'perpetual_orders', 'perpetual_trade_cycles'} and section not in result['artifacts']:
                if result['summary']['closed_trade_statistics_available'] is False and 'trade_summary' not in result['summary']:
                    return dict(available=False, reason='original_account_receipt_projection_unavailable', rows=[])
                raise ValueError('declared native projection table missing')
            record, path = package.require_candidate_artifact(run_id, candidate_id, (section + '.v1',))
            verified = package.verify_artifact_path(run_id, path)
            ref = result['artifacts'][section]
            index_ref = indexed['tables'][section]
            if (Path(ref['path']).resolve() != path or Path(index_ref['path']).resolve() != path
                or verified['content_hash'] != ref['sha256']
                or record['row_count'] != ref['row_count']
                or index_ref['row_count'] != ref['row_count']
                or record['schema_version'] != section + '.v1'):
                raise ValueError('native table, package and index differ')
        except Exception as exc:
            raise CashFinancialDetailError('perpetual_artifact_invalid', 'committed perpetual source failed verification') from exc
        identity = dict(run_id=run_id, candidate_id=candidate_id, section=section,
                        artifact_hash=verified['content_hash'], index_hash=index_record['content_hash'],
                        result_hash=result_record['content_hash'])
        filters = {key:value for key,value in {'order_id':order_id,'cycle_id':cycle_id,'time_ns':time_ns,'fill_id':fill_id}.items() if value is not None}
        if any(not isinstance(value,str) or not value or len(value)>4096 for value in filters.values()):
            raise CashFinancialDetailError('filter_invalid', 'stable identity filter is invalid')
        # Fixed keys also detect removed filters. Missing keys in an old default
        # cursor still compare equal to None, preserving the legacy native read.
        identity.update(order_id=order_id, cycle_id=cycle_id, time_ns=time_ns, fill_id=fill_id, **cycle_query)
        offset = self._offset(cursor, identity)
        total = record['row_count']
        if offset > total:
            raise CashFinancialDetailError('cursor_invalid', 'cursor exceeds committed row count')
        rows = []
        consumed = 0
        parquet = pq.ParquetFile(io_path(path))
        if parquet.metadata.num_rows != total:
            raise CashFinancialDetailError('perpetual_artifact_invalid', 'table row count differs')
        global_total = total
        sorting = sort_by not in (None, 'native')
        scan_query = filters or any(value is not None for value in cycle_query.values())
        if scan_query:
            total = 0
            sort_rows = []
            sort_bytes = 0
            native_position = 0
            for batch in parquet.iter_batches(batch_size=self.MAX_PAGE_SIZE):
                for row in batch.to_pylist():
                    self._validate_row(row, candidate_id)
                    row_position = native_position
                    native_position += 1
                    if fill_id is not None and row.get('fill_id') != fill_id:
                        continue
                    if order_id is not None and row.get('order_id') != order_id:
                        continue
                    if cycle_id is not None and cycle_id not in (row.get('cycle_id'),row.get('open_cycle_id'),row.get('close_cycle_id')):
                        continue
                    if time_ns is not None and time_ns not in (row.get('event_time_ns'),row.get('observation_time_ns')):
                        continue
                    if side is not None and row.get('side') != side:
                        continue
                    if cycle_query['completed'] is not None and row.get('completed') is not cycle_query['completed']:
                        continue
                    # Native fields are i64 strings; comparisons never use float.
                    for field in ('entry_time_ns', 'net_realized_atoms') if section == 'perpetual_trade_cycles' else ():
                        value = row.get(field)
                        if not isinstance(value, str) or len(value) > 20 or not re.fullmatch(r'-?[0-9]+', value) or not -(2**63) <= int(value) < 2**63:
                            raise CashFinancialDetailError('perpetual_money_invalid', 'native cycle query field must be an exact i64 string')
                    if entry_from_ns is not None and int(row['entry_time_ns']) < int(entry_from_ns):
                        continue
                    if entry_to_ns is not None and int(row['entry_time_ns']) > int(entry_to_ns):
                        continue
                    if min_net_realized_atoms is not None and int(row['net_realized_atoms']) < int(min_net_realized_atoms):
                        continue
                    if sorting:
                        field = 'entry_time_ns' if sort_by.startswith('entry_') else 'net_realized_atoms'
                        primary = int(row[field]) * (-1 if sort_by.endswith('_desc') else 1)
                        cycle = row.get('cycle_id')
                        if not isinstance(cycle, str):
                            raise CashFinancialDetailError('perpetual_row_identity', 'cycle_id must be a string')
                        item = (primary, row_position, cycle, row)
                        # Conservatively count retained Python objects, including
                        # repeated strings, tuple/list slots and sort-key integers.
                        sort_bytes += (sys.getsizeof(row) + sum(sys.getsizeof(k) + sys.getsizeof(v) for k, v in row.items())
                                       + sys.getsizeof(item) + sys.getsizeof(primary) + sys.getsizeof(row_position) + 64)
                        if len(sort_rows) >= self.MAX_SORT_ROWS or sort_bytes > self.MAX_SORT_BYTES:
                            raise CashFinancialDetailError('perpetual_query_budget', 'cycle sort exceeds bounded memory; narrow the query')
                        sort_rows.append(item)
                    elif total >= offset and len(rows) < page_size:
                        rows.append(row)
                    total += 1
            if offset > total:
                raise CashFinancialDetailError('cursor_invalid', 'cursor exceeds filtered row count')
            if sorting:
                sort_rows.sort(key=lambda item: item[:3])
                rows = [item[3] for item in sort_rows[offset:offset + page_size]]
        for batch in (() if scan_query else parquet.iter_batches(batch_size=self.MAX_PAGE_SIZE)):
            if consumed + batch.num_rows <= offset:
                consumed += batch.num_rows
                continue
            start = max(0, offset - consumed)
            rows.extend(batch.slice(start, min(page_size - len(rows), batch.num_rows - start)).to_pylist())
            consumed += batch.num_rows
            if len(rows) == page_size:
                break
        for row in rows:
            self._validate_row(row, candidate_id)
        next_offset = offset + len(rows)
        has_next = next_offset < total
        next_cursor = base64.urlsafe_b64encode(json.dumps(dict(identity, offset=next_offset),
            sort_keys=True, separators=(',', ':')).encode()).decode() if has_next else None
        response = dict(schema_version='perpetual_detail_page.v1', result_type='usdt_perpetual',
            run_id=run_id, candidate_id=candidate_id, section=section, rows=rows,
            scales=result['execution_spec']['account']['scales'],
            currency=result['execution_spec']['account']['identity']['base_currency'],
            pagination=dict(next_cursor=next_cursor, has_next=has_next, page_size=page_size,
                            offset=offset, row_count=total, global_row_count=global_total,
                            stable_order=sort_by if sorting else 'native_table_order'),
            source=dict(artifact_hash=identity['artifact_hash'], index_hash=identity['index_hash']))
        if len(json.dumps(response, ensure_ascii=False, allow_nan=False).encode()) > self.MAX_RESPONSE_BYTES:
            raise CashFinancialDetailError('perpetual_response_budget', 'use a smaller page_size')
        return response
